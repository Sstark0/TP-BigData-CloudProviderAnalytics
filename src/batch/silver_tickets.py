"""
B5 · Silver de soporte: support_tickets conformado (entrega final, D-23).

    Toma la última foto de support_tickets en Bronze y deja una fila por ticket con estado (resuelto o abierto),
    días hasta la resolución, SLA y un CSAT apto para promediar, más banderas de calidad. Cada regla aplicada deja
    una fila en quarantine/source=support_tickets_silver/ (mismas acciones que en eventos y facturación, D-15).

Reglas de calidad
    rechazado   ticket_id, org_id o created_at nulos; severidad desconocida; resuelto antes de crearse
    corregido   csat_out_of_range         CSAT fuera de la escala 1 a 5 (hay 0, 6 y 7): se conserva el original en
                                          csat_original y se excluye del promedio (csat = NULL)
    marcado     csat_without_resolution   CSAT informado en un ticket sin resolver: se conserva y cuenta en el
                                          promedio (puede ser una encuesta intermedia; excluirlo descartaría 1 de
                                          cada 4 respuestas)
    sla_breached no se completa: si faltara, queda NULL y no cuenta en la tasa (hoy no falta en ningún ticket).
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.batch.silver_masters import latest_snapshot
from src.common.io import replace_table
from src.common.runlog import RunLog

PROCESS = "b5_silver_tickets"
SOURCE = "support_tickets_silver"
SEVERITIES = ("critical", "high", "medium", "low")
CSAT_MIN, CSAT_MAX = 1, 5
_SEV = ", ".join(f"'{s}'" for s in SEVERITIES)

REJECT_RULES = [
    ("key_null", "ticket_id IS NULL OR org_id IS NULL OR created_at IS NULL", "falta ticket_id, org_id o created_at"),
    ("severity_unknown", f"severity IS NULL OR lower(trim(severity)) NOT IN ({_SEV})", "severidad desconocida"),
    ("resolved_before_created", "resolved_at IS NOT NULL AND resolved_at < created_at",
     "fecha de resolución anterior a la de creación"),
]
FIX_RULES = [
    ("csat_out_of_range", "corregido", f"csat IS NOT NULL AND (csat < {CSAT_MIN} OR csat > {CSAT_MAX})",
     f"CSAT fuera de la escala {CSAT_MIN} a {CSAT_MAX}: se excluye del promedio"),
    ("csat_without_resolution", "marcado", "csat IS NOT NULL AND resolved_at IS NULL",
     "CSAT en un ticket sin resolver: se conserva"),
]
FLAG_COLUMNS = {"csat_out_of_range": "csat_out_of_range", "csat_without_resolution": "csat_without_resolution"}
RAW = ["ticket_id", "org_id", "category", "severity", "created_at", "resolved_at", "csat", "sla_breached"]


def apply_rules(bronze: DataFrame) -> DataFrame:
    rule, reason = F.lit(None).cast("string"), F.lit(None).cast("string")
    for rule_id, fails, text in reversed(REJECT_RULES):
        rule = F.when(F.expr(fails), F.lit(rule_id)).otherwise(rule)
        reason = F.when(F.expr(fails), F.lit(text)).otherwise(reason)
    return bronze.withColumn("_rule", rule).withColumn("_reason", reason)


def conform(valid: DataFrame, run_id: str) -> DataFrame:
    out_of_range = F.expr(FIX_RULES[0][2])
    return valid.select(
        "ticket_id", "org_id", F.trim("category").alias("category"),
        F.lower(F.trim("severity")).alias("severity"), "created_at", "resolved_at",
        F.col("resolved_at").isNotNull().alias("is_resolved"),
        F.datediff("resolved_at", "created_at").alias("resolution_days"),
        "sla_breached",
        F.col("csat").alias("csat_original"),
        F.when(out_of_range, F.lit(None).cast("double")).otherwise(F.col("csat")).alias("csat"),
        F.coalesce(out_of_range, F.lit(False)).alias("csat_out_of_range"),
        F.coalesce(F.expr(FIX_RULES[1][2]), F.lit(False)).alias("csat_without_resolution"),
        "source_file", F.col("ingest_date").alias("bronze_ingest_date"),
        F.current_timestamp().alias("silver_processed_ts"), F.lit(run_id).alias("silver_run_id"))


def quality_log(rejected: DataFrame, valid: DataFrame, run_id: str) -> DataFrame:
    """Una fila por (ticket, regla aplicada): rechazos y, para los válidos, cada corrección o marca."""
    def rows(df: DataFrame, rule, action: str, reason) -> DataFrame:
        return df.select(F.lit("support_tickets").alias("source"), rule.alias("rule_id"), F.lit(action).alias("action"),
                         reason.alias("reason"), F.coalesce("ticket_id", F.lit("∅")).alias("record_key"),
                         F.to_json(F.struct(*RAW)).alias("raw_record"), "source_file",
                         F.current_timestamp().alias("silver_processed_ts"), F.lit(run_id).alias("run_id"),
                         F.col("ingest_date").alias("dt"))

    out = rows(rejected, F.col("_rule"), "rechazado", F.col("_reason"))
    for rule_id, action, cond, text in FIX_RULES:
        out = out.unionByName(rows(valid.where(F.expr(cond)), F.lit(rule_id), action, F.lit(text)))
    return out


def build_tickets(spark: SparkSession, run: RunLog, bronze_table, silver_path, quarantine_path) -> DataFrame:
    snapshot = apply_rules(latest_snapshot(spark, bronze_table)).cache()
    valid = snapshot.where(F.col("_rule").isNull())
    run.count("bronze_tickets", snapshot.count())
    run.count("silver_tickets", replace_table(conform(valid, run.run_id), silver_path))
    log = quality_log(snapshot.where(F.col("_rule").isNotNull()), valid, run.run_id)
    run.count("registro_calidad", replace_table(log, quarantine_path, partition_by=["dt"]))
    written_log = spark.read.schema(log.schema).parquet(str(quarantine_path))
    for r in written_log.groupBy("action").count().collect():
        run.count(f"calidad.{r['action']}", r["count"])
    for r in written_log.groupBy("rule_id").count().collect():
        run.count(f"calidad.{r['rule_id']}", r["count"])
    run.count("rechazados", run.data["counts"].get("calidad.rechazado", 0))
    silver = spark.read.parquet(str(silver_path))
    run.count("silver_tickets_distintos", silver.select("ticket_id").distinct().count())
    for column in FLAG_COLUMNS.values():
        run.count(f"silver.{column}", silver.where(F.col(column)).count())
    run.add_output(silver_path)
    snapshot.unpersist()
    ok = all([run.check_balance("bronze_tickets", ["silver_tickets", "rechazados"]),
              run.check_balance("silver_tickets", ["silver_tickets_distintos"])]
             + [run.check_balance(f"calidad.{r}", [f"silver.{FLAG_COLUMNS[r]}"]) for r, *_ in FIX_RULES
                if run.data["counts"].get(f"calidad.{r}", 0) or run.data["counts"].get(f"silver.{FLAG_COLUMNS[r]}", 0)])
    if not ok:
        raise RuntimeError("Silver de soporte no concilia con Bronze; ver el registro de la ejecución")
    return silver
