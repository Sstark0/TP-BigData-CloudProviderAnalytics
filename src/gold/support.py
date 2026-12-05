"""
G5 · Mart de Soporte tickets_by_org_date (entrega final, D-23).

Grano
    Una fila por (org_id, ticket_date, severity). ticket_date es el día de CREACIÓN del ticket: la consulta 3 pide la
    evolución diaria de tickets, y el día en que se abre es cuando el cliente necesita soporte. Corresponde a la
    columna `date` del diseño de referencia de la consigna (que admite nombres equivalentes documentados).

Contiene
    tickets, tickets_resolved, tickets_open, tickets_sla_breached, sla_breach_rate (= tickets_sla_breached / tickets),
    csat_avg (promedio de los CSAT válidos, 1 a 5), csat_responses (cuántos CSAT entran en el promedio),
    avg_resolution_days (solo resueltos), y los conteos de calidad csat_excluded (fuera de escala, fuera del promedio)
    y csat_open_responses (CSAT de tickets abiertos, dentro del promedio).
    Los nombres de los conteos difieren de las banderas de Silver para que cada columna tenga un solo significado
    y un solo tipo en el catálogo.

Conciliación: una fila por clave; tickets, SLA incumplidos y respuestas de CSAT iguales a Silver.
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.io import replace_table
from src.common.runlog import RunLog

PROCESS = "g5_gold_support"
TABLE = "tickets_by_org_date"
KEY = ["org_id", "ticket_date", "severity"]


def tickets_by_org_date(tickets: DataFrame, orgs: DataFrame, run_id: str) -> DataFrame:
    org = orgs.select("org_id", "org_name", "plan_tier")
    return (tickets.withColumnRenamed("created_at", "ticket_date").groupBy(*KEY)
            .agg(F.count("*").alias("tickets"),
                 F.sum(F.col("is_resolved").cast("int")).alias("tickets_resolved"),
                 F.sum((~F.col("is_resolved")).cast("int")).alias("tickets_open"),
                 F.sum(F.col("sla_breached").cast("int")).alias("tickets_sla_breached"),
                 F.round(F.avg(F.col("sla_breached").cast("int")), 4).alias("sla_breach_rate"),
                 F.round(F.avg("csat"), 4).alias("csat_avg"),
                 F.count("csat").alias("csat_responses"),
                 F.round(F.avg("resolution_days"), 2).alias("avg_resolution_days"),
                 F.sum(F.col("csat_out_of_range").cast("int")).alias("csat_excluded"),
                 F.sum(F.col("csat_without_resolution").cast("int")).alias("csat_open_responses"))
            .join(F.broadcast(org), "org_id", "left")
            .withColumn("gold_processed_ts", F.current_timestamp())
            .withColumn("gold_run_id", F.lit(run_id)))


def build_support(spark: SparkSession, run: RunLog, tickets: DataFrame, orgs: DataFrame, path) -> DataFrame:
    run.count("silver_tickets", tickets.count())
    run.count("silver_sla_breached", tickets.where("sla_breached").count())
    run.count("silver_csat_validos", tickets.where(F.col("csat").isNotNull()).count())
    run.count("gold_filas", replace_table(tickets_by_org_date(tickets, orgs, run.run_id), path))
    gold = spark.read.parquet(str(path))
    run.count("gold_claves_distintas", gold.select(*KEY).distinct().count())
    totals = gold.agg(F.sum("tickets"), F.sum("tickets_sla_breached"), F.sum("csat_responses")).first()
    run.count("gold_tickets", totals[0] or 0)
    run.count("gold_sla_breached", totals[1] or 0)
    run.count("gold_csat_respuestas", totals[2] or 0)
    run.count("gold_sin_organizacion", gold.where(F.col("org_name").isNull()).count())
    run.add_output(path)
    ok = all([run.check_balance("gold_filas", ["gold_claves_distintas"]),
              run.check_balance("silver_tickets", ["gold_tickets"]),
              run.check_balance("silver_sla_breached", ["gold_sla_breached"]),
              run.check_balance("silver_csat_validos", ["gold_csat_respuestas"])])
    if not ok:
        raise RuntimeError("tickets_by_org_date no concilia con Silver; ver el registro de la ejecución")
    return gold
