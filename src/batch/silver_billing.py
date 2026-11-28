"""
B4 · Silver de facturación: billing_monthly conformado y convertido a USD (entrega final, D-08, D-09, D-22).

    Toma la última foto de billing_monthly en Bronze y deja una fila por factura con:
      - los montos ORIGINALES (subtotal, créditos, impuestos, moneda, tasa informada), sin tocar;
      - la tasa APLICADA y los montos en USD según la política B de D-08;
      - el revenue en USD y, para comparar, el revenue sin conversión (política C);
      - banderas de calidad, y una fila por regla en el registro de calidad quarantine/source=billing_monthly_silver/ (mismas acciones que en eventos, D-15).

    Política de conversión (D-08, opción B)
        fx_applied = 1 si la factura está en USD; la tasa informada si está en ARS o EUR.
        Las facturas en USD traen tasas entre 0,85 y 1,12: una tasa de USD a USD distinta de 1 es un error del dato, así
        que se fuerza 1 y se registra como corrección. Los montos originales se conservan: cambiar de política es cambiar una expresión.

    Revenue (consigna §7.4: "revenue mensual con créditos e impuestos aplicados")
        revenue = subtotal − créditos + impuestos   (en moneda original y, multiplicado por fx_applied, en USD)

    Reglas de calidad (D-09, D-22)
        rechazado   invoice_id, org_id, month, subtotal o taxes nulos; moneda desconocida; tasa nula o ≤ 0 fuera de USD

        corregido   credits_null              créditos nulos: se toman como 0 (no hubo créditos)
                    fx_usd_rate_not_1         factura en USD con tasa ≠ 1: se aplica 1
                    
        marcado     subtotal_negative         subtotal negativo: se conserva (puede ser una nota de crédito)
                    tax_sign_inconsistent     impuesto con signo distinto del subtotal: se conserva
                    org_currency_changes      la organización factura en más de una moneda en el período
"""
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.batch.silver_masters import latest_snapshot
from src.common.io import replace_table
from src.common.runlog import RunLog

PROCESS = "b4_silver_billing"
SOURCE = "billing_monthly_silver"
CURRENCIES = ("USD", "ARS", "EUR")
MONEY = "decimal(18,6)"
_CUR = ", ".join(f"'{c}'" for c in CURRENCIES)

REJECT_RULES = [
    ("key_null", "invoice_id IS NULL OR org_id IS NULL OR month IS NULL", "falta invoice_id, org_id o month"),
    ("amount_null", "subtotal IS NULL OR taxes IS NULL", "falta el subtotal o los impuestos"),
    ("currency_unknown", f"currency IS NULL OR currency NOT IN ({_CUR})", "moneda desconocida"),
    ("fx_invalid", "currency <> 'USD' AND (exchange_rate_to_usd IS NULL OR exchange_rate_to_usd <= 0)",
     "tasa de cambio nula o no positiva en una factura que no está en USD"),
]
FIX_RULES = [
    ("credits_null", "corregido", "credits IS NULL", "créditos nulos: se toman como 0"),
    ("fx_usd_rate_not_1", "corregido", "currency = 'USD' AND exchange_rate_to_usd <> 1",
     "factura en USD con tasa distinta de 1: se aplica 1"),
    ("subtotal_negative", "marcado", "subtotal < 0", "subtotal negativo: se conserva (posible nota de crédito)"),
    ("tax_sign_inconsistent", "marcado", "subtotal <> 0 AND taxes <> 0 AND sign(subtotal) <> sign(taxes)",
     "impuesto con signo distinto del subtotal: se conserva"),
    ("org_currency_changes", "marcado", "_currencies_in_org > 1",
     "la organización factura en más de una moneda en el período"),
]
FLAG_COLUMNS = {"credits_null": "credits_imputed", "fx_usd_rate_not_1": "fx_usd_rate_forced",
                "subtotal_negative": "subtotal_negative", "tax_sign_inconsistent": "tax_sign_inconsistent",
                "org_currency_changes": "org_currency_changes"}
RAW = ["invoice_id", "org_id", "month", "subtotal", "credits", "taxes", "currency", "exchange_rate_to_usd"]


def apply_rules(bronze: DataFrame) -> DataFrame:
    """Agrega `_rule`/`_reason` (primera regla de rechazo que falla) y la cantidad de monedas por organización."""
    rule, reason = F.lit(None).cast("string"), F.lit(None).cast("string")
    for rule_id, fails, text in reversed(REJECT_RULES):
        rule = F.when(F.expr(fails), F.lit(rule_id)).otherwise(rule)
        reason = F.when(F.expr(fails), F.lit(text)).otherwise(reason)
    return (bronze.withColumn("_rule", rule).withColumn("_reason", reason)
            .withColumn("_currencies_in_org", F.size(F.collect_set("currency").over(Window.partitionBy("org_id")))))


def conform(valid: DataFrame, run_id: str) -> DataFrame:
    """Factura conformada: originales, tasa aplicada, montos en USD, revenue y banderas."""
    fx = F.when(F.col("currency") == "USD", F.lit(1)).otherwise(F.col("exchange_rate_to_usd")).cast("decimal(12,6)")
    credits = F.coalesce(F.col("credits"), F.lit(0)).cast("decimal(12,2)")
    revenue = (F.col("subtotal") - credits + F.col("taxes")).cast("decimal(14,2)")
    usd = lambda c: (c * fx).cast(MONEY)  # noqa: E731
    flags = [F.expr(cond).alias(FLAG_COLUMNS[r]) for r, _, cond, _ in FIX_RULES]
    return valid.select(
        "invoice_id", "org_id", "month", "currency",
        F.col("subtotal").alias("subtotal_original"), F.col("credits").alias("credits_original"),
        F.col("taxes").alias("taxes_original"), revenue.alias("revenue_original"),
        F.col("exchange_rate_to_usd").alias("fx_reported"), fx.alias("fx_applied"),
        usd(F.col("subtotal")).alias("subtotal_usd"), usd(credits).alias("credits_usd"),
        usd(F.col("taxes")).alias("taxes_usd"), usd(revenue).alias("revenue_usd"),
        # Alternativas de D-08, solo para medir el impacto de la política (no se usan en el mart)
        (revenue * F.col("exchange_rate_to_usd")).cast(MONEY).alias("revenue_usd_fx_reported"),
        revenue.cast(MONEY).alias("revenue_usd_no_fx"),
        *flags,
        "source_file", F.col("ingest_date").alias("bronze_ingest_date"),
        F.current_timestamp().alias("silver_processed_ts"), F.lit(run_id).alias("silver_run_id"))


def quality_log(rejected: DataFrame, valid: DataFrame, run_id: str) -> DataFrame:
    """Una fila por (factura, regla aplicada): rechazos y, para las válidas, cada corrección o marca."""
    def rows(df: DataFrame, rule, action: str, reason) -> DataFrame:
        return df.select(F.lit("billing_monthly").alias("source"), rule.alias("rule_id"), F.lit(action).alias("action"),
                         reason.alias("reason"), F.coalesce("invoice_id", F.lit("∅")).alias("record_key"),
                         F.to_json(F.struct(*RAW)).alias("raw_record"), "source_file",
                         F.current_timestamp().alias("silver_processed_ts"), F.lit(run_id).alias("run_id"),
                         F.col("ingest_date").alias("dt"))

    out = rows(rejected, F.col("_rule"), "rechazado", F.col("_reason"))
    for rule_id, action, cond, text in FIX_RULES:
        out = out.unionByName(rows(valid.where(F.expr(cond)), F.lit(rule_id), action, F.lit(text)))
    return out


def build_billing(spark: SparkSession, run: RunLog, bronze_table, silver_path, quarantine_path) -> DataFrame:
    snapshot = apply_rules(latest_snapshot(spark, bronze_table)).cache()
    valid = snapshot.where(F.col("_rule").isNull())
    run.count("bronze_facturas", snapshot.count())
    run.count("silver_facturas", replace_table(conform(valid, run.run_id), silver_path))
    log = quality_log(snapshot.where(F.col("_rule").isNotNull()), valid, run.run_id)
    run.count("registro_calidad", replace_table(log, quarantine_path, partition_by=["dt"]))
    written_log = spark.read.schema(log.schema).parquet(str(quarantine_path))
    for r in written_log.groupBy("action").count().collect():
        run.count(f"calidad.{r['action']}", r["count"])
    for r in written_log.groupBy("rule_id").count().collect():
        run.count(f"calidad.{r['rule_id']}", r["count"])
    run.count("rechazados", run.data["counts"].get("calidad.rechazado", 0))
    silver = spark.read.parquet(str(silver_path))
    run.count("silver_facturas_distintas", silver.select("invoice_id").distinct().count())
    for column in FLAG_COLUMNS.values():
        run.count(f"silver.{column}", silver.where(F.col(column)).count())
    run.add_output(silver_path)
    snapshot.unpersist()
    ok = all([run.check_balance("bronze_facturas", ["silver_facturas", "rechazados"]),
              run.check_balance("silver_facturas", ["silver_facturas_distintas"])]
             + [run.check_balance(f"calidad.{r}", [f"silver.{FLAG_COLUMNS[r]}"]) for r, *_ in FIX_RULES
                if run.data["counts"].get(f"calidad.{r}", 0) or run.data["counts"].get(f"silver.{FLAG_COLUMNS[r]}", 0)])
    if not ok:
        raise RuntimeError("Silver de facturación no concilia con Bronze; ver el registro de la ejecución")
    return silver
