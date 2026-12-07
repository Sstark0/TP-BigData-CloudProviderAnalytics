"""
G4 · Mart FinOps revenue_by_org_month (entrega final, D-22).

Grano
    Una fila por (org_id, month): en el dataset hay exactamente una factura por organización y mes.

Contiene
    - Atributos de la organización para servir sin joins: org_name, plan_tier, industry.
    - Montos en USD según la política B de D-08: subtotal_usd, credits_usd, taxes_usd, revenue_usd.
    - FX aplicado: moneda de la factura, tasa informada y tasa aplicada.
    - Banderas de calidad de la factura (D-09, D-22), para que FinOps vea qué cifras tienen ajustes o dudas.
    - revenue_usd_no_fx: el mismo revenue sin conversión (política C), para mostrar en la defensa el impacto
      de la decisión de FX sin tener que recalcular nada.

Sale de
    silver/billing_monthly (B4) y silver/customers_orgs (B3a). Se recalcula entera en cada ejecución.
    Conciliación: una fila por clave; facturas, revenue en USD y créditos iguales a Silver.
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.io import replace_table
from src.common.runlog import RunLog

PROCESS = "g4_gold_revenue"
TABLE = "revenue_by_org_month"
KEY = ["org_id", "month"]
MONEY = "decimal(18,6)"
FLAGS = ["credits_imputed", "fx_usd_rate_forced", "subtotal_negative", "tax_sign_inconsistent", "org_currency_changes"]


def revenue_by_org_month(billing: DataFrame, orgs: DataFrame, run_id: str) -> DataFrame:
    org = orgs.select("org_id", "org_name", "plan_tier", "industry")
    return (billing.groupBy(*KEY)
            .agg(F.count("*").alias("invoices"),
                 F.concat_ws(",", F.sort_array(F.collect_set("currency"))).alias("currency"),
                 F.max("fx_reported").alias("fx_reported"), F.max("fx_applied").alias("fx_applied"),
                 *[F.sum(c).cast(MONEY).alias(c) for c in ("subtotal_usd", "credits_usd", "taxes_usd", "revenue_usd",
                                                         "revenue_usd_no_fx")],
                 *[F.max(F.col(c).cast("int")).cast("boolean").alias(c) for c in FLAGS])
            .join(F.broadcast(org), "org_id", "left")
            .withColumn("gold_processed_ts", F.current_timestamp())
            .withColumn("gold_run_id", F.lit(run_id)))


def _cents(df: DataFrame, column: str) -> int:
    total = df.agg(F.sum(column)).first()[0]
    return int(round(total * 100)) if total is not None else 0


def build_revenue(spark: SparkSession, run: RunLog, billing: DataFrame, orgs: DataFrame, path) -> DataFrame:
    run.count("silver_facturas", billing.count())
    run.count("gold_filas", replace_table(revenue_by_org_month(billing, orgs, run.run_id), path))
    gold = spark.read.parquet(str(path))
    run.count("gold_claves_distintas", gold.select(*KEY).distinct().count())
    run.count("gold_facturas", gold.agg(F.sum("invoices")).first()[0] or 0)
    run.count("gold_sin_organizacion", gold.where(F.col("org_name").isNull()).count())
    for column in ("revenue_usd", "credits_usd", "taxes_usd"):
        run.count(f"silver.{column}_centavos", _cents(billing, column))
        run.count(f"gold.{column}_centavos", _cents(gold, column))
    run.add_output(path)
    ok = all([run.check_balance("gold_filas", ["gold_claves_distintas"]),
              run.check_balance("silver_facturas", ["gold_facturas"])]
             + [run.check_balance(f"silver.{c}_centavos", [f"gold.{c}_centavos"])
                for c in ("revenue_usd", "credits_usd", "taxes_usd")])
    if not ok:
        raise RuntimeError("revenue_by_org_month no concilia con Silver; ver el registro de la ejecución")
    return gold


def policy_impact(billing: DataFrame) -> dict:
    """Revenue total del período con cada política de D-08, para la evidencia."""
    row = billing.agg(F.sum("revenue_usd").alias("B"), F.sum("revenue_usd_fx_reported").alias("A"),
                      F.sum("revenue_usd_no_fx").alias("C")).first()
    return {"A_tasa_informada": str(round(row["A"], 2)), "B_tasa_informada_usd_1 (aplicada)": str(round(row["B"], 2)),
            "C_sin_conversion": str(round(row["C"], 2))}
