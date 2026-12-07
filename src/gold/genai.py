"""
G6 · Mart de Producto genai_tokens_by_org_date (entrega final, D-24).

Grano
    Una fila por (org_id, usage_date) con uso del servicio genai. usage_date es el día UTC del evento, como en el mart
    FinOps; corresponde a la columna `date` del diseño de referencia de la consigna.

Contiene
    genai_tokens        tokens del día. NULL si ese día no hubo eventos con tokens medidos: los eventos v1 (hasta el
                        17/07/2025) no traen el campo, y su ausencia no equivale a cero (E1).
    genai_cost_usd      costo estimado del servicio genai ese día: suma de cost_usd_increment de sus eventos, en decimal
                        exacto. Es "estimado" porque sale de los eventos de uso, no de la factura.
    events, token_events y tokens_coverage (= token_events / events): cuántos eventos tienen tokens medidos.
    negative_cost_events y negative_cost_usd: costos negativos marcados en Silver (D-15), incluidos en el costo.
    org_name, plan_tier e industry, para servir sin joins.

    Sale de silver/usage_events_enriched. No agrega reglas de calidad: las de eventos ya se aplicaron en Silver.

Conciliación
    Una fila por clave; eventos, tokens y costo iguales a Silver; y costo y tokens iguales a las filas genai del mart
    FinOps org_daily_usage_by_service (los dos marts no pueden contar historias distintas).
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.io import replace_table
from src.common.runlog import RunLog

PROCESS = "g6_gold_genai"
TABLE = "genai_tokens_by_org_date"
KEY = ["org_id", "usage_date"]
SERVICE = "genai"
COST = "decimal(18,6)"


def genai_events(enriched: DataFrame) -> DataFrame:
    return enriched.where(F.col("service") == SERVICE)


def genai_tokens_by_org_date(enriched: DataFrame, run_id: str) -> DataFrame:
    return (genai_events(enriched).withColumnRenamed("event_date", "usage_date").groupBy(*KEY)
            .agg(F.first("org_name", ignorenulls=True).alias("org_name"),
                 F.first("plan_tier", ignorenulls=True).alias("plan_tier"),
                 F.first("industry", ignorenulls=True).alias("industry"),
                 F.sum("genai_tokens").alias("genai_tokens"),          # NULL si ningún evento del día trae tokens
                 F.sum("cost_usd").cast(COST).alias("genai_cost_usd"),
                 F.count(F.lit(1)).alias("events"),
                 F.count("genai_tokens").alias("token_events"),
                 F.round(F.count("genai_tokens") / F.count(F.lit(1)), 4).alias("tokens_coverage"),
                 F.sum(F.col("cost_negative").cast("int")).alias("negative_cost_events"),
                 F.coalesce(F.sum(F.when(F.col("cost_negative"), F.col("cost_usd"))),
                            F.lit(0).cast(COST)).cast(COST).alias("negative_cost_usd"))
            .withColumn("gold_processed_ts", F.current_timestamp())
            .withColumn("gold_run_id", F.lit(run_id)))


def build_genai(spark: SparkSession, run: RunLog, enriched: DataFrame, finops: DataFrame, path) -> DataFrame:
    events = genai_events(enriched)
    silver = events.agg(F.count(F.lit(1)), F.sum("genai_tokens"), F.sum("cost_usd")).first()
    run.count("silver_eventos_genai", silver[0])
    run.count("silver_tokens", silver[1] or 0)
    run.count("silver_costo_centavos", int(round((silver[2] or 0) * 100)))
    run.count("gold_filas", replace_table(genai_tokens_by_org_date(enriched, run.run_id), path))
    gold = spark.read.parquet(str(path))
    run.count("gold_claves_distintas", gold.select(*KEY).distinct().count())
    totals = gold.agg(F.sum("events"), F.sum("genai_tokens"), F.sum("genai_cost_usd")).first()
    run.count("gold_eventos", totals[0] or 0)
    run.count("gold_tokens", totals[1] or 0)
    run.count("gold_costo_centavos", int(round((totals[2] or 0) * 100)))
    run.count("gold_dias_sin_tokens", gold.where(F.col("genai_tokens").isNull()).count())
    run.count("gold_sin_organizacion", gold.where(F.col("org_name").isNull()).count())
    fin = finops.where(F.col("service") == SERVICE).agg(F.count(F.lit(1)), F.sum("genai_tokens"),
                                                         F.sum("daily_cost_usd")).first()
    run.count("finops_filas_genai", fin[0])
    run.count("finops_tokens_genai", fin[1] or 0)
    run.count("finops_costo_genai_centavos", int(round((fin[2] or 0) * 100)))
    run.add_output(path)
    ok = all([run.check_balance("gold_filas", ["gold_claves_distintas"]),
              run.check_balance("silver_eventos_genai", ["gold_eventos"]),
              run.check_balance("silver_tokens", ["gold_tokens"]),
              run.check_balance("silver_costo_centavos", ["gold_costo_centavos"]),
              run.check_balance("finops_filas_genai", ["gold_filas"]),
              run.check_balance("finops_tokens_genai", ["gold_tokens"]),
              run.check_balance("finops_costo_genai_centavos", ["gold_costo_centavos"])])
    if not ok:
        raise RuntimeError("genai_tokens_by_org_date no concilia con Silver o con el mart FinOps; ver el registro")
    return gold
