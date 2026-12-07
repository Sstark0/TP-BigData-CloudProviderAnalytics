"""Producto: mart genai_tokens_by_org_date (G6). Entrega final.

Requiere Silver enriquecido (scripts/run_silver_enrichment.py) y el mart FinOps (scripts/run_gold_finops.py), contra el
que se concilia.

Uso (desde la raíz del repositorio):
    python scripts/run_genai.py
    python scripts/run_genai.py --org org_xxxxxxxx    # organización para la consulta de referencia

Deja en evidence/final/f02c_genai.json: conteos, balances, cobertura de tokens por versión de esquema, la consulta 5
de referencia (tokens y costo por día de una organización y del total), el esquema del mart y una muestra.
"""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from src.common.config import EVIDENCE_DIR, GOLD, SILVER
from src.common.runlog import RunLog, describe_output
from src.common.spark import get_spark
from src.gold.genai import PROCESS, SERVICE, TABLE, build_genai


def plain(row):
    return {k: (v if isinstance(v, (int, float, bool, type(None))) else str(v)) for k, v in row.asDict().items()}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--org", help="org_id para la consulta de referencia (por defecto, la de más tokens)")
    args = parser.parse_args()
    for needed, script in ((SILVER / "usage_events_enriched", "run_silver_enrichment.py"),
                           (GOLD / "org_daily_usage_by_service", "run_gold_finops.py")):
        if not needed.exists():
            print(f"Falta {needed.name}: ejecutá antes scripts/{script}")
            return 1
    spark = get_spark("genai")
    enriched = spark.read.parquet(str(SILVER / "usage_events_enriched"))
    with RunLog(PROCESS) as run:
        gold = build_genai(spark, run, enriched, spark.read.parquet(str(GOLD / "org_daily_usage_by_service")),
                           GOLD / TABLE)

    org = args.org or (gold.groupBy("org_id").agg(F.sum("genai_tokens").alias("t"))
                       .orderBy(F.desc_nulls_last("t")).first()["org_id"])
    by_version = (enriched.where(F.col("service") == SERVICE).groupBy("schema_version")
                  .agg(F.count(F.lit(1)).alias("eventos"), F.count("genai_tokens").alias("eventos_con_tokens"),
                       F.min("event_date").alias("desde"), F.max("event_date").alias("hasta"),
                       F.sum("cost_usd").cast("decimal(18,2)").alias("costo_usd"))
                  .orderBy("schema_version"))
    daily = (gold.groupBy("usage_date")
             .agg(F.sum("genai_tokens").alias("genai_tokens"),
                  F.sum("genai_cost_usd").cast("decimal(18,2)").alias("genai_cost_usd"),
                  F.count(F.lit(1)).alias("organizaciones"))
             .orderBy("usage_date"))
    per_org = (gold.where(F.col("org_id") == org).orderBy("usage_date")
               .select("usage_date", "genai_tokens", "genai_cost_usd", "events", "token_events"))
    summary = {
        **{k: run.data[k] for k in ("run_id", "counts", "balances")},
        "cobertura_por_version_de_esquema": [plain(r) for r in by_version.collect()],
        "consulta5_referencia": {
            "organizacion": org,
            "por_dia_organizacion": [plain(r) for r in per_org.collect()],
            "por_dia_total": [plain(r) for r in daily.collect()],
        },
        "tabla": describe_output(GOLD / TABLE),
        "esquema": [f"{f.name}: {f.dataType.simpleString()}" for f in gold.schema],
        "muestra": [plain(r) for r in gold.where(F.col("org_id") == org).orderBy(F.desc("usage_date"))
                    .drop("gold_processed_ts", "gold_run_id").limit(3).collect()],
    }
    out = EVIDENCE_DIR / "final"
    out.mkdir(parents=True, exist_ok=True)
    (out / "f02c_genai.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    c = run.data["counts"]
    print(f"{c['gold_filas']} filas · {c['gold_tokens']} tokens · USD {c['gold_costo_centavos'] / 100:.2f} · "
          f"{c['gold_dias_sin_tokens']} días sin tokens medidos · consulta de referencia: {org}")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
