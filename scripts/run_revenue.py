"""Facturación y revenue: Silver de billing_monthly (B4) y mart revenue_by_org_month (G4). Entrega final.

Requiere Bronze de maestros (scripts/run_bronze_batch.py) y Silver de organizaciones (scripts/run_silver_enrichment.py).

Uso (desde la raíz del repositorio):
    python scripts/run_revenue.py

Deja en evidence/final/f02_revenue.json: conteos, balances, reglas de calidad, el impacto de cada política de
conversión a USD (D-08), el esquema del mart y una muestra.
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from src.batch.silver_billing import PROCESS as SILVER_PROCESS, SOURCE, build_billing
from src.common.config import BRONZE, EVIDENCE_DIR, GOLD, SILVER, quarantine_path
from src.common.runlog import RunLog, describe_output
from src.common.spark import get_spark
from src.gold.revenue import PROCESS as GOLD_PROCESS, TABLE, build_revenue, policy_impact


def plain(row):
    return {k: (v if isinstance(v, (int, float, bool, type(None))) else str(v)) for k, v in row.asDict().items()}


def main() -> int:
    if not (SILVER / "customers_orgs").exists():
        print("Falta Silver de organizaciones: ejecutá antes scripts/run_silver_enrichment.py")
        return 1
    spark = get_spark("revenue")
    with RunLog(SILVER_PROCESS) as silver_run:
        billing = build_billing(spark, silver_run, BRONZE / "billing_monthly", SILVER / "billing_monthly",
                                quarantine_path(SOURCE))
    with RunLog(GOLD_PROCESS) as gold_run:
        gold = build_revenue(spark, gold_run, billing, spark.read.parquet(str(SILVER / "customers_orgs")), GOLD / TABLE)

    log = spark.read.parquet(str(quarantine_path(SOURCE)))
    summary = {
        "silver": {k: silver_run.data[k] for k in ("run_id", "counts", "balances")},
        "gold": {k: gold_run.data[k] for k in ("run_id", "counts", "balances")},
        "politica_fx": "B: tasa informada para ARS y EUR; 1 para USD (D-08)",
        "impacto_politicas_fx_usd": policy_impact(billing),
        "reglas_de_calidad": {f"{r['rule_id']} / {r['action']}": r["count"]
                              for r in log.groupBy("rule_id", "action").count().orderBy("action", "rule_id").collect()},
        "revenue_por_moneda": [plain(r) for r in billing.groupBy("currency").agg(
            F.count("*").alias("facturas"), F.round(F.sum("revenue_original"), 2).alias("revenue_moneda_original"),
            F.round(F.sum("revenue_usd"), 2).alias("revenue_usd")).orderBy("currency").collect()],
        "revenue_por_mes_usd": [plain(r) for r in gold.groupBy("month").agg(
            F.round(F.sum("revenue_usd"), 2).alias("revenue_usd"), F.count("*").alias("organizaciones"))
            .orderBy("month").collect()],
        "tabla": describe_output(GOLD / TABLE),
        "esquema": [f"{f.name}: {f.dataType.simpleString()}" for f in gold.schema],
        "muestra": [plain(r) for r in gold.orderBy(F.desc("revenue_usd")).drop("gold_processed_ts", "gold_run_id")
                    .limit(3).collect()],
    }
    out = EVIDENCE_DIR / "final"
    out.mkdir(parents=True, exist_ok=True)
    (out / "f02_revenue.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(summary["impacto_politicas_fx_usd"], ensure_ascii=False))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
