"""Soporte: Silver de support_tickets (B5) y mart tickets_by_org_date (G5). Entrega final.

Requiere Bronze de maestros (scripts/run_bronze_batch.py) y Silver de organizaciones (scripts/run_silver_enrichment.py).

Uso (desde la raíz del repositorio):
    python scripts/run_support.py

Deja en evidence/final/f02b_tickets.json: conteos, balances, reglas de calidad, resumen por severidad, los últimos
30 días de tickets críticos y SLA (consulta 3, como referencia para Cassandra), el esquema del mart y una muestra.
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from src.batch.silver_tickets import PROCESS as SILVER_PROCESS, SOURCE, build_tickets
from src.common.config import BRONZE, EVIDENCE_DIR, GOLD, SILVER, quarantine_path
from src.common.runlog import RunLog, describe_output
from src.common.spark import get_spark
from src.gold.support import PROCESS as GOLD_PROCESS, TABLE, build_support


def plain(row):
    return {k: (v if isinstance(v, (int, float, bool, type(None))) else str(v)) for k, v in row.asDict().items()}


def main() -> int:
    if not (SILVER / "customers_orgs").exists():
        print("Falta Silver de organizaciones: ejecutá antes scripts/run_silver_enrichment.py")
        return 1
    spark = get_spark("support")
    with RunLog(SILVER_PROCESS) as silver_run:
        tickets = build_tickets(spark, silver_run, BRONZE / "support_tickets", SILVER / "support_tickets",
                                quarantine_path(SOURCE))
    with RunLog(GOLD_PROCESS) as gold_run:
        gold = build_support(spark, gold_run, tickets, spark.read.parquet(str(SILVER / "customers_orgs")), GOLD / TABLE)

    log = spark.read.parquet(str(quarantine_path(SOURCE)))
    last = gold.agg(F.max("ticket_date")).first()[0]
    daily = (gold.where(F.col("ticket_date") > F.date_sub(F.lit(last), 30)).groupBy("ticket_date")
             .agg(F.sum(F.when(F.col("severity") == "critical", F.col("tickets")).otherwise(0)).alias("critical_tickets"),
                  F.sum("tickets").alias("tickets"), F.sum("tickets_sla_breached").alias("sla_breached"))
             .withColumn("sla_breach_rate", F.round(F.col("sla_breached") / F.col("tickets"), 4))
             .orderBy("ticket_date"))
    summary = {
        "silver": {k: silver_run.data[k] for k in ("run_id", "counts", "balances")},
        "gold": {k: gold_run.data[k] for k in ("run_id", "counts", "balances")},
        "reglas_de_calidad": {f"{r['rule_id']} / {r['action']}": r["count"]
                              for r in log.groupBy("rule_id", "action").count().orderBy("action", "rule_id").collect()},
        "por_severidad": [plain(r) for r in tickets.groupBy("severity").agg(
            F.count("*").alias("tickets"), F.round(F.avg(F.col("sla_breached").cast("int")), 4).alias("sla_breach_rate"),
            F.round(F.avg("csat"), 3).alias("csat_avg"), F.count("csat").alias("csat_respuestas"))
            .orderBy("severity").collect()],
        "consulta3_referencia_ultimos_30_dias": {"ultimo_dia": str(last), "filas": [plain(r) for r in daily.collect()]},
        "tabla": describe_output(GOLD / TABLE),
        "esquema": [f"{f.name}: {f.dataType.simpleString()}" for f in gold.schema],
        "muestra": [plain(r) for r in gold.where("severity = 'critical'").orderBy(F.desc("ticket_date"))
                    .drop("gold_processed_ts", "gold_run_id").limit(3).collect()],
    }
    out = EVIDENCE_DIR / "final"
    out.mkdir(parents=True, exist_ok=True)
    (out / "f02b_tickets.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(summary["reglas_de_calidad"], ensure_ascii=False))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
