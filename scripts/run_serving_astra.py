"""Serving en AstraDB (E2-08, entrega final F-03): crea las tablas, carga Gold desde Spark, limpia, verifica y
ejecuta las cinco consultas de la consigna.

Requiere Gold completo (python scripts/run_pipeline.py --sin-serving), cassandra-driver y las credenciales de Astra
en el entorno:
    set -a; source ~/.astra/astra.env; set +a
    python scripts/run_serving_astra.py

Pasos
    1. Aplica cql/01_schema.cql (CREATE TABLE IF NOT EXISTS: se puede repetir).
    2. Por cada una de las cinco tablas: cuenta lo que ya hay en Cassandra (antes), carga la tabla de Gold con
       foreachPartition (upsert por clave primaria), borra las filas que ya no están en Gold y cuenta otra vez
       (después). Compara, partición por partición, filas y medida contra Gold.
    3. Ejecuta las cinco consultas de cql/02_queries.cql y compara cada resultado con el calculado en Spark.
Deja todo en evidence/final/f03_serving.json (sin credenciales). La evidencia de la entrega 2
(evidence/entrega2/e2_08_serving_astra.json) no se toca.
"""
import argparse
import json
import os
import sys
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from src.common.config import EVIDENCE_DIR, GOLD, REPO_ROOT
from src.common.runlog import RunLog
from src.common.spark import get_spark
from src.gold.finops import TABLE, reference_queries
from src.gold.serving_views import QUERIES as VIEW_QUERIES, reference_queries as view_reference_queries
from src.serving.cassandra import TABLES, AstraSettings, apply_schema, load_from_spark, partition_key, \
    partition_totals, prune_stale, run_queries

PROCESS = "v1_serving_astra"
SCHEMA, QUERIES = REPO_ROOT / "cql" / "01_schema.cql", REPO_ROOT / "cql" / "02_queries.cql"
QUERY_ORG = "org_53lc58dr"          # la misma organización que las consultas 1 y 2 de cql/02_queries.cql


def gold_totals(gold, partition, measure):
    return {r[partition]: (int(r.n), r.total) for r in
            gold.groupBy(partition).agg(F.count("*").alias("n"), F.sum(measure).alias("total")).collect()}


def compare(cassandra: dict, gold: dict) -> list:
    """Particiones en que Cassandra y Gold no coinciden en filas o en la medida."""
    diffs = []
    for p in sorted(set(cassandra) | set(gold)):
        c, g = cassandra.get(p, (0, Decimal(0))), gold.get(p, (0, Decimal(0)))
        if c[0] != g[0] or Decimal(str(c[1] or 0)) != Decimal(str(g[1] or 0)):
            diffs.append({"particion": p, "cassandra": [c[0], str(c[1])], "gold": [g[0], str(g[1])]})
    return diffs


def same_rows(cql_rows, spark_rows, fields) -> bool:
    """Mismas filas sin importar el orden; los montos se comparan como decimales exactos."""
    def norm(rows):
        return sorted(tuple(str(Decimal(str(r[f]))) if f.endswith("_usd") and r[f] is not None else str(r[f])
                            for f in fields) for r in rows)
    return norm(cql_rows) == norm(spark_rows)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--partitions", type=int, default=4, help="particiones de Spark que escriben en paralelo")
    args = parser.parse_args()
    settings = AstraSettings().check()
    missing = [spec["gold"] for spec in TABLES.values() if not (GOLD / spec["gold"]).exists()]
    if missing:
        print("Falta Gold: " + ", ".join(missing) + ". Ejecutá antes python scripts/run_pipeline.py --sin-serving")
        return 1

    spark = get_spark("serving-astra")
    session = settings()
    with RunLog(PROCESS) as run:
        run.param("keyspace", settings.keyspace)
        run.param("region", os.getenv("ASTRA_DB_REGION", "sin informar"))
        run.count("sentencias_esquema", apply_schema(session, SCHEMA, settings.keyspace))
        tables = {name: spark.read.parquet(str(GOLD / spec["gold"])) for name, spec in TABLES.items()}
        verification = {}
        for name, gold in tables.items():
            part, measure = partition_key(name), TABLES[name]["measure"]
            partitions = [r[0] for r in gold.select(part).distinct().collect()]
            before = partition_totals(session, name, partitions, measure, settings.keyspace)
            run.count(f"{name}.cassandra_antes", sum(n for n, _ in before.values()))
            run.count(f"{name}.gold_filas", gold.count())
            run.count(f"{name}.escritas", load_from_spark(gold, name, settings, settings.keyspace, args.partitions))
            run.count(f"{name}.obsoletas_borradas", prune_stale(session, gold, name, settings.keyspace))
            after = partition_totals(session, name, partitions, measure, settings.keyspace)
            run.count(f"{name}.cassandra_despues", sum(n for n, _ in after.values()))
            diffs = compare(after, gold_totals(gold, part, measure))
            run.count(f"{name}.particiones_distintas_de_gold", len(diffs))
            run.check_balance(f"{name}.gold_filas", [f"{name}.cassandra_despues"])
            verification[name] = {"particiones": len(partitions), "medida": measure, "diferencias": diffs[:5]}

        results = run_queries(session, QUERIES, settings.keyspace)
        finops = reference_queries(tables[TABLE], QUERY_ORG)
        views = view_reference_queries({n: tables[n] for n in ("support_daily_by_scope", "revenue_by_scope_month",
                                                                "genai_daily_by_scope")})
        expected = [(finops["q1_costos_y_requests_ultimos_7_dias"],
                     ["usage_date", "service", "daily_cost_usd", "requests"]),
                    (finops["q2_top5_servicios_ultimos_14_dias"], ["service", "cost_usd", "requests"])]
        expected += [(views[q], columns) for q, (_, _, columns, _) in VIEW_QUERIES.items()]
        if len(results) != len(expected):
            raise RuntimeError(f"cql/02_queries.cql tiene {len(results)} consultas; se esperaban {len(expected)}")
        checks = [same_rows(r["filas"], rows, fields) for r, (rows, fields) in zip(results, expected)]
        run.count("consultas", len(results))
        run.count("consultas_iguales_a_spark", sum(checks))
        ok = all(b["ok"] for b in run.data["balances"]) and all(checks) and \
            not any(v["diferencias"] for v in verification.values())
        if not ok:
            raise RuntimeError("Cassandra no coincide con Gold; ver el registro de la ejecución")

    summary = {k: run.data[k] for k in ("run_id", "params", "counts", "balances")}
    summary["verificacion_por_particion"] = verification
    summary["esquema_cql"] = str(SCHEMA.relative_to(REPO_ROOT))
    summary["consultas"] = [{"consulta": i, **r, "filas_devueltas": len(r["filas"]), "igual_a_spark": c}
                            for i, (r, c) in enumerate(zip(results, checks), start=1)]
    out = EVIDENCE_DIR / "final"
    out.mkdir(parents=True, exist_ok=True)
    (out / "f03_serving.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    for i, (r, c) in enumerate(zip(results, checks), start=1):
        print(f"\nConsulta {i}: {r['cql']}\n  {len(r['filas'])} filas · igual a Spark: {c}")
        for row in r["filas"][:6]:
            print("  ", row)
    session.cluster.shutdown()
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
