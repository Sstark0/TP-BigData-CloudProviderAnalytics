"""Plan B de la demo (B-09): las cinco consultas de la consigna sin AstraDB.

Calcula en Spark, sobre las tablas de Gold (Parquet), lo mismo que piden las cinco consultas de cql/02_queries.cql,
y lo compara con lo que devolvió Cassandra en la última carga guardada (evidence/final/f03_serving.json).
Sirve cuando AstraDB está suspendida o no hay conexión: muestra las respuestas y prueba que son las mismas que
devuelve Cassandra.

Uso (desde la raíz del repositorio, con el lago completo construido):
    python scripts/run_queries_offline.py
    python scripts/run_queries_offline.py --filas 10      # cuántas filas mostrar de cada consulta
No escribe nada: solo lee Gold y la evidencia.
"""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.run_serving_astra import QUERY_ORG, same_rows
from src.common.config import EVIDENCE_DIR, GOLD
from src.common.spark import get_spark
from src.gold.finops import TABLE, reference_queries
from src.gold.serving_views import QUERIES, reference_queries as view_reference_queries

SAVED = EVIDENCE_DIR / "final" / "f03_serving.json"


def expected(spark) -> list:
    """(título, columnas, filas) de las cinco consultas, en el orden de cql/02_queries.cql."""
    finops = reference_queries(spark.read.parquet(str(GOLD / TABLE)), QUERY_ORG)
    views = view_reference_queries({view: spark.read.parquet(str(GOLD / view)) for view, *_ in QUERIES.values()})
    out = [("Consulta 1 · costos y requests diarios por servicio, últimos 7 días",
            ["usage_date", "service", "daily_cost_usd", "requests"], finops["q1_costos_y_requests_ultimos_7_dias"]),
           ("Consulta 2 · top 5 servicios por costo, últimos 14 días",
            ["service", "cost_usd", "requests"], finops["q2_top5_servicios_ultimos_14_dias"])]
    titles = ["Consulta 3 · tickets críticos y tasa de SLA incumplido por día, últimos 30 días",
              "Consulta 4 · revenue mensual en USD con créditos e impuestos",
              "Consulta 5 · tokens y costo estimado de genai por día"]
    return out + [(t, columns, views[q]) for t, (q, (_, _, columns, _)) in zip(titles, QUERIES.items())]


def table(rows: list, columns: list, limit: int) -> str:
    cells = [[str(r.get(c)) for c in columns] for r in rows[:limit]]
    widths = [max(len(c), *(len(row[i]) for row in cells)) if cells else len(c) for i, c in enumerate(columns)]
    line = lambda values: "  ".join(v.rjust(w) for v, w in zip(values, widths))      # noqa: E731
    return "\n".join(["  " + line(columns), "  " + line(["-" * w for w in widths])] + ["  " + line(r) for r in cells])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--filas", type=int, default=7, help="filas a mostrar de cada consulta")
    args = parser.parse_args()
    missing = [t for t in (TABLE, *(v for v, *_ in QUERIES.values())) if not (GOLD / t).exists()]
    if missing:
        print("Falta Gold: " + ", ".join(missing) + ". Ejecutá antes python scripts/run_pipeline.py --sin-serving")
        return 1
    saved = json.loads(SAVED.read_text(encoding="utf-8"))["consultas"] if SAVED.exists() else None
    spark = get_spark("queries-offline")
    results = expected(spark)
    spark.stop()

    all_equal = True
    for i, (title, columns, rows) in enumerate(results):
        print(f"\n{title} · {len(rows)} filas")
        print(table(rows, columns, args.filas))
        if saved:
            equal = same_rows(saved[i]["filas"], rows, columns)
            all_equal &= equal
            print(f"  igual a lo que devolvió Cassandra (evidence/final/f03_serving.json): {equal}")
    if not saved:
        print("\nNo hay evidence/final/f03_serving.json para comparar con Cassandra.")
    return 0 if all_equal else 1


if __name__ == "__main__":
    sys.exit(main())
