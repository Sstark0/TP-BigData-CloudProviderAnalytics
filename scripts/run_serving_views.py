"""Vistas de serving de las consultas 3, 4 y 5 (G7). Entrega final.

Requiere los marts de Gold tickets_by_org_date (run_support.py), revenue_by_org_month (run_revenue.py) y
genai_tokens_by_org_date (run_genai.py).

Uso (desde la raíz del repositorio):
    python scripts/run_serving_views.py

Escribe gold/support_daily_by_scope, gold/revenue_by_scope_month y gold/genai_daily_by_scope, y deja en
evidence/final/f03_serving_views.json los conteos, los balances y el resultado esperado de cada consulta (calculado en
Spark), que run_serving_astra.py compara con lo que devuelve Cassandra.
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.common.config import EVIDENCE_DIR, GOLD
from src.common.runlog import RunLog, describe_output
from src.common.spark import get_spark
from src.gold.serving_views import PROCESS, VIEWS, build_view, reference_queries


def main() -> int:
    missing = [source for _, source, _, _ in VIEWS.values() if not (GOLD / source).exists()]
    if missing:
        print("Falta Gold: " + ", ".join(missing) + ". Ejecutá antes run_support.py, run_revenue.py y run_genai.py")
        return 1
    spark = get_spark("serving-views")
    views = {}
    with RunLog(PROCESS) as run:
        for name, (_, source, _, _) in VIEWS.items():
            views[name] = build_view(spark, run, name, spark.read.parquet(str(GOLD / source)), GOLD / name)

    summary = {k: run.data[k] for k in ("run_id", "counts", "balances")}
    summary["tablas"] = {name: {**describe_output(GOLD / name),
                                "esquema": [f"{f.name}: {f.dataType.simpleString()}" for f in df.schema]}
                         for name, df in views.items()}
    summary["consultas_de_referencia"] = reference_queries(views)
    out = EVIDENCE_DIR / "final"
    out.mkdir(parents=True, exist_ok=True)
    (out / "f03_serving_views.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    for name in VIEWS:
        print(f"{name}: {run.data['counts'][f'{name}.filas']} filas")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
