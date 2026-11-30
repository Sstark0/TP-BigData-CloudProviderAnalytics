"""Verificación de la base común sobre el dataset real.

Lee las 7 fuentes CSV con el lector común, cuenta filas y filas mal formadas, y deja el registro de la
ejecución. No escribe en ninguna zona del lago: solo lee Landing.

Uso (desde la raíz del repositorio, con el dataset en datalake/landing/):
    python scripts/check_common.py
    python scripts/check_common.py --muestra    # con LANDING_PATH=data/sample (lo hace run_pipeline.py --muestra)

Compara los conteos con el perfil de E1 (dataset completo) o, con --muestra, con los de data/sample/: 20 filas por
CSV y ninguna mal formada. En la muestra no se exige el conteo de recursos con PII (es del dataset completo).

Orden de llegada de los eventos (informativo, D-27)
    El stream toma los archivos de usage_events_stream/ por fecha de modificación: ese es el "orden de llegada".
    De él dependen usage_events_live y la marca a tiempo / tardío de cada evento. El chequeo registra si las fechas
    siguen el orden de los nombres (events_part_0000, 0001, ...) y si hay empates al milisegundo, que dejan el
    orden librado al sistema de archivos. No falla: el orden es una propiedad de cómo se copió el dataset.
"""
import argparse
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from src.common.config import EVENTS_DIR, EVIDENCE_DIR, LANDING
from src.common.io import CORRUPT, add_technical_columns, read_landing_csv
from src.common.runlog import RunLog
from src.common.schemas import CSV_COLUMNS
from src.common.spark import get_spark

EXPECTED_ROWS = {"customers_orgs": 80, "users": 800, "resources": 400, "support_tickets": 1000,
                 "marketing_touches": 1500, "nps_surveys": 92, "billing_monthly": 240}
EXPECTED_PII = 85
SAMPLE_ROWS = 20                               # data/sample/: las primeras 20 filas de cada CSV (data/README.md)


def arrival_order(events_dir: Path) -> dict:
    """Cómo quedó el orden de llegada de los archivos de eventos (fecha de modificación al milisegundo)."""
    files = sorted(events_dir.glob("*.jsonl"))
    ms = [f.stat().st_mtime_ns // 1_000_000 for f in files]
    by_time = [f.name for _, f in sorted(zip(ms, files), key=lambda x: x[0])]
    return {"archivos": len(files), "fechas_distintas_al_ms": len(set(ms)),
            "orden_por_fecha_igual_al_de_los_nombres": len(set(ms)) == len(ms) and by_time == [f.name for f in files],
            "primeros_por_fecha": by_time[:3]}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--muestra", action="store_true", help="comparar con los conteos de data/sample/")
    args = parser.parse_args()
    expected = {s: SAMPLE_ROWS for s in CSV_COLUMNS} if args.muestra else EXPECTED_ROWS
    spark = get_spark("check-common")
    with RunLog("e2_01_check_common") as run:
        run.add_inputs([LANDING / f"{s}.csv" for s in CSV_COLUMNS])
        for source in CSV_COLUMNS:
            df = add_technical_columns(read_landing_csv(spark, source), run.run_id).cache()
            run.count(f"{source}.filas", df.count())
            run.count(f"{source}.mal_formadas", df.where(F.col(CORRUPT).isNotNull()).count())
            run.count(f"{source}.columnas_tecnicas_nulas",
                      df.where(F.col("source_file").isNull() | F.col("arrival_ts").isNull()).count())
        pii = read_landing_csv(spark, "resources").where(F.col("tags_json").contains("pii:true")).count()
        run.count("resources.con_tag_pii", pii)
        run.param("referencia", "muestra (data/sample/)" if args.muestra else "perfil E1 (dataset completo)")
        order = arrival_order(EVENTS_DIR)
        for key, value in order.items():
            run.param(f"orden_de_llegada.{key}", value)
        print(f"orden de llegada de los eventos: {order}")
        ok = (all(run.data["counts"][f"{s}.filas"] == n for s, n in expected.items())
              and all(run.data["counts"][f"{s}.mal_formadas"] == 0 for s in CSV_COLUMNS if args.muestra)
              and (args.muestra or pii == EXPECTED_PII))
        run.param("coincide_con_la_referencia" if args.muestra else "coincide_con_perfil_e1", ok)
    out = EVIDENCE_DIR / "entrega2"
    out.mkdir(parents=True, exist_ok=True)
    shutil.copy(run.path, out / "e2_01_base_comun.json")
    spark.stop()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
