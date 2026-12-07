"""Normalización de servicios y regiones (entrega final, F-06, D-26): evidencia sobre el lago real.

Uso (desde la raíz del repositorio, con el lago ya construido):
    python scripts/check_normalization.py

Para cada columna de código (service, region, hq_region) de cada fuente, compara Bronze con Silver (para los maestros,
la última foto de Bronze, que es la que lee Silver; para los eventos, todos los lotes completos, con duplicados):
    valores distintos y cantidad de filas de cada uno, en Bronze y en Silver
    variantes   valores de Bronze que la normalización cambió (por ejemplo "Compute " → "compute") y cuántas filas
    fuera_del_dominio   valores de Silver que no están en SERVICES o REGIONS de src/common/normalize.py
    nulos
Además cruza cada evento con su recurso: el servicio y la región del evento tienen que ser los del recurso.
Deja el resultado en evidence/final/f06_normalizacion.json y termina con código 1 si hay valores fuera del dominio
o eventos que no coinciden con su recurso.
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.batch.silver_masters import latest_snapshot
from src.common.config import BRONZE, EVIDENCE_DIR, SILVER
from src.common.normalize import REGIONS, SERVICES, code
from src.common.runlog import utc_now
from src.common.spark import get_spark
from src.streaming.bronze_events import Paths, read_bronze_events

# (fuente, tabla de Bronze, tabla de Silver, columna, dominio)
COLUMNS = [
    ("usage_events", "usage_events", "usage_events", "service", SERVICES),
    ("usage_events", "usage_events", "usage_events", "region", REGIONS),
    ("resources", "resources", "resources", "service", SERVICES),
    ("resources", "resources", "resources", "region", REGIONS),
    ("customers_orgs", "customers_orgs", "customers_orgs", "hq_region", REGIONS),
]


def distinct_values(df: DataFrame, column: str) -> dict:
    return {r[0] if r[0] is not None else "∅": r[1] for r in df.groupBy(column).count().orderBy(column).collect()}


def profile(bronze: DataFrame, silver: DataFrame, column: str, domain) -> dict:
    """Perfil de una columna de código: Bronze, Silver, variantes que se normalizaron y valores fuera del dominio."""
    variants = (bronze.where(F.col(column) != code(column))
                .groupBy(F.col(column).alias("original"), code(column).alias("normalizado")).count().collect())
    silver_values = distinct_values(silver, column)
    return {
        "bronze": distinct_values(bronze, column),
        "silver": silver_values,
        "variantes_normalizadas": [{"original": r.original, "normalizado": r.normalizado, "filas": r["count"]}
                                   for r in variants],
        "fuera_del_dominio": {v: n for v, n in silver_values.items() if v not in domain and v != "∅"},
        "nulos_silver": silver_values.get("∅", 0),
    }


def resource_mismatches(events: DataFrame, resources: DataFrame) -> dict:
    """Eventos cuyo servicio o región no son los de su recurso (Silver contra Silver)."""
    joined = events.select("resource_id", "service", "region").join(
        resources.select("resource_id", F.col("service").alias("r_service"), F.col("region").alias("r_region")),
        "resource_id", "left")
    return {"eventos": joined.count(),
            "sin_recurso": joined.where(F.col("r_service").isNull()).count(),
            "servicio_distinto": joined.where(F.col("service") != F.col("r_service")).count(),
            "region_distinta": joined.where(F.col("region") != F.col("r_region")).count()}


def main() -> int:
    spark = get_spark("check-normalization")
    columns = {}
    for source, bronze_table, silver_table, column, domain in COLUMNS:
        bronze = (read_bronze_events(spark, Paths()) if bronze_table == "usage_events"
                  else latest_snapshot(spark, BRONZE / bronze_table))     # la foto que usa Silver (D-11)
        silver = spark.read.parquet(str(SILVER / silver_table))
        columns[f"{source}.{column}"] = profile(bronze, silver, column, domain)
    cross = resource_mismatches(spark.read.parquet(str(SILVER / "usage_events")),
                                spark.read.parquet(str(SILVER / "resources")))
    spark.stop()

    out_of_domain = sum(len(c["fuera_del_dominio"]) for c in columns.values())
    variants = sum(len(c["variantes_normalizadas"]) for c in columns.values())
    ok = out_of_domain == 0 and cross["servicio_distinto"] == 0 and cross["region_distinta"] == 0
    summary = {"generado_utc": utc_now(), "dominio": {"servicios": list(SERVICES), "regiones": list(REGIONS)},
               "columnas": columns, "eventos_contra_recursos": cross,
               "resumen": {"variantes_normalizadas": variants, "valores_fuera_del_dominio": out_of_domain,
                           "hace_falta_mapeo": out_of_domain > 0, "ok": ok}}
    out = EVIDENCE_DIR / "final"
    out.mkdir(parents=True, exist_ok=True)
    (out / "f06_normalizacion.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    for name, c in columns.items():
        print(f"{name:26} Bronze {len(c['bronze'])} valores · Silver {len(c['silver'])} · variantes "
              f"{len(c['variantes_normalizadas'])} · fuera del dominio {len(c['fuera_del_dominio'])}")
    print(f"eventos contra recursos: {cross}")
    print("ok" if ok else "HAY VALORES FUERA DEL DOMINIO O EVENTOS QUE NO COINCIDEN CON SU RECURSO")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
