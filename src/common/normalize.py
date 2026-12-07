"""
Normalización de códigos de servicio y región (entrega final, F-06, D-26).

    service y region son claves de agrupación: el mart FinOps agrupa por servicio, las consultas filtran por él y
    los eventos se cruzan con resources. Una variante de escritura ("Compute", " us-east") partiría una misma
    categoría en dos filas sin que nada falle.

Qué hace
    code(col)   minúsculas y sin espacios en los extremos. Se aplica en Silver a service y region de eventos
                (batch y streaming) y de resources, y a hq_region de organizaciones. Bronze conserva el valor original.

Dominio
    - SERVICES son los seis servicios que nombra la consigna. 
    - REGIONS son las siete regiones del dataset: la consigna no las enumera. 
    - scripts/check_normalization.py compara lo que hay en Silver con estos dominios y cuenta cada valor que la normalización cambió. 
        Hoy no cambia ninguno y no hay valores fuera del dominio, así que no hace
        falta un mapeo de variantes. Si aparece una variante que code() no resuelve (por ejemplo "us-east-1"), el
        script la muestra fuera del dominio y el mapeo se agrega acá.
"""
from pyspark.sql import Column
from pyspark.sql import functions as F

SERVICES = ("analytics", "compute", "database", "genai", "networking", "storage")
REGIONS = ("ap-northeast", "ap-south", "eu-central", "eu-west", "sa-east", "us-east", "us-west")


def code(column: str) -> Column:
    """Código normalizado: minúsculas, sin espacios en los extremos. NULL sigue siendo NULL."""
    return F.lower(F.trim(F.col(column)))
