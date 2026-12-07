# Infraestructura y entorno de ejecución

El proyecto no usa contenedores. El entorno validado es **Linux o WSL2 (Ubuntu) con Python 3.11, Java 17, PySpark 3.5.3
en `local[*]` y `cassandra-driver` 3.30.1** (D-01). La consigna pide Google Colab o un entorno equivalente validado, y
este es el equivalente: ahí corrieron el pipeline completo con las pruebas, la idempotencia y el modo demo. Cada
ejecución registra su entorno (`evidence/final/f_pipeline_run.json`, campo `entorno`).

## Qué hace falta

| Componente | Versión | Cómo se instala |
|---|---|---|
| Sistema | Ubuntu en WSL2, o Linux | `wsl --install -d Ubuntu` en Windows |
| Java | 17 (OpenJDK) | `apt install openjdk-17-jdk` |
| Python | 3.11 | `apt install python3.11 python3.11-venv` (PPA deadsnakes) |
| PySpark 3.5.3, `cassandra-driver` 3.30.1 y el resto | fijadas en [`requirements.txt`](../requirements.txt) | `pip install -r requirements.txt` en un entorno virtual |
| AstraDB | Serverless (non-vector), keyspace `cloud_analytics` | Servicio gestionado: se crea en el portal de Astra |

Los pasos completos están en el [Quickstart del README](../README.md#quickstart). Las credenciales de AstraDB van en
`~/.astra/`, fuera del repositorio; [`config/.env.example`](../config/.env.example) documenta las variables sin valores.

## Por qué no hay Docker ni Colab

- **Docker.** Se evaluó un `docker-compose` con Jupyter y PySpark para fijar versiones. No se agregó: la devolución de
  la entrega 2 pidió no ampliar el stack sin necesidad (CF-03), y el Quickstart ya fija las versiones de Java, Python y
  las dependencias. AstraDB es un servicio gestionado, así que no hay Cassandra local que contenerizar.
- **Colab.** No se validó para el pipeline y queda fuera de alcance (PF-03, D-01). En Windows nativo, Spark no escribe
  Parquet sin `winutils.exe`; por eso el entorno validado es WSL2.

## Escala

`local[*]` usa los núcleos de una sola máquina. Alcanza para el dataset del caso: 43.200 eventos y unos 7 minutos de
construcción del lago. El código no depende del modo local; correrlo en un clúster es un próximo paso documentado en
[`arquitectura_final.md` §9](../docs/final/arquitectura_final.md#9-limitaciones-y-próximos-pasos).
