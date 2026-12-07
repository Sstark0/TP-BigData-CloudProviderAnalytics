# Matriz requisito → componente → evidencia

**Entrega:** final · **Paquete:** F-05 (B-12) · **Reemplaza a:** la matriz de la entrega 1
([`docs/entrega1/matriz_requisitos.md`](../entrega1/matriz_requisitos.md)), que relacionaba requisitos con
componentes **propuestos**.

Cada fila apunta a un requisito de la consigna y a dónde se demuestra: el código que lo implementa, la evidencia de una
ejecución real y la decisión que lo justifica.

**Dónde está cada cosa:**
- Las rutas de código son relativas a la raíz del repositorio.
- Las evidencias `f_*` y `f0*` están en [`evidence/final/`](../../evidence/final/), y las `e2_*`, en [`evidence/entrega2/`](../../evidence/entrega2/). Los registros de la entrega 2 siguen siendo válidos para lo que no cambió en la final.
- Las decisiones (`D-xx`) están en [`DECISIONS.md`](../../DECISIONS.md).

## 1. Alcance funcional y técnico obligatorio (consigna §7.2)

| Requisito | Componente | Evidencia | Decisión |
|---|---|---|---|
| Pipeline completo desde las fuentes hasta el consumo, con batch y streaming operativos | `scripts/run_pipeline.py` (14 etapas), `src/batch/`, `src/streaming/`, `src/gold/`, `src/serving/` | `f_pipeline_run.json`: pruebas OK y 14 etapas en "ok" | D-03, D-19 |
| Arquitectura final consistente con la implementación y trazable | [`arquitectura_final.md`](arquitectura_final.md), `docs/diagramas/arquitectura_final.mmd`, esta matriz | Cada proceso del diagrama tiene script, prueba y evidencia (§1 de la arquitectura) | — |
| Data Lake Landing / Bronze / Silver / Gold en Parquet, con particionamiento, promoción, calidad y evolución de esquema documentados | `src/common/config.py`, `src/common/io.py` (`replace_table`), [`evolucion_esquema.md`](evolucion_esquema.md) | [`catalogo_datos.md`](catalogo_datos.md) (partición, archivos y tamaño de cada tabla), `f_catalogo.json` | D-02, D-11 a D-16 |
| Procesamiento Spark correcto, escalable para el alcance y evidenciado con logs, conteos y resultados | PySpark 3.5.3 con DataFrames; conciliación por balances en cada proceso (`src/common/runlog.py`) | `datalake/_runs/<proceso>/<run_id>.json` (conteos y balances); resumen en `f_pipeline_run.json` | D-07, D-19 |
| Persistencia y serving en Cassandra/AstraDB con modelado query-first | `cql/01_schema.cql` (5 tablas), `src/serving/cassandra.py`, `scripts/run_serving_astra.py` | `f03_serving.json`: 5 tablas iguales a Gold, 5 consultas iguales a Spark | D-17, D-25 |
| Analítica integrada, con métricas y limitaciones | `src/gold/anomalies.py` (`cost_anomaly_mart`) | `e2_09_cost_anomalies.json`: 222 spikes, 34 de 34 spikes conocidos detectados | D-18 |
| Calidad, quarantine, metadatos, linaje, responsabilidades, seguridad y observabilidad | [`gobierno.md`](gobierno.md), `src/common/catalog.py`, `scripts/trace_lineage.py` | `quarantine/source=*`, `e2_11_linaje_ejemplo.json`, `f06_normalizacion.json` | D-15, D-21, D-26 |
| Configuración externalizada, manejo de errores, idempotencia, pruebas y limpieza/reinicio | `config/.env.example`, `src/common/config.py`, `run_pipeline.py --clean`, `check_idempotency.py`, `tests/` | `f_idempotency.json` (37 de 37 métricas iguales), `f_pipeline_rerun.json` | D-01, D-19, D-20 |
| Documentación técnica y presentación ejecutiva | `docs/final/`, `README.md`, presentación (F-09) | Esta matriz, sección 5 | — |
| Demostración remota reproducible y defensa con todos los integrantes | `run_pipeline.py --muestra`, `scripts/run_queries_offline.py`, [`guion_demo.md`](guion_demo.md), [`plan_b_demo.md`](plan_b_demo.md), guías de [`defensa/`](defensa/README.md) | `f_pipeline_muestra.json`, tiempos del ensayo en `guion_demo.md` | D-27 |

## 2. Capacidades técnicas (consigna §4)

| Capacidad | Requisito | Componente | Evidencia | Decisión |
|---|---|---|---|---|
| Ingesta batch | CSV de Landing a Bronze Parquet particionado, esquema explícito, columnas técnicas | `src/batch/bronze.py`, `scripts/run_bronze_batch.py` | `e2_02_bronze_batch.json`; 4.112 filas, 0 en quarantine | D-10, D-11 |
| Ingesta streaming | Structured Streaming desde JSONL, esquema explícito, watermark, dedup por `event_id`, late data, checkpoint | `src/streaming/bronze_events.py` (S1), `src/streaming/silver_events_live.py` (S2), `src/batch/silver_events.py` (B2) | `e2_03_bronze_streaming.json`, `e2_04_silver_events.json` | D-04, D-06, D-12, D-13 |
| Calidad | Reglas verificables, separación o bloqueo de inválidos, quarantine en Parquet | Reglas en `silver_events.py`, `silver_billing.py`, `silver_tickets.py`; quarantine estructural en Bronze | `e2_06_quality_rules.json`, `f02_revenue.json`, `f02b_tickets.json`; prueba por regla (`tests/test_coverage_final.py`) | D-15, D-22, D-23 |
| Silver | Normalización de números, fechas, regiones y servicios; joins con dimensiones; nulos y outliers; compatibilidad v1/v2 | `src/common/normalize.py`, `src/batch/silver_masters.py` (LEFT JOIN), D-05 para numéricos | `f06_normalizacion.json`, `e2_05_silver_enrichment.json`, [`evolucion_esquema.md`](evolucion_esquema.md) | D-05, D-14, D-26 |
| Features | `daily_cost_usd`, `requests`, `cpu_hours`, `storage_gb_hours`, `genai_tokens`, `carbon_kg` cuando existan | `src/batch/silver_features.py` (`org_daily_features`), `src/gold/finops.py` | `e2_05_silver_enrichment.json`; 4.580 filas, costo total USD 147.433,98 | D-14 |
| Anomalías | Flags o scores con método justificado | `src/gold/anomalies.py`: z robusto (MAD) y percentil para arranque en frío | `e2_09_cost_anomalies.json` | D-18 |
| Gold | Marts de FinOps, Soporte y Producto con granos claros | `src/gold/finops.py`, `revenue.py`, `support.py`, `genai.py` | `e2_07_gold_finops.json`, `f02_revenue.json`, `f02b_tickets.json`, `f02c_genai.json` | D-16, D-22 a D-24 |
| Serving | Keyspace Cassandra/AstraDB, tablas query-first, carga desde Spark | `cql/01_schema.cql`, `src/serving/cassandra.py` (driver en `foreachPartition`) | `f03_serving.json`, `evidence/final/capturas/` | D-17, D-25 |
| Idempotencia | Reprocesamiento sin duplicados: checkpoints, claves naturales, upserts | Checkpoints de S1 y S2, manifiesto de lotes, `replace_table`, upsert y limpieza en Cassandra | `f_idempotency.json` (37/37) | D-04, D-20 |
| Performance | Particionado sensato, control de archivos, coalesce/repartition, tamaños y rutas | `spark.sql.shuffle.partitions = 8`; `replace_table` escribe con `repartition` por la columna de partición o `coalesce` a un archivo (`src/common/io.py`); un archivo por micro-lote en S1 y S2 | [`arquitectura_final.md`](arquitectura_final.md) §3, [`catalogo_datos.md`](catalogo_datos.md) | D-07, D-12, D-16 |
| Gobierno | Calidad, metadatos, linaje, responsabilidades, seguridad, observabilidad | [`gobierno.md`](gobierno.md), catálogo como código | `f_catalogo.json` (0 columnas sin describir), `e2_11_linaje_ejemplo.json` | D-21 |
| Documentación | Diagrama, diccionario, decisiones, trade-offs, pruebas, Quickstart, evidencias | `docs/final/`, `DECISIONS.md`, `README.md`, `tests/` | Esta matriz | — |

## 3. Marts de Gold (consigna §7.3)

| Mart de la consigna | Grano pedido | Implementado | Código | Evidencia | Decisión |
|---|---|---|---|---|---|
| `org_daily_usage_by_service` | `org_id, usage_date, service` | igual: 11.050 filas | `src/gold/finops.py` | `e2_07_gold_finops.json` | D-16 |
| `revenue_by_org_month` | `org_id, month` | igual: 240 filas, USD 164.293,06 | `src/gold/revenue.py` | `f02_revenue.json` | D-08, D-22 |
| `cost_anomaly_mart` | `org_id, date, service` | `org_id, usage_date, service`: 11.050 filas | `src/gold/anomalies.py` | `e2_09_cost_anomalies.json` | D-18 |
| `tickets_by_org_date` | `org_id, date, severity` | `org_id, ticket_date, severity`: 984 filas | `src/gold/support.py` | `f02b_tickets.json` | D-23 |
| `genai_tokens_by_org_date` | `org_id, date` | `org_id, usage_date`: 1.131 filas | `src/gold/genai.py` | `f02c_genai.json` | D-24 |

Los nombres de fecha equivalentes están explicados en [`arquitectura_final.md`](arquitectura_final.md) §4.

## 4. Consultas desde Cassandra/AstraDB (consigna §7.4)

Para cada consulta, la consigna pide el CQL, la justificación query-first y una captura o salida reproducible.

| # | Consulta | CQL | Justificación query-first | Captura | Salida reproducible |
|---|---|---|---|---|---|
| 1 | Costos y requests diarios por organización y servicio en un rango de fechas | `cql/02_queries.cql`, consulta 1 | [`arquitectura_final.md`](arquitectura_final.md) §5, D-17 | `f03_q1.png` | `f03_serving.json` (consulta 1, igual a Spark) |
| 2 | Top-N servicios por costo acumulado en los últimos 14 días | consulta 2 | §5, D-17 | `f03_q2.png` | consulta 2 |
| 3 | Tickets críticos y tasa de SLA breach por día, últimos 30 días | consulta 3 | §5, D-25 | `f03_q3.png` | consulta 3 |
| 4 | Revenue mensual con créditos e impuestos, en USD | consulta 4 | §5, D-25 | `f03_q4.png` | consulta 4 |
| 5 | Tokens GenAI y costo estimado por día, cuando existan | consulta 5 | §5, D-24, D-25 | `f03_q5_1.png`, `f03_q5_2.png` | consulta 5 |

Sin conexión a AstraDB, las cinco se reproducen con `python scripts/run_queries_offline.py`, que las compara con la
salida guardada de Cassandra (D-27).

## 5. Artefactos finales (consigna §7.5)

| Artefacto | Contenido pedido | Dónde |
|---|---|---|
| Repositorio definitivo | Código, notebooks, jobs, configuración, pruebas, CQL, muestra/instrucciones, evidencias | `src/`, `scripts/`, `notebooks/`, `config/.env.example`, `tests/`, `cql/`, `data/` (muestra e instrucciones), `evidence/` |
| README Quickstart | Requisitos, versiones, instalación, configuración, ejecución, pruebas, limpieza, problemas | [`README.md`](../../README.md#quickstart), ejecutado completo con `--clean` en el entorno validado.|
| Documentación técnica | Arquitectura, diccionario, serving, calidad, gobierno, linaje, decisiones, limitaciones | [`arquitectura_final.md`](arquitectura_final.md) (incluye serving §5, calidad §6 y limitaciones §9), [`catalogo_datos.md`](catalogo_datos.md), [`gobierno.md`](gobierno.md), [`evolucion_esquema.md`](evolucion_esquema.md), [`DECISIONS.md`](../../DECISIONS.md) |
| Presentación ejecutiva | Contexto, propuesta, arquitectura, tecnologías, proceso, resultados, consultas | F-09, enlazada desde el README |
| Video explicativo | Recorrido por la presentación y el pipeline | F-09, enlazado desde el README |
| Defensa oral remota | Demo y respuesta técnica | [`plan_b_demo.md`](plan_b_demo.md), guías de [`defensa/`](defensa/) |

## 6. Criterios de aceptación final (consigna §7.6)

| Criterio | Cómo se cumple | Evidencia |
|---|---|---|
| El flujo end-to-end se ejecuta y cumple el alcance mínimo | `run_pipeline.py --clean --tests`: 14 etapas, de Landing a las 5 consultas | `f_pipeline_run.json` |
| Las cinco consultas se responden desde Cassandra/AstraDB con evidencias | Sección 4 | `f03_serving.json`, `evidence/final/capturas/` |
| La arquitectura y la documentación coinciden con el producto real | El diagrama solo muestra lo que se ejecuta. El catálogo se genera del lago y falla si una columna no está descrita | [`arquitectura_final.md`](arquitectura_final.md), `f_catalogo.json` |
| El pipeline es idempotente y puede reiniciarse o reprocesarse sin duplicar | Re-ejecución completa sin `--clean`; `--clean` reconstruye desde Landing | `f_idempotency.json` (37/37) |
| Las reglas de calidad, quarantine, metadatos y linaje son verificables | Registro por regla con el registro original; una prueba por regla; linaje fila por fila hasta Landing | `quarantine/source=*`, `tests/test_coverage_final.py`, `e2_11_linaje_ejemplo.json` |
| El repositorio no contiene credenciales ni datos sensibles | `.gitignore` de `datalake/**`, `.env` y Secure Connect Bundle. Revisión antes de cada commit. `email` nunca sale de Bronze | [`gobierno.md`](gobierno.md) §5, `tests/test_catalog.py` |
| La solución se reproduce en forma remota mediante el Quickstart | README con corrida completa desde cero (`--clean`); modo demo con la muestra. | `f_pipeline_run.json`, `f_pipeline_muestra.json` |
| La presentación, el video y la defensa comunican con un storytelling coherente | F-09: presentación revisada por los cinco y ensayo completo | Presentación y video enlazados en el README |
