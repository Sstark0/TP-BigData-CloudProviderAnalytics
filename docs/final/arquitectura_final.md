# Arquitectura implementada · versión final (v3.0)

**Fecha:** 07/12/2026 · **Entrega:** final · **Reemplaza a:** arquitectura implementada v2.0 del 15/11/2026
([`docs/entrega2/arquitectura_v2.md`](../entrega2/arquitectura_v2.md))

Este documento describe lo que **está implementado y se ejecuta** con `python scripts/run_pipeline.py`. Todo lo que
aparece en el diagrama tiene un script, una prueba y una evidencia. Lo que no se implementó está en la sección 9,
*Limitaciones y próximos pasos*.

Para encontrar dónde se demuestra cada requisito de la consigna, ver [`matriz_requisitos.md`](matriz_requisitos.md).
Los temas de cada documento:

| Tema | Documento |
|---|---|
| Columnas de cada tabla | [`catalogo_datos.md`](catalogo_datos.md) |
| Controles, linaje, responsables, seguridad y observabilidad | [`gobierno.md`](gobierno.md) |
| Eventos v1 y v2 | [`evolucion_esquema.md`](evolucion_esquema.md) |
| Por qué de cada elección (D-01 a D-28) | [`DECISIONS.md`](../../DECISIONS.md) |

Cada diagrama está en [`docs/diagramas/`](../diagramas/) en tres formatos: `.mmd` (fuente Mermaid, editable), `.png`
(el que se usa en los documentos y la presentación) y `.svg`. Para regenerarlo:
`mmdc -i arquitectura_final.mmd -o arquitectura_final.png -b white -s 2`.

## 1. Vista general

![Arquitectura implementada v3.0](../diagramas/arquitectura_final.png)

**Patrón: híbrido** (D-03).
- Los maestros y la facturación van por batch.
- Los eventos entran por streaming (S1) y, desde Bronze, siguen dos caminos:
  - una **vista reciente** por streaming, con watermark (S2);
  - el **histórico canónico**, por reconciliación batch (B2), que recupera lo que el watermark descarta.
- Gold sale solo del histórico canónico. No es Lambda clásica, porque no hay dos implementaciones de la misma lógica. Tampoco es Kappa pura, porque los CSV mensuales no se tratan como streams.

| Proceso | Qué hace | Script | Decisión |
|---|---|---|---|
| B1 | 7 CSV de Landing a Bronze tipado, con quarantine estructural y conciliación | `run_bronze_batch.py` | D-11 |
| S1 | Eventos JSONL a Bronze con Structured Streaming: `foreachBatch`, checkpoint, manifiesto por lote | `run_bronze_streaming.py` | D-04, D-12 |
| S2 | Bronze a `silver/usage_events_live` en streaming: watermark de 24 h y dedup por `event_id` | `run_silver_events.py` | D-13, D-28 |
| B2 | Bronze completo a `silver/usage_events`: reglas de calidad, dedup, recuperación de tardíos, normalización | `run_silver_events.py` | D-13, D-15, D-26 |
| B3a | Última foto de `customers_orgs` y `resources` en Silver, con códigos normalizados | `run_silver_enrichment.py` | D-14, D-26 |
| B3b | Eventos enriquecidos (LEFT JOIN) y features diarias por organización | `run_silver_enrichment.py` | D-14 |
| B4 | Facturación en Silver: montos originales y en USD (FX política B), reglas de calidad | `run_revenue.py` | D-08, D-09, D-22 |
| B5 | Tickets en Silver: estado, días de resolución, CSAT apto para promediar, reglas de calidad | `run_support.py` | D-23 |
| G1 | Mart FinOps `org_daily_usage_by_service` (organización × día × servicio) | `run_gold_finops.py` | D-16 |
| G2 | Ranking de servicios por costo en ventanas móviles de 14 días | `run_gold_finops.py` | D-17 |
| G3 | `cost_anomaly_mart`: z-score robusto (MAD) y percentil para arranque en frío | `run_cost_anomalies.py` | D-18 |
| G4 | Mart FinOps `revenue_by_org_month` (organización × mes) | `run_revenue.py` | D-22 |
| G5 | Mart de Soporte `tickets_by_org_date` (organización × día × severidad) | `run_support.py` | D-23 |
| G6 | Mart de Producto `genai_tokens_by_org_date` (organización × día) | `run_genai.py` | D-24 |
| G7 | Vistas de serving de las consultas 3 a 5, por alcance (total u organización) | `run_serving_views.py` | D-25 |
| V1 | Carga de las 5 tablas en AstraDB desde Spark y las 5 consultas CQL, comparadas con Spark | `run_serving_astra.py` | D-17, D-25 |
| — | Orquestación: 14 etapas, corte ante fallas, limpieza, modo demo | `run_pipeline.py` | D-19, D-27 |
| — | Controles: Landing, normalización e idempotencia | `check_common.py`, `check_normalization.py`, `check_idempotency.py` | D-20, D-26, D-28 |

Las 14 etapas de `run_pipeline.py`, en orden, son:
1. `landing_check`
2. `bronze_batch`
3. `bronze_streaming`
4. `silver_events`
5. `silver_enrichment`
6. `quality_report`
7. `normalization`
8. `gold_finops`
9. `revenue`
10. `support`
11. `genai`
12. `serving_views`
13. `cost_anomalies`
14. `serving_astra`

El flujo de eventos (S1, S2 y B2: watermark, dedup, late data y checkpoint) no cambió desde la entrega 2 y está
detallado en [`arquitectura_v2.md`](../entrega2/arquitectura_v2.md) §2, con su diagrama
[`flujo_eventos_v2.png`](../diagramas/flujo_eventos_v2.png).

## 2. Qué cambió respecto de la arquitectura v2.0

| v2.0 (entrega 2) | v3.0 (final) | Por qué | Decisión |
|---|---|---|---|
| Facturación solo en Bronze | Silver con montos originales y en USD, y mart `revenue_by_org_month` | La consigna pide revenue en USD con créditos, impuestos y FX aplicado. Se midieron tres políticas de FX y se eligió la B | D-08, D-22 |
| Tickets solo en Bronze | Silver con reglas de CSAT y mart `tickets_by_org_date` | 40 CSAT fuera de escala y 172 en tickets sin resolver | D-23 |
| Tokens de GenAI solo dentro del mart FinOps | Mart `genai_tokens_by_org_date` con cobertura de medición | Los eventos v1 no traen tokens: la ausencia no es un cero | D-24 |
| 2 tablas en Cassandra, partición `org_id` | 5 tablas. Las 3 nuevas tienen partición `scope` (`'all'` o `org_id`) y vistas precalculadas en Gold | Las consultas 3 a 5 no nombran una organización y piden tasas sobre todas | D-25 |
| Sin normalización explícita de códigos | `code()` en Silver para servicio y región, con verificación de dominio en cada ejecución | La consigna pide normalizar regiones y servicios | D-26 |
| Demo con el pipeline completo | `--muestra`: misma ejecución sobre `data/sample/` en un lago aparte, y plan B en tres niveles | Demostración remota reproducible con plan alternativo | D-27 |
| 9 etapas, 75 pruebas | 14 etapas, 125 pruebas (incluida una prueba de cobertura que exige una prueba por regla y por columna) | Integración de los marts nuevos | D-19, F-06 |

## 3. Data Lake: zonas, particiones y archivos

Medido sobre el lago completo después de `run_pipeline.py --clean`, con `spark.sql.shuffle.partitions = 8` (D-07).
Ninguna tabla genera archivos vacíos. Las tablas chicas (menos de unas 5.000 filas) van en un solo archivo y sin
partición, porque particionarlas solo crearía archivos diminutos. Las cifras exactas de cada tabla están en el
catálogo.

| Zona | Tabla | Partición | Archivos | Tamaño | Por qué esa partición | Decisión |
|---|---|---|---:|---:|---|---|
| Bronze | 7 maestros y facturación | `ingest_date` | 1 c/u | 4–25 KB | Una foto por carga; re-ejecutar el mismo día reemplaza la partición | D-11 |
| Bronze | `usage_events` | `ingest_date` / `batch_id` | 120 | 2,9 MB | Un lote = una carpeta: re-ejecutar un lote solo reemplaza la suya | D-12 |
| Silver | `usage_events` | `event_date` | 60 | 2,6 MB | Las consultas y los marts filtran por fecha del evento | D-13 |
| Silver | `usage_events_live` | sin partición (sink de streaming) | 120 | 0,7 MB | Sink exactly-once: un archivo por micro-lote | D-13 |
| Silver | `usage_events_enriched` | `event_date` | 60 | 2,8 MB | Igual que Silver de eventos | D-14 |
| Silver | `org_daily_features`, maestros, `billing_monthly`, `support_tickets` | sin partición | 1 c/u | 7–137 KB | Tablas chicas que se leen enteras | D-14, D-22, D-23 |
| Silver | 3 registros de calidad (`quarantine/source=*_silver`) | `dt` (carga en Bronze) | 1 c/u | 13–197 KB | Contrato de quarantine de E1 | D-15 |
| Gold | `org_daily_usage_by_service`, `cost_anomaly_mart` | `usage_date` | 60 c/u | 0,8 y 1,1 MB | Consultas por rango de fechas | D-16, D-18 |
| Gold | `top_services_by_org_14d`, `revenue_by_org_month`, `tickets_by_org_date`, `genai_tokens_by_org_date` | sin partición | 1 c/u | 13–140 KB | Menos de 16.000 filas cada una | D-17, D-22 a D-24 |
| Gold | 3 vistas de serving (`*_by_scope*`) | sin partición | 1 c/u | 8–17 KB | Solo se usan para cargar Cassandra | D-25 |

**Promoción entre zonas.**
- Cada proceso escribe su tabla completa con `replace_table`: escribe en una carpeta temporal y la reemplaza cuando termina. Si falla en el medio, la tabla anterior queda intacta.
- Antes de escribir, cada proceso concilia entrada contra salida (balances) y, si no cierra, falla.
- Bronze de maestros reemplaza la partición del día, y Bronze de eventos, la carpeta del lote.

## 4. Gold: marts y correspondencia con la consigna

La consigna da nombres de referencia y permite equivalentes si se conserva el grano y se documenta (§7.3).

| Dominio | Mart de la consigna | Tabla implementada | Grano implementado | Diferencia | Decisión |
|---|---|---|---|---|---|
| FinOps | `org_daily_usage_by_service` | igual | `org_id, usage_date, service` | — | D-16 |
| FinOps | `revenue_by_org_month` | igual | `org_id, month` | — | D-22 |
| FinOps | `cost_anomaly_mart` | igual | `org_id, usage_date, service` | `date` se llama `usage_date`, como en el mart que evalúa | D-18 |
| Soporte | `tickets_by_org_date` | igual | `org_id, ticket_date, severity` | `date` se llama `ticket_date` (día de **creación**) | D-23 |
| Producto / GenAI | `genai_tokens_by_org_date` | igual | `org_id, usage_date` | `date` se llama `usage_date`, como en FinOps | D-24 |

Cada mart concilia con su origen. Si algo no cierra, el proceso falla:
- **Silver contra Gold:** facturas y revenue al centavo; tickets, SLA y respuestas de CSAT; eventos, tokens y costo.
- **Entre marts:** las filas genai de FinOps son iguales a `genai_tokens_by_org_date`.
- **Vistas de serving:** el total y la suma por organización son iguales al mart de origen.

## 5. Modelo de serving (keyspace `cloud_analytics`, AstraDB, AWS us-east-2)

Cada consulta lee **una sola partición** y no usa `ALLOW FILTERING`. Cassandra no agrupa entre particiones ni
calcula tasas sobre varias filas, así que las respuestas llegan agregadas desde Spark. La carga es un upsert por
clave primaria, y después se borran las filas que ya no están en Gold (D-17).
- Esquema: [`cql/01_schema.cql`](../../cql/01_schema.cql).
- Consultas: [`cql/02_queries.cql`](../../cql/02_queries.cql).
- Capturas: [`evidence/final/capturas/`](../../evidence/final/capturas/).
- Verificación contra Spark: [`f03_serving.json`](../../evidence/final/f03_serving.json).

| # | Consulta de la consigna | Tabla | Partición | Clustering | Justificación query-first | Filas |
|---|---|---|---|---|---|---:|
| 1 | Costos y requests diarios por organización y servicio en un rango de fechas | `org_daily_usage_by_service` | `org_id` | `usage_date DESC, service ASC` | La organización es la partición; el rango de fechas es un rango sobre el clustering | 11.050 |
| 2 | Top-N servicios por costo en los últimos 14 días | `top_services_by_org_14d` | `org_id` | `window_end_date DESC, cost_rank ASC` | Cassandra no ordena por una métrica: el ranking llega calculado y `LIMIT N` toma los primeros | 15.599 |
| 3 | Tickets críticos y tasa de SLA breach por día, últimos 30 días | `support_daily_by_scope` | `scope` | `ticket_date DESC` | La tasa del total se calcula sumando conteos en Spark; `'all'` o un `org_id` responden con la misma consulta | 1.059 |
| 4 | Revenue mensual con créditos e impuestos, en USD | `revenue_by_scope_month` | `scope` | `month DESC` | Igual que la 3: el total por mes ya agregado, en decimal exacto | 243 |
| 5 | Tokens GenAI y costo estimado por día, cuando existan | `genai_daily_by_scope` | `scope` | `usage_date DESC` | Igual que la 3. Los días sin tokens medidos quedan en NULL, no en 0 | 1.191 |

## 6. Calidad: reglas y resultados

| Fuente | Rechazado | Corregido | Marcado | Registro | Decisión |
|---|---|---|---|---|---|
| Eventos | 0 (`event_id` nulo, unidad que no corresponde a la métrica, unidad vacía no inferible) | 2.038 unidades inferidas | 211 costos negativos | `quarantine/source=usage_events_silver` (2.249) | D-15 |
| Facturación | 0 | 137 créditos nulos a 0, 160 tasas USD forzadas a 1 | 13 subtotales negativos, 13 signos de impuesto inconsistentes, 150 organizaciones que cambian de moneda | `quarantine/source=billing_monthly_silver` (473) | D-08, D-09, D-22 |
| Soporte | 0 | 40 CSAT fuera de escala, excluidos del promedio | 172 CSAT en tickets sin resolver | `quarantine/source=support_tickets_silver` (212) | D-23 |
| Códigos | — | 0 variantes de servicio o región (se verifica en cada ejecución) | — | `evidence/final/f06_normalizacion.json` | D-26 |

Bronze conserva los valores originales, y el registro de calidad guarda cada regla aplicada con su motivo y el
registro original. Así, cualquier corrección se puede revisar y deshacer.

## 7. Parámetros y umbrales

Los de la entrega 2 no cambiaron ([`arquitectura_v2.md`](../entrega2/arquitectura_v2.md) §6):
- watermark de 24 h;
- un archivo por micro-lote;
- tolerancia de costo negativo de −0,01 USD;
- z robusto mayor que 3,5 con exceso mínimo de USD 5;
- línea base de 28 días con 7 de historia mínima;
- percentil 99 para arranque en frío.

Los parámetros nuevos:

| Parámetro | Valor | Dónde | Decisión |
|---|---|---|---|
| Política de FX | B: tasa informada para ARS y EUR; 1 para USD aunque informe otra | B4 | D-08 |
| Escala de CSAT | 1 a 5; fuera de escala se excluye del promedio | B5 | D-23 |
| Ventana de la consulta 3 | 30 días hasta el último día con datos (02/08 al 31/08/2025) | G7 | D-25 |
| Dominio de códigos | 6 servicios (los de la consigna) y 7 regiones (las del dataset) | `src/common/normalize.py` | D-26 |

## 8. Entorno, ejecución y reproducibilidad

- **Entorno validado:** WSL2 (Ubuntu) con Python 3.11, Java 17, PySpark 3.5.3 y `cassandra-driver` 3.30.1 (`evidence/final/f_pipeline_run.json`).
- **Pipeline completo** (`--clean --tests`): unos 15 minutos, de los cuales unos 3 son de pruebas, 7 de construcción del lago y 6 de carga en AstraDB.
- **Idempotencia:** una re-ejecución sin `--clean` no cambia ninguna de las 37 métricas, incluidas las 5 tablas de Cassandra (`evidence/final/f_idempotency.json`).
- **Modo demo:** `--muestra` tarda unos 5 minutos (6:20 en la corrida de la evidencia y 4:31 en el ensayo del 05/12) y nunca carga AstraDB (D-27). Guion con el tiempo de cada etapa: [`guion_demo.md`](guion_demo.md).
- **Plan B:** [`plan_b_demo.md`](plan_b_demo.md).
- **Orden de llegada:** el único resultado que puede variar entre equipos es cuántos eventos llegan "a tiempo" a la vista reciente. Depende del orden de las fechas de los archivos de Landing: 1.428 en el equipo de referencia. Los totales, los marts y las consultas no cambian (D-28).
- **Puesta en marcha:** [README](../../README.md#quickstart).

## 9. Limitaciones y próximos pasos

| Limitación | Impacto | Próximo paso |
|---|---|---|
| Ejecución local (`local[*]`), sin clúster | Alcanza para 43.200 eventos; no está probado a mayor escala | El código no depende del modo local: correrlo en un clúster (Dataproc, EMR o Databricks) y medir |
| El pipeline procesa los archivos presentes (`availableNow`). S1 tiene modo continuo (`--continuous`, un micro-lote por minuto), pero no se mide la latencia | No hay latencia medida de punta a punta (objetivo O4 de E1) | Medir, por lote, el tiempo entre la llegada del archivo y su disponibilidad en Silver |
| La vista reciente depende del orden de llegada simulado por las fechas de los archivos | `usage_events_live` varía entre equipos (D-28) | En producción el orden lo da la llegada real; registrar `arrival_ts` desde el origen |
| Sin tarifa de GenAI en el dataset | El "costo estimado" es el costo de uso del servicio, no tokens × precio | Incorporar la tarifa por modelo cuando exista |
| Política de FX B por supuesto: no hay tasas oficiales en el dataset | El revenue en USD depende de la tasa informada | Tabla de tasas de referencia con fecha y fuente |
| Sin alertas | Un fallo o una anomalía alta se ve en el registro, pero nadie recibe aviso | Notificación al fallar una etapa y ante anomalías de severidad alta |
| Un solo token de AstraDB por persona, con permiso de escritura | El consumo usa el mismo permiso que la carga | Token de solo lectura para consultas, con expiración |
| Las anomalías se evalúan contra spikes conocidos del dataset, no contra etiquetas reales | Las métricas de G3 son una referencia | Validar con casos etiquetados por el área de FinOps |

### Deuda técnica

Son decisiones que simplificaron el MVP y que habría que revisar antes de crecer en volumen o en fuentes.

| Deuda | Por qué se aceptó | Próximo paso |
|---|---|---|
| Cada corrida recalcula Silver y Gold completos (`replace_table`); no hay procesamiento incremental | Con 43.200 eventos el recálculo tarda unos minutos y hace la idempotencia trivial: el resultado no depende de corridas anteriores (D-20) | Un formato transaccional (Delta Lake o Iceberg) con `MERGE` por partición de fecha |
| `cost_anomaly_mart` está en Gold pero no se sirve en Cassandra | La consigna pide cinco consultas desde Cassandra y ninguna es de anomalías; el mart se consulta con Spark | Una tabla query-first de anomalías por organización y fecha, si FinOps la necesita en el serving |
| Un campo nuevo en los eventos (una versión 3 del esquema) se ignoraría sin aviso | El esquema explícito evita inferir tipos de datos sucios (D-02); el costo es que lo que no está en el esquema no se lee | Comparar las claves de cada JSON con el esquema y registrar los campos desconocidos ([`evolucion_esquema.md`](evolucion_esquema.md) §4) |
