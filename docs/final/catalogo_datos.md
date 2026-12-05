# Catálogo de datos (diccionario preliminar)

**Generado:** 2026-11-30T01:55:43Z con `python scripts/build_catalog.py` · **No editar a mano:** las descripciones están en `src/common/catalog.py` y las cifras salen del lago.

Clasificación: **interna** (operativo, sin datos personales ni financieros por cliente) · **confidencial** (información comercial o financiera de clientes) · **personal** (identifica a una persona). Responsables: roles de `docs/entrega2/plan_trabajo.md` §1. Gobierno: [`gobierno.md`](../entrega2/gobierno.md).

## Resumen

| Tabla | Capa | Grano | Filas | Partición | Clasificación | Responsable |
|---|---|---|---:|---|---|---|
| [`bronze/customers_orgs`](#bronzecustomers_orgs) | Bronze | Organización | 80 | ingest_date | confidencial | Batch y calidad |
| [`bronze/users`](#bronzeusers) | Bronze | Usuario | 800 | ingest_date | personal | Batch y calidad |
| [`bronze/resources`](#bronzeresources) | Bronze | Recurso | 400 | ingest_date | interna | Batch y calidad |
| [`bronze/support_tickets`](#bronzesupport_tickets) | Bronze | Ticket | 1.000 | ingest_date | confidencial | Batch y calidad |
| [`bronze/marketing_touches`](#bronzemarketing_touches) | Bronze | Contacto | 1.500 | ingest_date | interna | Batch y calidad |
| [`bronze/nps_surveys`](#bronzenps_surveys) | Bronze | Encuesta | 92 | ingest_date | confidencial | Batch y calidad |
| [`bronze/billing_monthly`](#bronzebilling_monthly) | Bronze | Factura | 240 | ingest_date | confidencial | Batch y calidad |
| [`bronze/usage_events`](#bronzeusage_events) | Bronze | Evento (tal como llegó) | 43.200 | ingest_date / batch_id | confidencial | Streaming |
| [`silver/usage_events_live`](#silverusage_events_live) | Silver | Evento a tiempo | 1.428 | — | confidencial | Streaming |
| [`silver/usage_events`](#silverusage_events) | Silver | Evento único | 43.200 | event_date | confidencial | Streaming |
| [`quarantine/source=usage_events_silver`](#quarantinesourceusage_events_silver) | Silver | Evento × regla | 2.249 | dt | confidencial | Batch y calidad |
| [`silver/customers_orgs`](#silvercustomers_orgs) | Silver | Organización | 80 | — | confidencial | Batch y calidad |
| [`silver/resources`](#silverresources) | Silver | Recurso | 400 | — | interna | Batch y calidad |
| [`silver/usage_events_enriched`](#silverusage_events_enriched) | Silver | Evento único | 43.200 | event_date | confidencial | Batch y calidad |
| [`silver/org_daily_features`](#silverorg_daily_features) | Silver | Organización × día | 4.580 | — | confidencial | Batch y calidad |
| [`gold/org_daily_usage_by_service`](#goldorg_daily_usage_by_service) | Gold | Organización × día × servicio | 11.050 | usage_date | confidencial | Gold y serving |
| [`gold/top_services_by_org_14d`](#goldtop_services_by_org_14d) | Gold | Organización × fin de ventana × posición | 15.599 | — | confidencial | Gold y serving |
| [`silver/billing_monthly`](#silverbilling_monthly) | Silver | Factura | 240 | — | confidencial | Batch y calidad |
| [`quarantine/source=billing_monthly_silver`](#quarantinesourcebilling_monthly_silver) | Silver | Factura × regla | 473 | dt | confidencial | Batch y calidad |
| [`gold/revenue_by_org_month`](#goldrevenue_by_org_month) | Gold | Organización × mes | 240 | — | confidencial | Gold y serving |
| [`silver/support_tickets`](#silversupport_tickets) | Silver | Ticket | 1.000 | — | confidencial | Batch y calidad |
| [`quarantine/source=support_tickets_silver`](#quarantinesourcesupport_tickets_silver) | Silver | Ticket × regla | 212 | dt | confidencial | Batch y calidad |
| [`gold/tickets_by_org_date`](#goldtickets_by_org_date) | Gold | Organización × día × severidad | 984 | — | confidencial | Gold y serving |
| [`gold/genai_tokens_by_org_date`](#goldgenai_tokens_by_org_date) | Gold | Organización × día | 1.131 | — | confidencial | Gold y serving |
| [`gold/support_daily_by_scope`](#goldsupport_daily_by_scope) | Gold | Alcance × día | 1.059 | — | confidencial | Gold y serving |
| [`gold/revenue_by_scope_month`](#goldrevenue_by_scope_month) | Gold | Alcance × mes | 243 | — | confidencial | Gold y serving |
| [`gold/genai_daily_by_scope`](#goldgenai_daily_by_scope) | Gold | Alcance × día | 1.191 | — | confidencial | Gold y serving |
| [`gold/cost_anomaly_mart`](#goldcost_anomaly_mart) | Gold | Organización × día × servicio | 11.050 | usage_date | confidencial | Batch y calidad |
| [`cassandra/cloud_analytics.org_daily_usage_by_service`](#cassandracloud_analyticsorg_daily_usage_by_service) | Serving | Organización × día × servicio | — | — | confidencial | Gold y serving |
| [`cassandra/cloud_analytics.top_services_by_org_14d`](#cassandracloud_analyticstop_services_by_org_14d) | Serving | Organización × fin de ventana × posición | — | — | confidencial | Gold y serving |
| [`cassandra/cloud_analytics.support_daily_by_scope`](#cassandracloud_analyticssupport_daily_by_scope) | Serving | Alcance × día | — | — | confidencial | Gold y serving |
| [`cassandra/cloud_analytics.revenue_by_scope_month`](#cassandracloud_analyticsrevenue_by_scope_month) | Serving | Alcance × mes | — | — | confidencial | Gold y serving |
| [`cassandra/cloud_analytics.genai_daily_by_scope`](#cassandracloud_analyticsgenai_daily_by_scope) | Serving | Alcance × día | — | — | confidencial | Gold y serving |

## bronze/customers_orgs

Clientes: plan, industria, región y ciclo de vida; tipada, una foto por carga.

- **Grano:** Organización · **Clave:** `org_id` · **Decisión:** D-11
- **Proceso:** B1 · run_bronze_batch.py · **Origen:** `landing/customers_orgs.csv`
- **Clasificación:** confidencial · **Responsable:** Batch y calidad (Stephanie Amairany Castillo Avendaño)
- **Física:** 80 filas · 1 archivo · 7 KB · partición: ingest_date

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `org_id` | string | Identificador de la organización cliente |  |
| `org_name` | string | Nombre de la organización |  |
| `industry` | string | Industria de la organización |  |
| `hq_region` | string | Región de la casa central de la organización (por ejemplo us-east, eu-west, sa-east) |  |
| `plan_tier` | string | Plan contratado (free, standard, pro, enterprise) |  |
| `is_enterprise` | boolean | La organización es cliente enterprise |  |
| `signup_date` | date | Fecha de alta de la organización |  |
| `sales_rep` | string | Código del representante comercial (seudónimo, no identifica a la persona) | seudónimo |
| `lifecycle_stage` | string | Etapa del ciclo de vida del cliente (lead, prospect, active, at_risk, churned) |  |
| `marketing_source` | string | Canal por el que llegó el cliente |  |
| `nps_score` | double | Puntaje NPS (0 a 10) |  |
| `source_file` | string | Archivo de Landing del que vino la fila (linaje hasta el origen) | linaje |
| `arrival_ts` | timestamp | Fecha de modificación del archivo en Landing: cuándo llegó el dato | linaje |
| `ingest_ts` | timestamp | Momento en que la fila se escribió en Bronze | linaje |
| `run_id` | string | Ejecución que escribió la fila; su registro está en datalake/_runs/<proceso>/<run_id>.json | linaje |
| `ingest_date` | date | Día de carga en Bronze (partición): una foto por día de carga | linaje |

## bronze/users

Usuarios de cada organización; tipada, una foto por carga.

- **Grano:** Usuario · **Clave:** `user_id` · **Decisión:** D-11
- **Proceso:** B1 · run_bronze_batch.py · **Origen:** `landing/users.csv`
- **Clasificación:** personal · **Responsable:** Batch y calidad (Stephanie Amairany Castillo Avendaño)
- **Física:** 800 filas · 1 archivo · 24 KB · partición: ingest_date

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `user_id` | string | Identificador del usuario |  |
| `org_id` | string | Identificador de la organización cliente |  |
| `email` | string | Correo del usuario (dato personal; no sale de Bronze) | personal |
| `role` | string | Rol del usuario en su organización (admin, analyst, developer, devops, data_engineer, ml_engineer) |  |
| `active` | boolean | El usuario está activo |  |
| `created_at` | date | Fecha de creación |  |
| `last_login` | date | Fecha del último ingreso |  |
| `source_file` | string | Archivo de Landing del que vino la fila (linaje hasta el origen) | linaje |
| `arrival_ts` | timestamp | Fecha de modificación del archivo en Landing: cuándo llegó el dato | linaje |
| `ingest_ts` | timestamp | Momento en que la fila se escribió en Bronze | linaje |
| `run_id` | string | Ejecución que escribió la fila; su registro está en datalake/_runs/<proceso>/<run_id>.json | linaje |
| `ingest_date` | date | Día de carga en Bronze (partición): una foto por día de carga | linaje |

## bronze/resources

Recursos de nube de cada organización, con etiquetas; tipada, una foto por carga.

- **Grano:** Recurso · **Clave:** `resource_id` · **Decisión:** D-11
- **Proceso:** B1 · run_bronze_batch.py · **Origen:** `landing/resources.csv`
- **Clasificación:** interna · **Responsable:** Batch y calidad (Stephanie Amairany Castillo Avendaño)
- **Física:** 400 filas · 1 archivo · 12 KB · partición: ingest_date

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `resource_id` | string | Identificador del recurso de nube |  |
| `org_id` | string | Identificador de la organización cliente |  |
| `service` | string | Servicio de nube (compute, storage, database, networking, analytics, genai) |  |
| `region` | string | Región de nube del recurso o del evento |  |
| `created_at` | date | Fecha de creación |  |
| `state` | string | Estado del recurso (running, stopped, terminated) |  |
| `tags_json` | string | Etiquetas del recurso como texto JSON, tal como llegan | puede indicar PII |
| `source_file` | string | Archivo de Landing del que vino la fila (linaje hasta el origen) | linaje |
| `arrival_ts` | timestamp | Fecha de modificación del archivo en Landing: cuándo llegó el dato | linaje |
| `ingest_ts` | timestamp | Momento en que la fila se escribió en Bronze | linaje |
| `run_id` | string | Ejecución que escribió la fila; su registro está en datalake/_runs/<proceso>/<run_id>.json | linaje |
| `ingest_date` | date | Día de carga en Bronze (partición): una foto por día de carga | linaje |

## bronze/support_tickets

Tickets de soporte con severidad, SLA y CSAT; tipada, una foto por carga.

- **Grano:** Ticket · **Clave:** `ticket_id` · **Decisión:** D-11
- **Proceso:** B1 · run_bronze_batch.py · **Origen:** `landing/support_tickets.csv`
- **Clasificación:** confidencial · **Responsable:** Batch y calidad (Stephanie Amairany Castillo Avendaño)
- **Física:** 1.000 filas · 1 archivo · 19 KB · partición: ingest_date

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `ticket_id` | string | Identificador del ticket de soporte |  |
| `org_id` | string | Identificador de la organización cliente |  |
| `category` | string | Categoría del ticket |  |
| `severity` | string | alta, media o revisar (en anomalías); severidad del ticket (en soporte) |  |
| `created_at` | date | Fecha de creación |  |
| `resolved_at` | date | Fecha de resolución del ticket |  |
| `csat` | double | Satisfacción del cliente (1 a 5); en Silver y Gold, NULL si llegó fuera de escala |  |
| `sla_breached` | boolean | El ticket incumplió el SLA |  |
| `source_file` | string | Archivo de Landing del que vino la fila (linaje hasta el origen) | linaje |
| `arrival_ts` | timestamp | Fecha de modificación del archivo en Landing: cuándo llegó el dato | linaje |
| `ingest_ts` | timestamp | Momento en que la fila se escribió en Bronze | linaje |
| `run_id` | string | Ejecución que escribió la fila; su registro está en datalake/_runs/<proceso>/<run_id>.json | linaje |
| `ingest_date` | date | Día de carga en Bronze (partición): una foto por día de carga | linaje |

## bronze/marketing_touches

Contactos de marketing por campaña y canal; tipada, una foto por carga.

- **Grano:** Contacto · **Clave:** `touch_id` · **Decisión:** D-11
- **Proceso:** B1 · run_bronze_batch.py · **Origen:** `landing/marketing_touches.csv`
- **Clasificación:** interna · **Responsable:** Batch y calidad (Stephanie Amairany Castillo Avendaño)
- **Física:** 1.500 filas · 1 archivo · 23 KB · partición: ingest_date

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `touch_id` | string | Identificador del contacto de marketing |  |
| `org_id` | string | Identificador de la organización cliente |  |
| `campaign` | string | Campaña de marketing |  |
| `channel` | string | Canal del contacto |  |
| `timestamp` | date | Fecha del contacto de marketing |  |
| `clicked` | boolean | El contacto hizo clic |  |
| `converted` | boolean | El contacto convirtió |  |
| `source_file` | string | Archivo de Landing del que vino la fila (linaje hasta el origen) | linaje |
| `arrival_ts` | timestamp | Fecha de modificación del archivo en Landing: cuándo llegó el dato | linaje |
| `ingest_ts` | timestamp | Momento en que la fila se escribió en Bronze | linaje |
| `run_id` | string | Ejecución que escribió la fila; su registro está en datalake/_runs/<proceso>/<run_id>.json | linaje |
| `ingest_date` | date | Día de carga en Bronze (partición): una foto por día de carga | linaje |

## bronze/nps_surveys

Encuestas NPS con comentario libre; tipada, una foto por carga.

- **Grano:** Encuesta · **Clave:** `org_id, survey_date` · **Decisión:** D-11
- **Proceso:** B1 · run_bronze_batch.py · **Origen:** `landing/nps_surveys.csv`
- **Clasificación:** confidencial · **Responsable:** Batch y calidad (Stephanie Amairany Castillo Avendaño)
- **Física:** 92 filas · 1 archivo · 4 KB · partición: ingest_date

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `org_id` | string | Identificador de la organización cliente |  |
| `survey_date` | date | Fecha de la encuesta NPS |  |
| `nps_score` | double | Puntaje NPS (0 a 10) |  |
| `comment` | string | Comentario libre de la encuesta (texto libre: revisar antes de publicar) | texto libre |
| `source_file` | string | Archivo de Landing del que vino la fila (linaje hasta el origen) | linaje |
| `arrival_ts` | timestamp | Fecha de modificación del archivo en Landing: cuándo llegó el dato | linaje |
| `ingest_ts` | timestamp | Momento en que la fila se escribió en Bronze | linaje |
| `run_id` | string | Ejecución que escribió la fila; su registro está en datalake/_runs/<proceso>/<run_id>.json | linaje |
| `ingest_date` | date | Día de carga en Bronze (partición): una foto por día de carga | linaje |

## bronze/billing_monthly

Facturación mensual en moneda original; tipada, una foto por carga.

- **Grano:** Factura · **Clave:** `invoice_id` · **Decisión:** D-11
- **Proceso:** B1 · run_bronze_batch.py · **Origen:** `landing/billing_monthly.csv`
- **Clasificación:** confidencial · **Responsable:** Batch y calidad (Stephanie Amairany Castillo Avendaño)
- **Física:** 240 filas · 1 archivo · 11 KB · partición: ingest_date

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `invoice_id` | string | Identificador de la factura |  |
| `org_id` | string | Identificador de la organización cliente |  |
| `month` | date | Mes facturado (primer día del mes) |  |
| `subtotal` | decimal(12,2) | Subtotal facturado, en la moneda de la factura |  |
| `credits` | decimal(12,2) | Créditos aplicados, en la moneda de la factura |  |
| `taxes` | decimal(12,2) | Impuestos, en la moneda de la factura |  |
| `currency` | string | Moneda de la factura (USD, ARS, EUR) |  |
| `exchange_rate_to_usd` | decimal(12,6) | Tasa de cambio a USD informada (inconsistente: ver D-08) |  |
| `source_file` | string | Archivo de Landing del que vino la fila (linaje hasta el origen) | linaje |
| `arrival_ts` | timestamp | Fecha de modificación del archivo en Landing: cuándo llegó el dato | linaje |
| `ingest_ts` | timestamp | Momento en que la fila se escribió en Bronze | linaje |
| `run_id` | string | Ejecución que escribió la fila; su registro está en datalake/_runs/<proceso>/<run_id>.json | linaje |
| `ingest_date` | date | Día de carga en Bronze (partición): una foto por día de carga | linaje |

## bronze/usage_events

Eventos de uso tipados, sin filtro temporal; un micro-lote por carpeta, con manifiesto.

- **Grano:** Evento (tal como llegó) · **Clave:** `event_id` · **Decisión:** D-12
- **Proceso:** S1 · run_bronze_streaming.py · **Origen:** `landing/usage_events_stream/*.jsonl`
- **Clasificación:** confidencial · **Responsable:** Streaming (Agustín Ezequiel Pagani)
- **Física:** 43.200 filas · 120 archivos · 2.9 MB · partición: ingest_date / batch_id

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `event_id` | string | Identificador único del evento de uso (clave de deduplicación, D-06) |  |
| `event_ts` | timestamp | Momento del evento, en UTC |  |
| `event_date` | date | Día UTC del evento (partición en Silver) |  |
| `org_id` | string | Identificador de la organización cliente |  |
| `resource_id` | string | Identificador del recurso de nube |  |
| `service` | string | Servicio de nube (compute, storage, database, networking, analytics, genai) |  |
| `region` | string | Región de nube del recurso o del evento |  |
| `metric` | string | Métrica medida: requests, cpu_hours o storage_gb_hours |  |
| `value` | double | Valor medido, en la unidad de la métrica (NULL si no se informó) |  |
| `unit` | string | Unidad del valor; en Silver, completada desde la métrica si faltaba (D-15) |  |
| `cost_usd_increment` | double | Costo del evento en USD (puede ser negativo: ajustes y créditos) |  |
| `schema_version` | int | Versión del esquema del evento (1 o 2; v2 agrega carbono y tokens) |  |
| `carbon_kg` | double | Emisiones estimadas en kg de CO2 (solo eventos v2) |  |
| `genai_tokens` | bigint | Tokens de IA generativa consumidos (solo eventos v2; NULL = no medido, no cero) |  |
| `source_file` | string | Archivo de Landing del que vino la fila (linaje hasta el origen) | linaje |
| `arrival_ts` | timestamp | Fecha de modificación del archivo en Landing: cuándo llegó el dato | linaje |
| `ingest_ts` | timestamp | Momento en que la fila se escribió en Bronze | linaje |
| `run_id` | string | Ejecución que escribió la fila; su registro está en datalake/_runs/<proceso>/<run_id>.json | linaje |
| `ingest_date` | date | Día de carga en Bronze (partición): una foto por día de carga | linaje |
| `batch_id` | int | Micro-lote de streaming que trajo el evento (partición de Bronze de eventos) | linaje |

## silver/usage_events_live

Vista reciente: eventos que llegaron dentro del watermark de 24 h, sin duplicados.

- **Grano:** Evento a tiempo · **Clave:** `event_id` · **Decisión:** D-13
- **Proceso:** S2 · run_silver_events.py · **Origen:** `bronze/usage_events`
- **Clasificación:** confidencial · **Responsable:** Streaming (Agustín Ezequiel Pagani)
- **Física:** 1.428 filas · 120 archivos · 726 KB · partición: —

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `event_id` | string | Identificador único del evento de uso (clave de deduplicación, D-06) |  |
| `event_ts` | timestamp | Momento del evento, en UTC |  |
| `event_date` | date | Día UTC del evento (partición en Silver) |  |
| `org_id` | string | Identificador de la organización cliente |  |
| `resource_id` | string | Identificador del recurso de nube |  |
| `service` | string | Servicio de nube (compute, storage, database, networking, analytics, genai) |  |
| `region` | string | Región de nube del recurso o del evento |  |
| `metric` | string | Métrica medida: requests, cpu_hours o storage_gb_hours |  |
| `value` | double | Valor medido, en la unidad de la métrica (NULL si no se informó) |  |
| `unit` | string | Unidad del valor; en Silver, completada desde la métrica si faltaba (D-15) |  |
| `cost_usd_increment` | double | Costo del evento en USD (puede ser negativo: ajustes y créditos) |  |
| `schema_version` | int | Versión del esquema del evento (1 o 2; v2 agrega carbono y tokens) |  |
| `carbon_kg` | double | Emisiones estimadas en kg de CO2 (solo eventos v2) |  |
| `genai_tokens` | bigint | Tokens de IA generativa consumidos (solo eventos v2; NULL = no medido, no cero) |  |
| `source_file` | string | Archivo de Landing del que vino la fila (linaje hasta el origen) | linaje |
| `arrival_ts` | timestamp | Fecha de modificación del archivo en Landing: cuándo llegó el dato | linaje |
| `bronze_batch_id` | int | Micro-lote de Bronze del que salió la fila | linaje |
| `silver_processed_ts` | timestamp | Momento en que la fila se escribió en Silver | linaje |

## silver/usage_events

Histórico canónico de eventos: deduplicado, con reglas de calidad y tardíos recuperados.

- **Grano:** Evento único · **Clave:** `event_id` · **Decisión:** D-13, D-15
- **Proceso:** B2 · run_silver_events.py · **Origen:** `bronze/usage_events`, `silver/usage_events_live`
- **Clasificación:** confidencial · **Responsable:** Streaming (Agustín Ezequiel Pagani)
- **Física:** 43.200 filas · 60 archivos · 2.5 MB · partición: event_date

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `event_id` | string | Identificador único del evento de uso (clave de deduplicación, D-06) |  |
| `event_ts` | timestamp | Momento del evento, en UTC |  |
| `org_id` | string | Identificador de la organización cliente |  |
| `resource_id` | string | Identificador del recurso de nube |  |
| `service` | string | Servicio de nube (compute, storage, database, networking, analytics, genai) |  |
| `region` | string | Región de nube del recurso o del evento |  |
| `metric` | string | Métrica medida: requests, cpu_hours o storage_gb_hours |  |
| `value` | double | Valor medido, en la unidad de la métrica (NULL si no se informó) |  |
| `unit` | string | Unidad del valor; en Silver, completada desde la métrica si faltaba (D-15) |  |
| `cost_usd_increment` | double | Costo del evento en USD (puede ser negativo: ajustes y créditos) |  |
| `schema_version` | int | Versión del esquema del evento (1 o 2; v2 agrega carbono y tokens) |  |
| `carbon_kg` | double | Emisiones estimadas en kg de CO2 (solo eventos v2) |  |
| `genai_tokens` | bigint | Tokens de IA generativa consumidos (solo eventos v2; NULL = no medido, no cero) |  |
| `unit_inferred` | boolean | La unidad se completó a partir de la métrica (regla unit_missing, D-15) |  |
| `cost_negative` | boolean | Costo menor a −0,01 USD, marcado para revisión (regla cost_below_tolerance, D-15) |  |
| `arrival_path` | string | Camino por el que entró a Silver: a_tiempo (stream S2) o tardio (reconciliación B2) |  |
| `copies_in_bronze` | bigint | Cuántas veces llegó el mismo event_id a Bronze |  |
| `event_date` | date | Día UTC del evento (partición en Silver) |  |
| `source_file` | string | Archivo de Landing del que vino la fila (linaje hasta el origen) | linaje |
| `arrival_ts` | timestamp | Fecha de modificación del archivo en Landing: cuándo llegó el dato | linaje |
| `bronze_ingest_ts` | timestamp | Momento en que el evento se escribió en Bronze | linaje |
| `bronze_batch_id` | int | Micro-lote de Bronze del que salió la fila | linaje |
| `silver_processed_ts` | timestamp | Momento en que la fila se escribió en Silver | linaje |
| `silver_run_id` | string | Ejecución de Silver que escribió la fila | linaje |

## quarantine/source=usage_events_silver

Registro de calidad: cada regla aplicada, con acción, motivo y registro original.

- **Grano:** Evento × regla · **Clave:** `record_key, rule_id` · **Decisión:** D-15
- **Proceso:** B2 · run_silver_events.py · **Origen:** `bronze/usage_events`
- **Clasificación:** confidencial · **Responsable:** Batch y calidad (Stephanie Amairany Castillo Avendaño)
- **Física:** 2.249 filas · 1 archivo · 197 KB · partición: dt

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `source` | string | Fuente del registro |  |
| `rule_id` | string | Regla de calidad que aplicó |  |
| `action` | string | Acción de la regla: rechazado, descartado, corregido o marcado |  |
| `reason` | string | Motivo legible |  |
| `record_key` | string | Clave del registro (event_id, invoice_id o ticket_id según la fuente; ∅ si no tiene) |  |
| `raw_record` | string | Registro original, como llegó, en JSON |  |
| `dt` | date | Día de carga en Bronze del registro (partición) |  |
| `source_file` | string | Archivo de Landing del que vino la fila (linaje hasta el origen) | linaje |
| `bronze_batch_id` | int | Micro-lote de Bronze del que salió la fila | linaje |
| `silver_processed_ts` | timestamp | Momento en que la fila se escribió en Silver | linaje |
| `run_id` | string | Ejecución que escribió la fila; su registro está en datalake/_runs/<proceso>/<run_id>.json | linaje |

## silver/customers_orgs

Última foto del maestro de organizaciones.

- **Grano:** Organización · **Clave:** `org_id` · **Decisión:** D-14
- **Proceso:** B3a · run_silver_enrichment.py · **Origen:** `bronze/customers_orgs`
- **Clasificación:** confidencial · **Responsable:** Batch y calidad (Stephanie Amairany Castillo Avendaño)
- **Física:** 80 filas · 1 archivo · 7 KB · partición: —

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `org_id` | string | Identificador de la organización cliente |  |
| `org_name` | string | Nombre de la organización |  |
| `industry` | string | Industria de la organización |  |
| `hq_region` | string | Región de la casa central de la organización (por ejemplo us-east, eu-west, sa-east) |  |
| `plan_tier` | string | Plan contratado (free, standard, pro, enterprise) |  |
| `sales_rep` | string | Código del representante comercial (seudónimo, no identifica a la persona) | seudónimo |
| `lifecycle_stage` | string | Etapa del ciclo de vida del cliente (lead, prospect, active, at_risk, churned) |  |
| `marketing_source` | string | Canal por el que llegó el cliente |  |
| `is_enterprise` | boolean | La organización es cliente enterprise |  |
| `signup_date` | date | Fecha de alta de la organización |  |
| `nps_score` | double | Puntaje NPS (0 a 10) |  |
| `source_file` | string | Archivo de Landing del que vino la fila (linaje hasta el origen) | linaje |
| `bronze_ingest_date` | date | Foto de Bronze de la que salió la fila | linaje |
| `silver_processed_ts` | timestamp | Momento en que la fila se escribió en Silver | linaje |
| `silver_run_id` | string | Ejecución de Silver que escribió la fila | linaje |

## silver/resources

Última foto del maestro de recursos, con etiquetas como columnas.

- **Grano:** Recurso · **Clave:** `resource_id` · **Decisión:** D-14
- **Proceso:** B3a · run_silver_enrichment.py · **Origen:** `bronze/resources`
- **Clasificación:** interna · **Responsable:** Batch y calidad (Stephanie Amairany Castillo Avendaño)
- **Física:** 400 filas · 1 archivo · 12 KB · partición: —

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `resource_id` | string | Identificador del recurso de nube |  |
| `org_id` | string | Identificador de la organización cliente |  |
| `service` | string | Servicio de nube (compute, storage, database, networking, analytics, genai) |  |
| `region` | string | Región de nube del recurso o del evento |  |
| `created_at` | date | Fecha de creación |  |
| `state` | string | Estado del recurso (running, stopped, terminated) |  |
| `tags` | array<string> | Etiquetas del recurso como lista (por ejemplo env:prod, pii:true) |  |
| `env` | string | Entorno del recurso, de la etiqueta env: |  |
| `team` | string | Equipo dueño del recurso, de la etiqueta team: |  |
| `costcenter` | string | Centro de costo, de la etiqueta costcenter: |  |
| `has_pii` | boolean | El recurso está etiquetado pii:true (procesa datos personales) | indicador de PII |
| `source_file` | string | Archivo de Landing del que vino la fila (linaje hasta el origen) | linaje |
| `bronze_ingest_date` | date | Foto de Bronze de la que salió la fila | linaje |
| `silver_processed_ts` | timestamp | Momento en que la fila se escribió en Silver | linaje |
| `silver_run_id` | string | Ejecución de Silver que escribió la fila | linaje |

## silver/usage_events_enriched

Eventos con atributos de la organización y del recurso, y una columna por medida.

- **Grano:** Evento único · **Clave:** `event_id` · **Decisión:** D-14
- **Proceso:** B3b · run_silver_enrichment.py · **Origen:** `silver/usage_events`, `silver/customers_orgs`, `silver/resources`
- **Clasificación:** confidencial · **Responsable:** Batch y calidad (Stephanie Amairany Castillo Avendaño)
- **Física:** 43.200 filas · 60 archivos · 2.8 MB · partición: event_date

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `event_id` | string | Identificador único del evento de uso (clave de deduplicación, D-06) |  |
| `event_ts` | timestamp | Momento del evento, en UTC |  |
| `org_id` | string | Identificador de la organización cliente |  |
| `resource_id` | string | Identificador del recurso de nube |  |
| `service` | string | Servicio de nube (compute, storage, database, networking, analytics, genai) |  |
| `region` | string | Región de nube del recurso o del evento |  |
| `metric` | string | Métrica medida: requests, cpu_hours o storage_gb_hours |  |
| `value` | double | Valor medido, en la unidad de la métrica (NULL si no se informó) |  |
| `unit` | string | Unidad del valor; en Silver, completada desde la métrica si faltaba (D-15) |  |
| `unit_inferred` | boolean | La unidad se completó a partir de la métrica (regla unit_missing, D-15) |  |
| `cost_negative` | boolean | Costo menor a −0,01 USD, marcado para revisión (regla cost_below_tolerance, D-15) |  |
| `schema_version` | int | Versión del esquema del evento (1 o 2; v2 agrega carbono y tokens) |  |
| `cost_usd` | decimal(18,6) | Costo en USD, decimal exacto |  |
| `requests` | double | Requests (solo de eventos con métrica requests) |  |
| `cpu_hours` | double | Horas de CPU (solo de eventos con métrica cpu_hours) |  |
| `storage_gb_hours` | double | GB-hora de almacenamiento (solo de eventos con métrica storage_gb_hours) |  |
| `genai_tokens` | bigint | Tokens de IA generativa consumidos (solo eventos v2; NULL = no medido, no cero) |  |
| `carbon_kg` | double | Emisiones estimadas en kg de CO2 (solo eventos v2) |  |
| `org_name` | string | Nombre de la organización |  |
| `industry` | string | Industria de la organización |  |
| `plan_tier` | string | Plan contratado (free, standard, pro, enterprise) |  |
| `is_enterprise` | boolean | La organización es cliente enterprise |  |
| `hq_region` | string | Región de la casa central de la organización (por ejemplo us-east, eu-west, sa-east) |  |
| `lifecycle_stage` | string | Etapa del ciclo de vida del cliente (lead, prospect, active, at_risk, churned) |  |
| `resource_state` | string | Estado del recurso del evento |  |
| `resource_env` | string | Entorno del recurso del evento |  |
| `resource_team` | string | Equipo dueño del recurso del evento |  |
| `resource_costcenter` | string | Centro de costo del recurso del evento |  |
| `resource_has_pii` | boolean | El recurso del evento procesa datos personales | indicador de PII |
| `org_found` | boolean | La organización del evento existe en el maestro |  |
| `resource_found` | boolean | El recurso del evento existe en el maestro |  |
| `arrival_path` | string | Camino por el que entró a Silver: a_tiempo (stream S2) o tardio (reconciliación B2) |  |
| `event_date` | date | Día UTC del evento (partición en Silver) |  |
| `source_file` | string | Archivo de Landing del que vino la fila (linaje hasta el origen) | linaje |

## silver/org_daily_features

Features diarias: costo, requests, CPU, almacenamiento, tokens y carbono.

- **Grano:** Organización × día · **Clave:** `org_id, event_date` · **Decisión:** D-14
- **Proceso:** B3b · run_silver_enrichment.py · **Origen:** `silver/usage_events_enriched`
- **Clasificación:** confidencial · **Responsable:** Batch y calidad (Stephanie Amairany Castillo Avendaño)
- **Física:** 4.580 filas · 1 archivo · 137 KB · partición: —

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `org_id` | string | Identificador de la organización cliente |  |
| `event_date` | date | Día UTC del evento (partición en Silver) |  |
| `daily_cost_usd` | decimal(28,6) | Costo del día en USD, decimal exacto |  |
| `requests` | double | Requests (solo de eventos con métrica requests) |  |
| `cpu_hours` | double | Horas de CPU (solo de eventos con métrica cpu_hours) |  |
| `storage_gb_hours` | double | GB-hora de almacenamiento (solo de eventos con métrica storage_gb_hours) |  |
| `requests_events` | bigint | Eventos de requests con valor informado ese día |  |
| `genai_tokens` | bigint | Tokens de IA generativa consumidos (solo eventos v2; NULL = no medido, no cero) |  |
| `carbon_kg` | double | Emisiones estimadas en kg de CO2 (solo eventos v2) |  |
| `carbon_coverage` | double | Fracción de eventos del día con carbon_kg medido |  |
| `events` | bigint | Cantidad de eventos |  |
| `negative_cost_events` | bigint | Eventos con costo negativo marcado |  |
| `org_name` | string | Nombre de la organización |  |
| `plan_tier` | string | Plan contratado (free, standard, pro, enterprise) |  |
| `industry` | string | Industria de la organización |  |
| `silver_processed_ts` | timestamp | Momento en que la fila se escribió en Silver | linaje |

## gold/org_daily_usage_by_service

Mart FinOps: uso, requests, costo diario e indicadores de calidad.

- **Grano:** Organización × día × servicio · **Clave:** `org_id, usage_date, service` · **Decisión:** D-16
- **Proceso:** G1 · run_gold_finops.py · **Origen:** `silver/usage_events_enriched`
- **Clasificación:** confidencial · **Responsable:** Gold y serving (Tomas Lautaro Reymundo)
- **Física:** 11.050 filas · 60 archivos · 809 KB · partición: usage_date

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `org_id` | string | Identificador de la organización cliente |  |
| `service` | string | Servicio de nube (compute, storage, database, networking, analytics, genai) |  |
| `org_name` | string | Nombre de la organización |  |
| `plan_tier` | string | Plan contratado (free, standard, pro, enterprise) |  |
| `industry` | string | Industria de la organización |  |
| `daily_cost_usd` | decimal(18,6) | Costo del día en USD, decimal exacto |  |
| `requests` | double | Requests (solo de eventos con métrica requests) |  |
| `cpu_hours` | double | Horas de CPU (solo de eventos con métrica cpu_hours) |  |
| `storage_gb_hours` | double | GB-hora de almacenamiento (solo de eventos con métrica storage_gb_hours) |  |
| `genai_tokens` | bigint | Tokens de IA generativa consumidos (solo eventos v2; NULL = no medido, no cero) |  |
| `carbon_kg` | double | Emisiones estimadas en kg de CO2 (solo eventos v2) |  |
| `events` | bigint | Cantidad de eventos |  |
| `resources_active` | bigint | Recursos distintos con uso ese día |  |
| `negative_cost_events` | bigint | Eventos con costo negativo marcado |  |
| `negative_cost_usd` | decimal(18,6) | Suma de los costos negativos marcados |  |
| `unit_inferred_events` | bigint | Eventos con unidad inferida |  |
| `late_events` | bigint | Eventos recuperados por la reconciliación (llegaron fuera del watermark) |  |
| `carbon_coverage` | double | Fracción de eventos del día con carbon_kg medido |  |
| `usage_date` | date | Día UTC de uso (partición) |  |
| `gold_processed_ts` | timestamp | Momento en que la fila se escribió en Gold | linaje |
| `gold_run_id` | string | Ejecución de Gold que escribió la fila | linaje |

## gold/top_services_by_org_14d

Ranking de servicios por costo en ventanas móviles de 14 días.

- **Grano:** Organización × fin de ventana × posición · **Clave:** `org_id, window_end_date, cost_rank` · **Decisión:** D-17
- **Proceso:** G2 · run_gold_finops.py · **Origen:** `gold/org_daily_usage_by_service`
- **Clasificación:** confidencial · **Responsable:** Gold y serving (Tomas Lautaro Reymundo)
- **Física:** 15.599 filas · 1 archivo · 140 KB · partición: —

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `org_id` | string | Identificador de la organización cliente |  |
| `window_end_date` | date | Último día de la ventana de 14 días |  |
| `service` | string | Servicio de nube (compute, storage, database, networking, analytics, genai) |  |
| `cost_usd` | decimal(18,6) | Costo en USD, decimal exacto |  |
| `requests` | double | Requests (solo de eventos con métrica requests) |  |
| `days_with_usage` | bigint | Días de la ventana con uso del servicio |  |
| `cost_rank` | int | Posición del servicio por costo en la ventana (1 = mayor costo) |  |
| `window_days` | int | Largo de la ventana en días |  |
| `window_complete` | boolean | La ventana tiene sus 14 días dentro del período con datos |  |
| `gold_processed_ts` | timestamp | Momento en que la fila se escribió en Gold | linaje |
| `gold_run_id` | string | Ejecución de Gold que escribió la fila | linaje |

## silver/billing_monthly

Facturas con montos originales, tasa aplicada (política B de D-08), montos y revenue en USD, y banderas.

- **Grano:** Factura · **Clave:** `invoice_id` · **Decisión:** D-08, D-09, D-22
- **Proceso:** B4 · run_revenue.py · **Origen:** `bronze/billing_monthly`
- **Clasificación:** confidencial · **Responsable:** Batch y calidad (Stephanie Amairany Castillo Avendaño)
- **Física:** 240 filas · 1 archivo · 25 KB · partición: —

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `invoice_id` | string | Identificador de la factura |  |
| `org_id` | string | Identificador de la organización cliente |  |
| `month` | date | Mes facturado (primer día del mes) |  |
| `currency` | string | Moneda de la factura (USD, ARS, EUR) |  |
| `subtotal_original` | decimal(12,2) | Subtotal en la moneda de la factura, tal como llegó |  |
| `credits_original` | decimal(12,2) | Créditos en la moneda de la factura, tal como llegaron (NULL si no se informaron) |  |
| `taxes_original` | decimal(12,2) | Impuestos en la moneda de la factura, tal como llegaron |  |
| `revenue_original` | decimal(14,2) | Subtotal − créditos + impuestos, en la moneda de la factura |  |
| `fx_reported` | decimal(12,6) | Tasa a USD informada en la factura |  |
| `fx_applied` | decimal(12,6) | Tasa a USD aplicada (política B de D-08: 1 para USD, la informada para ARS y EUR) |  |
| `subtotal_usd` | decimal(18,6) | Subtotal convertido a USD con la tasa aplicada |  |
| `credits_usd` | decimal(18,6) | Créditos convertidos a USD (0 si no se informaron) |  |
| `taxes_usd` | decimal(18,6) | Impuestos convertidos a USD |  |
| `revenue_usd` | decimal(18,6) | Revenue en USD: (subtotal − créditos + impuestos) × tasa aplicada |  |
| `revenue_usd_fx_reported` | decimal(18,6) | Revenue con la tasa informada tal cual (política A de D-08), solo para comparar |  |
| `revenue_usd_no_fx` | decimal(18,6) | Revenue sin conversión (política C de D-08), solo para comparar |  |
| `credits_imputed` | boolean | Los créditos no venían informados y se tomaron como 0 |  |
| `fx_usd_rate_forced` | boolean | Factura en USD con tasa informada distinta de 1: se aplicó 1 |  |
| `subtotal_negative` | boolean | Subtotal negativo (posible nota de crédito), conservado |  |
| `tax_sign_inconsistent` | boolean | El impuesto tiene signo distinto del subtotal, conservado |  |
| `org_currency_changes` | boolean | La organización factura en más de una moneda en el período |  |
| `source_file` | string | Archivo de Landing del que vino la fila (linaje hasta el origen) | linaje |
| `bronze_ingest_date` | date | Foto de Bronze de la que salió la fila | linaje |
| `silver_processed_ts` | timestamp | Momento en que la fila se escribió en Silver | linaje |
| `silver_run_id` | string | Ejecución de Silver que escribió la fila | linaje |

## quarantine/source=billing_monthly_silver

Registro de calidad de facturación: reglas aplicadas, acción, motivo y factura original.

- **Grano:** Factura × regla · **Clave:** `record_key, rule_id` · **Decisión:** D-22
- **Proceso:** B4 · run_revenue.py · **Origen:** `bronze/billing_monthly`
- **Clasificación:** confidencial · **Responsable:** Batch y calidad (Stephanie Amairany Castillo Avendaño)
- **Física:** 473 filas · 1 archivo · 19 KB · partición: dt

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `source` | string | Fuente del registro |  |
| `rule_id` | string | Regla de calidad que aplicó |  |
| `action` | string | Acción de la regla: rechazado, descartado, corregido o marcado |  |
| `reason` | string | Motivo legible |  |
| `record_key` | string | Clave del registro (event_id, invoice_id o ticket_id según la fuente; ∅ si no tiene) |  |
| `raw_record` | string | Registro original, como llegó, en JSON |  |
| `dt` | date | Día de carga en Bronze del registro (partición) |  |
| `source_file` | string | Archivo de Landing del que vino la fila (linaje hasta el origen) | linaje |
| `silver_processed_ts` | timestamp | Momento en que la fila se escribió en Silver | linaje |
| `run_id` | string | Ejecución que escribió la fila; su registro está en datalake/_runs/<proceso>/<run_id>.json | linaje |

## gold/revenue_by_org_month

Mart FinOps de revenue mensual en USD, con créditos, impuestos, FX aplicado y banderas.

- **Grano:** Organización × mes · **Clave:** `org_id, month` · **Decisión:** D-22
- **Proceso:** G4 · run_revenue.py · **Origen:** `silver/billing_monthly`, `silver/customers_orgs`
- **Clasificación:** confidencial · **Responsable:** Gold y serving (Tomas Lautaro Reymundo)
- **Física:** 240 filas · 1 archivo · 17 KB · partición: —

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `org_id` | string | Identificador de la organización cliente |  |
| `month` | date | Mes facturado (primer día del mes) |  |
| `invoices` | bigint | Cantidad de facturas |  |
| `currency` | string | Moneda de la factura (USD, ARS, EUR) |  |
| `fx_reported` | decimal(12,6) | Tasa a USD informada en la factura |  |
| `fx_applied` | decimal(12,6) | Tasa a USD aplicada (política B de D-08: 1 para USD, la informada para ARS y EUR) |  |
| `subtotal_usd` | decimal(18,6) | Subtotal convertido a USD con la tasa aplicada |  |
| `credits_usd` | decimal(18,6) | Créditos convertidos a USD (0 si no se informaron) |  |
| `taxes_usd` | decimal(18,6) | Impuestos convertidos a USD |  |
| `revenue_usd` | decimal(18,6) | Revenue en USD: (subtotal − créditos + impuestos) × tasa aplicada |  |
| `revenue_usd_no_fx` | decimal(18,6) | Revenue sin conversión (política C de D-08), solo para comparar |  |
| `credits_imputed` | boolean | Los créditos no venían informados y se tomaron como 0 |  |
| `fx_usd_rate_forced` | boolean | Factura en USD con tasa informada distinta de 1: se aplicó 1 |  |
| `subtotal_negative` | boolean | Subtotal negativo (posible nota de crédito), conservado |  |
| `tax_sign_inconsistent` | boolean | El impuesto tiene signo distinto del subtotal, conservado |  |
| `org_currency_changes` | boolean | La organización factura en más de una moneda en el período |  |
| `org_name` | string | Nombre de la organización |  |
| `plan_tier` | string | Plan contratado (free, standard, pro, enterprise) |  |
| `industry` | string | Industria de la organización |  |
| `gold_processed_ts` | timestamp | Momento en que la fila se escribió en Gold | linaje |
| `gold_run_id` | string | Ejecución de Gold que escribió la fila | linaje |

## silver/support_tickets

Tickets con estado, días de resolución, SLA, CSAT apto para promediar y banderas de calidad.

- **Grano:** Ticket · **Clave:** `ticket_id` · **Decisión:** D-23
- **Proceso:** B5 · run_support.py · **Origen:** `bronze/support_tickets`
- **Clasificación:** confidencial · **Responsable:** Batch y calidad (Stephanie Amairany Castillo Avendaño)
- **Física:** 1.000 filas · 1 archivo · 22 KB · partición: —

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `ticket_id` | string | Identificador del ticket de soporte |  |
| `org_id` | string | Identificador de la organización cliente |  |
| `category` | string | Categoría del ticket |  |
| `severity` | string | alta, media o revisar (en anomalías); severidad del ticket (en soporte) |  |
| `created_at` | date | Fecha de creación |  |
| `resolved_at` | date | Fecha de resolución del ticket |  |
| `is_resolved` | boolean | El ticket tiene fecha de resolución |  |
| `resolution_days` | int | Días entre creación y resolución (NULL si sigue abierto) |  |
| `sla_breached` | boolean | El ticket incumplió el SLA |  |
| `csat_original` | double | CSAT tal como llegó, aunque esté fuera de la escala 1 a 5 |  |
| `csat` | double | Satisfacción del cliente (1 a 5); en Silver y Gold, NULL si llegó fuera de escala |  |
| `csat_out_of_range` | boolean | El CSAT original estaba fuera de 1 a 5 y se excluyó del promedio |  |
| `csat_without_resolution` | boolean | Hay CSAT en un ticket sin resolver (se conserva en el promedio) |  |
| `source_file` | string | Archivo de Landing del que vino la fila (linaje hasta el origen) | linaje |
| `bronze_ingest_date` | date | Foto de Bronze de la que salió la fila | linaje |
| `silver_processed_ts` | timestamp | Momento en que la fila se escribió en Silver | linaje |
| `silver_run_id` | string | Ejecución de Silver que escribió la fila | linaje |

## quarantine/source=support_tickets_silver

Registro de calidad de soporte: reglas aplicadas, acción, motivo y ticket original.

- **Grano:** Ticket × regla · **Clave:** `record_key, rule_id` · **Decisión:** D-23
- **Proceso:** B5 · run_support.py · **Origen:** `bronze/support_tickets`
- **Clasificación:** confidencial · **Responsable:** Batch y calidad (Stephanie Amairany Castillo Avendaño)
- **Física:** 212 filas · 1 archivo · 13 KB · partición: dt

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `source` | string | Fuente del registro |  |
| `rule_id` | string | Regla de calidad que aplicó |  |
| `action` | string | Acción de la regla: rechazado, descartado, corregido o marcado |  |
| `reason` | string | Motivo legible |  |
| `record_key` | string | Clave del registro (event_id, invoice_id o ticket_id según la fuente; ∅ si no tiene) |  |
| `raw_record` | string | Registro original, como llegó, en JSON |  |
| `dt` | date | Día de carga en Bronze del registro (partición) |  |
| `source_file` | string | Archivo de Landing del que vino la fila (linaje hasta el origen) | linaje |
| `silver_processed_ts` | timestamp | Momento en que la fila se escribió en Silver | linaje |
| `run_id` | string | Ejecución que escribió la fila; su registro está en datalake/_runs/<proceso>/<run_id>.json | linaje |

## gold/tickets_by_org_date

Mart de Soporte: conteos, tasa de SLA incumplido, CSAT promedio y días de resolución.

- **Grano:** Organización × día × severidad · **Clave:** `org_id, ticket_date, severity` · **Decisión:** D-23
- **Proceso:** G5 · run_support.py · **Origen:** `silver/support_tickets`, `silver/customers_orgs`
- **Clasificación:** confidencial · **Responsable:** Gold y serving (Tomas Lautaro Reymundo)
- **Física:** 984 filas · 1 archivo · 13 KB · partición: —

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `org_id` | string | Identificador de la organización cliente |  |
| `ticket_date` | date | Día de creación de los tickets (columna date del diseño de la consigna) |  |
| `severity` | string | alta, media o revisar (en anomalías); severidad del ticket (en soporte) |  |
| `tickets` | bigint | Cantidad de tickets |  |
| `tickets_resolved` | bigint | Tickets con fecha de resolución |  |
| `tickets_open` | bigint | Tickets sin resolver |  |
| `tickets_sla_breached` | bigint | Tickets que incumplieron el SLA |  |
| `sla_breach_rate` | double | Tickets que incumplieron el SLA / tickets |  |
| `csat_avg` | double | Promedio de CSAT válido (1 a 5) |  |
| `csat_responses` | bigint | CSAT válidos que entran en el promedio |  |
| `avg_resolution_days` | double | Promedio de días de resolución de los tickets resueltos |  |
| `csat_excluded` | bigint | CSAT fuera de escala, excluidos del promedio |  |
| `csat_open_responses` | bigint | CSAT de tickets sin resolver, incluidos en el promedio |  |
| `org_name` | string | Nombre de la organización |  |
| `plan_tier` | string | Plan contratado (free, standard, pro, enterprise) |  |
| `gold_processed_ts` | timestamp | Momento en que la fila se escribió en Gold | linaje |
| `gold_run_id` | string | Ejecución de Gold que escribió la fila | linaje |

## gold/genai_tokens_by_org_date

Mart de Producto: tokens y costo estimado del servicio genai por día, con cobertura de la medición.

- **Grano:** Organización × día · **Clave:** `org_id, usage_date` · **Decisión:** D-24
- **Proceso:** G6 · run_genai.py · **Origen:** `silver/usage_events_enriched`
- **Clasificación:** confidencial · **Responsable:** Gold y serving (Tomas Lautaro Reymundo)
- **Física:** 1.131 filas · 1 archivo · 17 KB · partición: —

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `org_id` | string | Identificador de la organización cliente |  |
| `usage_date` | date | Día UTC de uso (partición) |  |
| `org_name` | string | Nombre de la organización |  |
| `plan_tier` | string | Plan contratado (free, standard, pro, enterprise) |  |
| `industry` | string | Industria de la organización |  |
| `genai_tokens` | bigint | Tokens de IA generativa consumidos (solo eventos v2; NULL = no medido, no cero) |  |
| `genai_cost_usd` | decimal(18,6) | Costo estimado del servicio genai en el día (suma del costo de sus eventos de uso), decimal exacto |  |
| `events` | bigint | Cantidad de eventos |  |
| `token_events` | bigint | Eventos con tokens medidos (los v1 no traen el campo) |  |
| `tokens_coverage` | double | Eventos con tokens medidos / eventos del día |  |
| `negative_cost_events` | bigint | Eventos con costo negativo marcado |  |
| `negative_cost_usd` | decimal(18,6) | Suma de los costos negativos marcados |  |
| `gold_processed_ts` | timestamp | Momento en que la fila se escribió en Gold | linaje |
| `gold_run_id` | string | Ejecución de Gold que escribió la fila | linaje |

## gold/support_daily_by_scope

Consulta 3: tickets críticos y tasa de SLA incumplido por día, total y por organización.

- **Grano:** Alcance × día · **Clave:** `scope, ticket_date` · **Decisión:** D-25
- **Proceso:** G7 · run_serving_views.py · **Origen:** `gold/tickets_by_org_date`
- **Clasificación:** confidencial · **Responsable:** Gold y serving (Tomas Lautaro Reymundo)
- **Física:** 1.059 filas · 1 archivo · 8 KB · partición: —

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `scope` | string | Alcance de la fila: 'all' (todas las organizaciones) o un org_id |  |
| `ticket_date` | date | Día de creación de los tickets (columna date del diseño de la consigna) |  |
| `scope_name` | string | Qué representa la fila: 'Todas las organizaciones' o el nombre de la organización |  |
| `tickets` | bigint | Cantidad de tickets |  |
| `critical_tickets` | bigint | Tickets de severidad critical |  |
| `tickets_sla_breached` | bigint | Tickets que incumplieron el SLA |  |
| `critical_sla_breached` | bigint | Tickets critical que incumplieron el SLA |  |
| `sla_breach_rate` | double | Tickets que incumplieron el SLA / tickets |  |
| `critical_sla_breach_rate` | double | Tickets critical con SLA incumplido / tickets critical (NULL si no hubo críticos) |  |
| `gold_processed_ts` | timestamp | Momento en que la fila se escribió en Gold | linaje |
| `gold_run_id` | string | Ejecución de Gold que escribió la fila | linaje |

## gold/revenue_by_scope_month

Consulta 4: revenue mensual en USD con créditos e impuestos, total y por organización.

- **Grano:** Alcance × mes · **Clave:** `scope, month` · **Decisión:** D-25
- **Proceso:** G7 · run_serving_views.py · **Origen:** `gold/revenue_by_org_month`
- **Clasificación:** confidencial · **Responsable:** Gold y serving (Tomas Lautaro Reymundo)
- **Física:** 243 filas · 1 archivo · 11 KB · partición: —

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `scope` | string | Alcance de la fila: 'all' (todas las organizaciones) o un org_id |  |
| `month` | date | Mes facturado (primer día del mes) |  |
| `scope_name` | string | Qué representa la fila: 'Todas las organizaciones' o el nombre de la organización |  |
| `invoices` | bigint | Cantidad de facturas |  |
| `organizations` | bigint | Organizaciones distintas que aportan a la fila |  |
| `subtotal_usd` | decimal(18,6) | Subtotal convertido a USD con la tasa aplicada |  |
| `credits_usd` | decimal(18,6) | Créditos convertidos a USD (0 si no se informaron) |  |
| `taxes_usd` | decimal(18,6) | Impuestos convertidos a USD |  |
| `revenue_usd` | decimal(18,6) | Revenue en USD: (subtotal − créditos + impuestos) × tasa aplicada |  |
| `gold_processed_ts` | timestamp | Momento en que la fila se escribió en Gold | linaje |
| `gold_run_id` | string | Ejecución de Gold que escribió la fila | linaje |

## gold/genai_daily_by_scope

Consulta 5: tokens y costo estimado de genai por día, total y por organización.

- **Grano:** Alcance × día · **Clave:** `scope, usage_date` · **Decisión:** D-25
- **Proceso:** G7 · run_serving_views.py · **Origen:** `gold/genai_tokens_by_org_date`
- **Clasificación:** confidencial · **Responsable:** Gold y serving (Tomas Lautaro Reymundo)
- **Física:** 1.191 filas · 1 archivo · 17 KB · partición: —

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `scope` | string | Alcance de la fila: 'all' (todas las organizaciones) o un org_id |  |
| `usage_date` | date | Día UTC de uso (partición) |  |
| `scope_name` | string | Qué representa la fila: 'Todas las organizaciones' o el nombre de la organización |  |
| `genai_tokens` | bigint | Tokens de IA generativa consumidos (solo eventos v2; NULL = no medido, no cero) |  |
| `genai_cost_usd` | decimal(18,6) | Costo estimado del servicio genai en el día (suma del costo de sus eventos de uso), decimal exacto |  |
| `organizations` | bigint | Organizaciones distintas que aportan a la fila |  |
| `events` | bigint | Cantidad de eventos |  |
| `token_events` | bigint | Eventos con tokens medidos (los v1 no traen el campo) |  |
| `tokens_coverage` | double | Eventos con tokens medidos / eventos del día |  |
| `gold_processed_ts` | timestamp | Momento en que la fila se escribió en Gold | linaje |
| `gold_run_id` | string | Ejecución de Gold que escribió la fila | linaje |

## gold/cost_anomaly_mart

Score y flags de anomalía de costo, con contexto y método.

- **Grano:** Organización × día × servicio · **Clave:** `org_id, usage_date, service` · **Decisión:** D-18
- **Proceso:** G3 · run_cost_anomalies.py · **Origen:** `gold/org_daily_usage_by_service`
- **Clasificación:** confidencial · **Responsable:** Batch y calidad (Stephanie Amairany Castillo Avendaño)
- **Física:** 11.050 filas · 60 archivos · 1.1 MB · partición: usage_date

| Columna | Tipo | Descripción | Nota |
|---|---|---|---|
| `service` | string | Servicio de nube (compute, storage, database, networking, analytics, genai) |  |
| `org_id` | string | Identificador de la organización cliente |  |
| `org_name` | string | Nombre de la organización |  |
| `plan_tier` | string | Plan contratado (free, standard, pro, enterprise) |  |
| `daily_cost_usd` | decimal(18,6) | Costo del día en USD, decimal exacto |  |
| `requests` | double | Requests (solo de eventos con métrica requests) |  |
| `events` | bigint | Cantidad de eventos |  |
| `negative_cost_events` | bigint | Eventos con costo negativo marcado |  |
| `negative_cost_usd` | decimal(18,6) | Suma de los costos negativos marcados |  |
| `baseline_median_usd` | double | Mediana del costo de la serie en los 28 días anteriores |  |
| `history_days` | bigint | Días con uso en la línea base |  |
| `excess_cost_usd` | double | Costo del día menos la mediana de la línea base |  |
| `robust_z` | double | z-score robusto: 0,6745 × exceso / MAD (D-18) |  |
| `z_classic` | double | z-score clásico (media y desvío), solo para comparar métodos |  |
| `service_p99_usd` | double | p99 del costo diario del servicio (respaldo para arranque en frío) |  |
| `score_status` | string | puntuado, o historia_insuficiente si hay menos de 7 días de historia |  |
| `detection` | string | Cómo se detectó el spike: mad o percentil_servicio |  |
| `is_spike` | boolean | El día es un spike de costo |  |
| `has_negative_cost` | boolean | El día tiene costos negativos marcados |  |
| `is_anomaly` | boolean | El día tiene algún flag (spike o costo negativo) |  |
| `anomaly_type` | string | spike, costo_negativo o spike+costo_negativo |  |
| `severity` | string | alta, media o revisar (en anomalías); severidad del ticket (en soporte) |  |
| `method` | string | Método de detección y largo de la línea base |  |
| `z_threshold` | double | Umbral de z robusto usado |  |
| `min_excess_usd` | double | Exceso mínimo en USD para marcar (materialidad) |  |
| `baseline_mad_usd` | double | MAD (desvío típico robusto) de esos 28 días |  |
| `usage_date` | date | Día UTC de uso (partición) |  |
| `gold_processed_ts` | timestamp | Momento en que la fila se escribió en Gold | linaje |
| `gold_run_id` | string | Ejecución de Gold que escribió la fila | linaje |

## cassandra/cloud_analytics.org_daily_usage_by_service

Consulta 1: costos y requests diarios por organización en un rango de fechas.

- **Grano:** Organización × día × servicio · **Clave:** `PRIMARY KEY ((org_id), usage_date, service)` · **Decisión:** D-17
- **Proceso:** V1 · run_serving_astra.py · **Origen:** `gold/org_daily_usage_by_service`
- **Clasificación:** confidencial · **Responsable:** Gold y serving (Tomas Lautaro Reymundo)
- **Columnas:** las mismas que la tabla de Gold de origen, más `loaded_at` (esquema en `cql/01_schema.cql`).

## cassandra/cloud_analytics.top_services_by_org_14d

Consulta 2: Top-N servicios por costo en los últimos 14 días.

- **Grano:** Organización × fin de ventana × posición · **Clave:** `PRIMARY KEY ((org_id), window_end_date, cost_rank)` · **Decisión:** D-17
- **Proceso:** V1 · run_serving_astra.py · **Origen:** `gold/top_services_by_org_14d`
- **Clasificación:** confidencial · **Responsable:** Gold y serving (Tomas Lautaro Reymundo)
- **Columnas:** las mismas que la tabla de Gold de origen, más `loaded_at` (esquema en `cql/01_schema.cql`).

## cassandra/cloud_analytics.support_daily_by_scope

Consulta 3: tickets críticos y tasa de SLA incumplido por día.

- **Grano:** Alcance × día · **Clave:** `PRIMARY KEY ((scope), ticket_date)` · **Decisión:** D-25
- **Proceso:** V1 · run_serving_astra.py · **Origen:** `gold/support_daily_by_scope`
- **Clasificación:** confidencial · **Responsable:** Gold y serving (Tomas Lautaro Reymundo)
- **Columnas:** las mismas que la tabla de Gold de origen, más `loaded_at` (esquema en `cql/01_schema.cql`).

## cassandra/cloud_analytics.revenue_by_scope_month

Consulta 4: revenue mensual en USD con créditos e impuestos.

- **Grano:** Alcance × mes · **Clave:** `PRIMARY KEY ((scope), month)` · **Decisión:** D-25
- **Proceso:** V1 · run_serving_astra.py · **Origen:** `gold/revenue_by_scope_month`
- **Clasificación:** confidencial · **Responsable:** Gold y serving (Tomas Lautaro Reymundo)
- **Columnas:** las mismas que la tabla de Gold de origen, más `loaded_at` (esquema en `cql/01_schema.cql`).

## cassandra/cloud_analytics.genai_daily_by_scope

Consulta 5: tokens y costo estimado de genai por día.

- **Grano:** Alcance × día · **Clave:** `PRIMARY KEY ((scope), usage_date)` · **Decisión:** D-25
- **Proceso:** V1 · run_serving_astra.py · **Origen:** `gold/genai_daily_by_scope`
- **Clasificación:** confidencial · **Responsable:** Gold y serving (Tomas Lautaro Reymundo)
- **Columnas:** las mismas que la tabla de Gold de origen, más `loaded_at` (esquema en `cql/01_schema.cql`).
