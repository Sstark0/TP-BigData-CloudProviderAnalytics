# Gobierno

**Versión:** 2.0 · **Fecha:** 07/12/2026 · **Entrega:** final · **Paquete:** F-05 · **Decisiones:** D-21 a D-28 ·
**Reemplaza a:** gobierno preliminar v1.0 de la entrega 2 ([`docs/entrega2/gobierno.md`](../entrega2/gobierno.md))

La consigna pide controles de calidad, quarantine, metadatos, linaje, responsabilidades, seguridad y observabilidad
(§7.2), y que sean verificables (§7.6). Este documento reúne lo que **está implementado** y dónde está la evidencia
de cada cosa, incluidas las tablas de la entrega final: facturación, soporte, GenAI y vistas de serving. Lo que no se
implementó está en la §7.

Las evidencias `e2_*` están en [`evidence/entrega2/`](../../evidence/entrega2/) y no cambiaron. Las `f_*` y `f0*`
son de la final y están en [`evidence/final/`](../../evidence/final/).

## 1. Controles

Cada control actúa en un punto del pipeline y evita un riesgo concreto. Si un control falla, el proceso termina
con error y no deja una salida a medias (D-19).

| Control | Dónde | Qué evita | Evidencia |
|---|---|---|---|
| Landing inmutable | Todos los procesos solo leen `landing/`; `--clean` se niega a borrarla | Perder o alterar el dato original | D-02, `tests/test_pipeline.py` |
| Integridad de Landing | SHA-256 de cada archivo de entrada en el registro de cada ejecución | Procesar un archivo modificado sin notarlo | `_runs/*/<run_id>.json` (`inputs`), `e2_11_linaje_ejemplo.json` |
| Orden de llegada registrado | `check_common.py` registra si las fechas de los archivos de eventos siguen el orden de los nombres y si hay empates | Una diferencia entre equipos sin explicación (D-28) | `_runs/pipeline/<run_id>/landing_check.log`, `tests/test_landing_check.py` |
| Esquema explícito y validación de encabezados | Lectura de CSV (B1) y JSONL (S1); un solo esquema para eventos v1 y v2 | Columnas corridas o tipos inferidos mal | D-05, D-10, [`evolucion_esquema.md`](evolucion_esquema.md) |
| Quarantine estructural en Bronze | B1: fila mal formada, clave nula, error de tipo, conflicto de clave. S1: JSON roto, timestamp ilegible, número inválido | Que un registro ilegible contamine Bronze | D-11, D-12, `e2_02`, `e2_03` |
| Reglas de calidad en Silver | Eventos (B2), facturación (B4) y tickets (B5): rechazar, descartar, corregir o marcar, con motivo por registro | Duplicados, unidades faltantes, costos anómalos, tasas de cambio inválidas, CSAT fuera de escala, sin aviso | D-15, D-22, D-23, `e2_06_quality_rules.json`, `f02_revenue.json`, `f02b_tickets.json` |
| Normalización de códigos | Silver: servicio y región en minúsculas y sin espacios; la etapa `normalization` frena el pipeline si aparece un valor fuera del dominio | Que una variante parta una categoría en dos | D-26, `f06_normalizacion.json` |
| Conciliación en cada proceso | Balances del tipo entrada = salida + rechazos; si no cierran, el proceso falla | Pérdida o duplicación silenciosa de filas | Registro de cada ejecución (`balances`), `e2_02` a `e2_09` |
| Conciliación entre capas | Gold = Silver en cada mart (costo al micro-dólar, revenue al centavo, tickets, tokens). Las filas genai del mart FinOps son iguales a `genai_tokens_by_org_date`. Las vistas de serving, en total y por organización, son iguales a su mart. Cassandra es igual a Gold partición por partición, y cada consulta CQL es igual a la misma consulta en Spark | Que un mart, una vista o el serving no cuadren con su origen | D-16, D-17, D-22 a D-25, `f03_serving.json` |
| Idempotencia verificada | Huella de contenido por tabla antes y después de re-ejecutar, incluidas las 5 tablas de Cassandra | Que una re-ejecución duplique o cambie datos | D-20, `f_idempotency.json` (37/37) |
| Corte ante fallas | `run_pipeline.py` se detiene si una etapa falla o tiene un balance abierto | Construir capas sobre datos viejos o incompletos | D-19, `f_pipeline_run.json` |
| Pruebas automáticas | 125 pruebas, con casos armados a mano para cada regla. Una prueba de cobertura exige que cada regla y cada columna de los marts de la final aparezca en una aserción | Regresiones al cambiar el código | `python -m unittest discover -s tests`, `tests/test_coverage_final.py` |
| La demo no toca producción | `--muestra` usa un lago aparte y nunca carga AstraDB | Que la demo borre los datos completos de Cassandra | D-27, `tests/test_pipeline.py` |

## 2. Metadatos

**Columnas técnicas.** Todas las capas llevan columnas que dicen de dónde vino cada fila y cuándo y en qué
ejecución se procesó:
- Bronze: `source_file`, `arrival_ts`, `ingest_ts`, `run_id` y `batch_id` en eventos.
- Silver: `bronze_batch_id`, `silver_processed_ts` y `silver_run_id`.
- Gold: `gold_processed_ts` y `gold_run_id`.
- Cassandra: `loaded_at`.

**Registro de cada ejecución.** Cada proceso escribe `datalake/_runs/<proceso>/<run_id>.json` con:
- estado, inicio, fin y duración;
- archivos de entrada con tamaño y SHA-256;
- parámetros y conteos;
- balances, con su resultado;
- salidas, con ruta, archivos y bytes;
- el mensaje de error, si falló.

`run_pipeline.py` agrega un registro por corrida completa, con el entorno, el operador y el resultado de cada etapa.

**Catálogo de datos.** [`catalogo_datos.md`](catalogo_datos.md) es el diccionario de datos: las 33 tablas (28 en
Parquet y 5 en Cassandra) con grano, clave, partición, filas, archivos, tamaño, origen, clasificación y
responsable, y la descripción de sus 448 columnas.
- Se **genera** con `python scripts/build_catalog.py` cruzando las descripciones de `src/common/catalog.py` con los Parquet reales.
- Si aparece una columna sin describir, el script la marca y termina con error. Así el diccionario no puede quedar desactualizado sin que se note.

## 3. Linaje

**A nivel tabla.** Qué tabla sale de cuáles y por qué proceso: el diagrama
[`arquitectura_final.png`](../diagramas/arquitectura_final.png) y la columna *Origen* de cada tabla en el catálogo.

**A nivel fila.** Cualquier fila de Gold se puede rastrear hasta los archivos de Landing de donde salió:

```
gold/org_daily_usage_by_service ── gold_run_id ──▶ _runs/g1_gold_finops/<run_id>.json
        │ (org_id, usage_date, service)
        ▼
silver/usage_events_enriched ── event_id ──▶ silver/usage_events ── arrival_path, bronze_batch_id
        │                                                     │
        │                                                     ▼
        │                         _runs/s1_bronze_events/batches/batch_id=<n>.json  (archivo, ejecución de S1)
        │                                                     │
        ▼                                                     ▼
quarantine/source=usage_events_silver            landing/usage_events_stream/<archivo>.jsonl
(qué se corrigió o marcó y el dato original)     (SHA-256 registrado al ingerirlo)
```

`python scripts/trace_lineage.py` hace ese recorrido y verifica cada paso.
- **Ejemplo:** la fila `org_53lc58dr · 2025-08-21 · database` (USD 24,48) sale de 6 eventos: 5 tardíos recuperados, 1 a tiempo y 2 con correcciones de calidad.
- Los 6 eventos vienen de 6 archivos de Landing distintos.
- El costo coincide en cada capa y los 6 archivos tienen el mismo SHA-256 que cuando se ingirieron.
- Evidencia: [`e2_11_linaje_ejemplo.json`](../../evidence/entrega2/e2_11_linaje_ejemplo.json).

**Marts de la final.** Cada fila lleva su `gold_run_id`, que apunta al registro de la ejecución. Los registros de
calidad guardan la clave del registro de origen (`invoice_id` o `ticket_id` en `record_key`) y el registro original
completo (`raw_record`). Así, una cifra del revenue o del CSAT se puede seguir hasta la factura o el ticket, y saber
qué regla se le aplicó. Las vistas de serving (G7) se derivan solo de su mart, y su conciliación (total y suma por
organización iguales al mart) es el control de ese tramo.

## 4. Responsables

Cada capa y cada dominio tienen un rol responsable y otro rol que revisa. El responsable verifica los criterios de
cierre de sus tablas y responde por sus datos. Los roles y su asignación nominal son los de la entrega 2
([`plan_trabajo.md`](../entrega2/plan_trabajo.md) §1). En la final, además, cada paquete lo aprueba y lo defiende un
integrante distinto del autor ([`plan_trabajo.md`](plan_trabajo.md) §1).

| Ámbito | Tablas | Responsable | Revisa |
|---|---|---|---|
| Ingesta y Bronze de maestros | `bronze/<7 maestros>` | Batch y calidad | Plataforma y gobierno |
| Eventos: streaming y Silver de eventos | `bronze/usage_events`, `silver/usage_events_live`, `silver/usage_events` | Streaming | Batch y calidad |
| Calidad y quarantine | `quarantine/…`, reglas de D-15 | Batch y calidad | Plataforma y gobierno |
| Maestros conformados y features | `silver/customers_orgs`, `resources`, `usage_events_enriched`, `org_daily_features` | Batch y calidad | Plataforma y gobierno |
| Facturación y soporte en Silver | `silver/billing_monthly`, `silver/support_tickets` y sus registros de calidad | Batch y calidad | Gold y serving |
| Gold FinOps y serving | `gold/org_daily_usage_by_service`, `top_services_by_org_14d`, `revenue_by_org_month`, vistas de serving, tablas de Cassandra | Gold y serving | Streaming |
| Gold de Soporte y Producto | `gold/tickets_by_org_date`, `gold/genai_tokens_by_org_date` | Gold y serving | Batch y calidad |
| Analítica | `gold/cost_anomaly_mart` | Batch y calidad | Plataforma y gobierno |
| Plataforma: orquestación, registros, pruebas, gobierno | `_runs/`, `run_pipeline.py`, este documento | Plataforma y gobierno | Líder técnico |
| Arquitectura y decisiones | `DECISIONS.md`, diagramas | Líder técnico | Gold y serving |

## 5. Acceso y seguridad

**Clasificación.** Cada tabla tiene una de tres clases, detallada en el catálogo:

| Clase | Qué significa | Tablas |
|---|---|---|
| personal | Identifica a una persona | `bronze/users` (columna `email`) |
| confidencial | Información comercial o financiera de clientes | Facturación, tickets, NPS, organizaciones, todos los eventos con costo, Gold y Cassandra (incluidos los marts de la final) |
| interna | Operativa, sin datos personales ni financieros por cliente | `resources`, `marketing_touches` |

**Datos personales y minimización.**
- **`email`** es el único dato personal directo. Se conserva en Bronze, porque Landing es inmutable y Bronze guarda el dato tal como llegó, pero **ningún proceso lo lee**: ninguna tabla de Silver, Gold ni Cassandra deriva de `bronze/users`. Una prueba lo verifica (`tests/test_catalog.py`).
- **`sales_rep`** es un código seudónimo (`rep_a`…).
- **`nps_surveys.comment`** es texto libre, marcado para revisar antes de publicarlo.
- **`resources.has_pii`** indica qué recursos del cliente procesan datos personales, sin exponer cuáles.

**Quién escribe en cada zona.** Cada tabla tiene un único proceso que la escribe (D-04), y la escritura es siempre
por reemplazo controlado: partición del día, carpeta del lote o tabla completa. Nadie escribe en Landing. El
streaming escribe solo a través de su checkpoint.

**Repositorio público: qué no se versiona.**
- Los datos: `datalake/**` está en `.gitignore`, salvo los `.gitkeep`.
- El dataset: se obtiene aparte, según `data/README.md`.
- Las credenciales: `.env` y `*secure-connect*.zip` están en `.gitignore`.

**AstraDB.**
- El token es de alcance limitado a la base `cloud-provider-analytics`, con un rol de administrador de esa base solamente.
- El token y el Secure Connect Bundle viven en `~/.astra/`, con permisos `600`, y se cargan como variables de entorno.
- Cada integrante usa su propio token ([`plan_trabajo.md`](plan_trabajo.md) §2), así que revocar uno no afecta a los demás.
- Ningún archivo del repo ni de la evidencia los contiene. Antes de cada commit se revisa con `git diff --cached | grep -cE "AstraCS:[A-Za-z]+:[0-9a-f]{20,}"`, que debe dar 0.
- Si un token se filtra, se revoca en el portal y se genera otro.

## 6. Observabilidad

| Qué se observa | Cómo | Dónde |
|---|---|---|
| Resultado de cada proceso | Estado, duración, conteos, balances y error | `_runs/<proceso>/<run_id>.json` |
| Resultado de cada corrida completa | Etapas, duración, entorno, pruebas, operador | `_runs/pipeline/<run_id>/`, `evidence/final/f_pipeline_run.json` |
| Salida completa de cada etapa | Log por etapa | `_runs/pipeline/<run_id>/<etapa>.log` |
| Streaming | Manifiesto por lote; métricas de Spark: leídos, emitidos, descartados por watermark, duplicados, último watermark | `_runs/s1_bronze_events/batches/`, registro de `b2_silver_events` |
| Calidad | Registro por registro y conteo por regla y acción, en eventos, facturación y tickets | `quarantine/source=*_silver`, `e2_06_quality_rules.json`, `f02_revenue.json`, `f02b_tickets.json` |
| Normalización | Valores distintos por columna en Bronze y Silver, variantes, valores fuera del dominio, eventos contra recursos | `f06_normalizacion.json` |
| Orden de llegada | Fechas distintas y orden de los archivos de eventos en cada ejecución | registro de `e2_01_check_common`, `landing_check.log` |
| Serving | Filas por partición contra Gold y las 5 consultas contra Spark | registro de `v1_serving_astra`, `f03_serving.json` |
| Anomalías de costo | Flags por organización, día y servicio, con severidad | `gold/cost_anomaly_mart`, `e2_09_cost_anomalies.json` |

## 7. Limitaciones

Siguen las de la entrega 2: no se resolvió ninguna en la final, porque el alcance se congeló en los marts y el
serving. Se suma la última, que es nueva.

- **Alertas:** hoy un fallo se ve en la salida y en el registro, pero nadie recibe un aviso. Lo mismo con las anomalías de severidad alta.
- **Rol de solo lectura en AstraDB:** quien consulta usa el mismo token que la carga. Lo correcto es un token de lectura para el consumo y otro de escritura para el pipeline, con fecha de expiración.
- **Enmascaramiento de `email` en Bronze:** hoy se conserva tal como llega. Si alguna vez se necesitara en Silver, debería pasar con hash o seudónimo.
- **Retención:** no hay una política escrita de cuánto tiempo se guardan las fotos de Bronze y los registros de `_runs/`. Además, AstraDB Free borra una base hibernada más de 30 días.
- **Latencia del streaming:** no se mide el tiempo entre la llegada de un archivo y su disponibilidad en Silver (objetivo O4 de E1).
- **Campos nuevos en los eventos:** el esquema explícito ignora un campo que no conoce, sin avisar. Ver [`evolucion_esquema.md`](evolucion_esquema.md) §4.
