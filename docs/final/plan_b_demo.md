# Demostración remota y plan B

La consigna pide un dataset reducido y reproducible para la demo, que se conserven logs, capturas y salidas, y un plan
alternativo por si fallan los recursos locales, AstraDB o la conectividad (§8.4). También aclara que la evidencia
alternativa no reemplaza una solución reproducible. Por eso el plan B tiene tres niveles: cada uno muestra lo mismo
con menos dependencias, y siempre se puede volver a ejecutar desde cero.

Decisión: D-27 en `DECISIONS.md`. Quién narra cada etapa y los tiempos del ensayo: [`guion_demo.md`](guion_demo.md).

## Antes de la demo

**El día anterior**
- Hacer **Resume** de la base en el portal de Astra y esperar a que quede *Active* (en el ensayo del 05/12 tardó 1 minuto y 43 segundos). Si pasa un tiempo sin uso, se suspende.
- Correr el pipeline completo, con pruebas y carga en Astra:

  ```bash
  set -a; source ~/.astra/astra.env; set +a
  python scripts/run_pipeline.py --clean --tests --operador "<nombre>"
  ```

  Tiene que terminar con `pipeline ok` y las cinco consultas con "igual a Spark: True".
- Correr el modo demo una vez para confirmar que anda en esa máquina:

  ```bash
  python scripts/run_pipeline.py --muestra --clean
  ```

**Una hora antes**
- Volver a hacer **Resume** en Astra.
- Abrir el CQL Console con `cql/02_queries.cql` a mano.
- Tener abiertos `evidence/final/f03_serving.json` y la carpeta `evidence/final/capturas/`.

## Nivel 1 · Todo funciona

| Qué se muestra | Cómo | Tiempo |
|---|---|---|
| El pipeline completo corriendo | `python scripts/run_pipeline.py --muestra --clean`: los mismos scripts sobre `data/sample/` (20 filas por CSV y un archivo de eventos), en un lago aparte (`datalake/_muestra/`) | unos 5 minutos (4:31 en el ensayo del 05/12) |
| Las cinco consultas en Cassandra | CQL Console de Astra con `cql/02_queries.cql`. Responden sobre el dataset **completo** que se cargó el día anterior | 2 minutos |
| Calidad, idempotencia y linaje | `evidence/final/f_idempotency.json`, el registro de calidad en `quarantine/` y `python scripts/trace_lineage.py` sobre el lago completo | según la pregunta |

El modo demo **nunca carga AstraDB**, aunque haya credenciales. La carga reemplaza las filas por clave y borra las que
no están en Gold (D-17): si se cargara la muestra, en Cassandra quedarían solo los datos de la muestra. Por eso
las consultas en Astra se muestran sobre la carga del dataset completo, no sobre la muestra.

La muestra no conserva la integridad referencial (`data/README.md`): hay tickets, facturas y eventos de
organizaciones que no están entre las 20 de la muestra. El pipeline los conserva, con el nombre de la organización
vacío. En la demo hay que decirlo si se muestra un mart de la muestra.

## Nivel 2 · AstraDB no responde o no hay Internet

Las cinco consultas se calculan con Spark sobre Gold (Parquet), en la misma máquina y sin conexión. El script compara
el resultado con lo que devolvió Cassandra en la última carga guardada:

```bash
python scripts/run_queries_offline.py
```

Cada consulta muestra sus filas e "igual a lo que devolvió Cassandra: True". Para acompañarlo, están las capturas de
`evidence/final/capturas/f03_q1.png` a `f03_q5_2.png`, del CQL Console con las mismas cinco consultas.

El pipeline en modo demo (nivel 1) no usa Internet, así que se puede mostrar igual.

## Nivel 3 · Falla la máquina o el entorno

**Otro integrante comparte su pantalla** y corre el modo demo desde su clon, siguiendo el README. F-07b lo verifica
antes de la entrega.

**Si no hay ninguna máquina que pueda ejecutar**, se muestra la evidencia guardada en el repositorio:

| Qué demuestra | Archivo |
|---|---|
| Pipeline completo, etapa por etapa, con pruebas y operador | `evidence/final/f_pipeline_run.json` |
| Re-ejecución sin cambios en el lago ni en Cassandra | `evidence/final/f_idempotency.json` |
| Las cinco consultas en Cassandra contra Spark | `evidence/final/f03_serving.json` y `evidence/final/capturas/` |
| La demo con la muestra | `evidence/final/f_pipeline_muestra.json` |
| Cada mart nuevo con sus balances | `evidence/final/f02_revenue.json`, `f02b_tickets.json`, `f02c_genai.json`, `f03_serving_views.json` |
| Normalización de servicios y regiones | `evidence/final/f06_normalizacion.json` |
| Catálogo de datos | `docs/final/catalogo_datos.md` |

En este caso hay que decir explícitamente que se muestra evidencia guardada y no una ejecución en vivo, y ofrecer
repetir la demo cuando se resuelva la falla.

## Señales de cada falla

| Síntoma | Probable causa | Nivel |
|---|---|---|
| `run_serving_astra.py` o el CQL Console tardan y fallan con *NoHostAvailable* o *timeout* | Base suspendida o sin conexión | 2 (y Resume, que tarda unos minutos) |
| El CQL Console no abre | Sin Internet o portal de Astra caído | 2 |
| `java` o Spark no arrancan, o WSL no responde | Entorno local | 3 |
| Una etapa del modo demo falla | Ver `datalake/_muestra/_runs/pipeline/<run_id>/<etapa>.log`. Mientras tanto, pasar al nivel 2 | 2 |
