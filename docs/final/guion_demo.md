# Guion de la demostración

La demo muestra corriendo lo que la defensa acaba de explicar: el pipeline completo en modo muestra, en unos 4 minutos
y medio, y las cinco consultas en AstraDB sobre el dataset completo. Dura unos 8 minutos y medio y va después de la
diapositiva 16 (modo muestra). Qué hacer si algo falla: [`plan_b_demo.md`](plan_b_demo.md). Decisión: D-27.

## Antes de la defensa

| Cuándo | Qué | Por qué |
|---|---|---|
| El día anterior | Correr el modo demo una vez en la máquina que va a compartir pantalla | Confirmar que el entorno anda |
| 15 minutos antes | **Resume** de la base en el portal de Astra, hasta que diga *Active* | En el ensayo del 05/12 tardó 1 minuto y 43 segundos en despertar |
| 15 minutos antes | CQL Console abierto en otra pestaña, con [`cql/02_queries.cql`](../../cql/02_queries.cql) a mano | Las consultas se corren en vivo |
| 5 minutos antes | Terminal en la carpeta del repo, con `source .venv/bin/activate` y la letra agrandada | Se lee mejor en pantalla compartida |

## La corrida

```bash
python scripts/run_pipeline.py --muestra --clean
```

Corre las 13 etapas sobre `data/sample/` en un lago aparte (`datalake/_muestra/`) y omite la carga en AstraDB a
propósito: la carga borra de Cassandra lo que no está en Gold, y la muestra borraría los datos completos.

Durante la corrida nadie vuelve a explicar: cada integrante señala su etapa en el log y la repasa en una o dos frases.
Los tiempos son los del ensayo del 05/12, contados desde que se lanza el comando.

| Empieza | Etapa | Duración (s) | Narra | Qué señala |
|---|---|---:|---|---|
| 0:00 | `landing_check` | 14,4 | Stephanie | El control de Landing: los siete CSV y los archivos de eventos |
| 0:14 | `bronze_batch` | 29,8 | Stephanie | Los CSV leídos con esquema explícito, ya en Bronze |
| 0:44 | `bronze_streaming` | 14,1 | Agustín | Un archivo de eventos por micro-lote, con checkpoint |
| 0:58 | `silver_events` | 26,2 | Agustín | El watermark de 24 horas y la reconciliación de los tardíos |
| 1:24 | `silver_enrichment` | 21,0 | Stephanie | Los eventos cruzados con los maestros |
| 1:45 | `quality_report` | 12,8 | Stephanie | Las reglas de calidad y la cuarentena |
| 1:58 | `normalization` | 16,7 | Stephanie | Ninguna variante de servicios ni de regiones |
| 2:15 | `gold_finops` | 29,0 | Tomas | Los marts de Gold, uno por pregunta |
| 2:44 | `revenue` | 25,9 | Tomas | Cada mart concilia con su origen: si algo no cierra, la etapa falla |
| 3:10 | `support` | 19,3 | Tomas | |
| 3:29 | `genai` | 20,0 | Tomas | |
| 3:49 | `serving_views` | 16,9 | Tomas | Las vistas que se cargan en Cassandra |
| 4:06 | `cost_anomalies` | 25,4 | Gianluca | Las anomalías de costo, que se explican en la diapositiva 17 |
| 4:31 | `serving_astra` | omitida | Gianluca | Por qué se omite y el registro de la corrida, con tiempos y conteos |

Antes de lanzar, Gianluca presenta la corrida en unos 30 segundos. Después del final, cierra en un minuto.

## Las cinco consultas

Tomas corre las cinco consultas de `cql/02_queries.cql` en el CQL Console, sobre el dataset completo cargado en
AstraDB, y comenta cada respuesta: son las mismas de la diapositiva 13, ahora en vivo. Cada una lee una sola partición
y no usa `ALLOW FILTERING`. En el ensayo, ejecutarlas llevó 1 minuto y 8 segundos; comentándolas, unos 2 minutos y
medio. Al terminar, le pasa la palabra a Antonio, que sigue con la diapositiva 17.

Si AstraDB no responde, el mismo cálculo sin conexión tarda 15 segundos:

```bash
python scripts/run_queries_offline.py
```

## Tiempos medidos en el ensayo del 05/12

| Qué | Tiempo |
|---|---|
| Resume de AstraDB, de hibernada a activa | 1:43 |
| Pipeline en modo muestra, 13 etapas | 4:31 |
| Cinco consultas en el CQL Console, solo ejecución | 1:08 |
| Plan B (`run_queries_offline.py`) | 0:15 |
| Demo completa con la narración: presentación, corrida, cierre y consultas | unos 8:30 |

El tiempo de la corrida varía con la carga de la máquina: la corrida de la evidencia
(`evidence/final/f_pipeline_muestra.json`) tardó 6 minutos y 20 segundos en el mismo equipo. Si tarda más, los tramos
se estiran; el orden de las etapas es siempre el mismo.
