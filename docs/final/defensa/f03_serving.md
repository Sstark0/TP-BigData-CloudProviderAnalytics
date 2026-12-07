# F-03 · Las cinco consultas en AstraDB

**Aprueba y defiende:** Tomas (Gold y serving) · **Decisión:** D-25 (y D-17 para las consultas 1 y 2) ·
**Evidencia:** `evidence/final/f03_serving.json`, `evidence/final/f03_serving_views.json` y
`evidence/final/capturas/`

## Qué resuelve

La consigna pide responder cinco consultas desde Cassandra/AstraDB. Para cada una hay que mostrar el CQL, la
justificación del modelo query-first y una captura con resultados (§7.4). En la entrega 2 estaban la 1 y la 2. Este
paquete agrega la 3 (tickets y SLA), la 4 (revenue) y la 5 (GenAI), que salen de los marts de F-02a, F-02b y F-02c.

## Qué hay que saber explicar

1. **Query-first.**
   - En Cassandra se diseña la tabla a partir de la consulta, no del modelo de datos.
   - La consulta tiene que encontrar su respuesta en **una sola partición**, ya ordenada por las columnas de clustering.
   - Cassandra no hace `GROUP BY` entre particiones ni joins. Por eso las cifras llegan agregadas desde Spark.
2. **La clave `scope`.**
   - Las consultas 3 a 5 no nombran una organización. Cada tabla tiene una partición `'all'` con el total, y una por organización.
   - Para ver el total: `WHERE scope = 'all'`. Para ver una organización: `WHERE scope = 'org_...'`. Es la misma consulta.
3. **El clustering por fecha `DESC`.**
   - "Los últimos 30 días" es un rango sobre la columna de clustering: Cassandra lo lee de corrido.
   - Lo más reciente sale primero.
4. **Por qué no se promedian tasas.**
   - Un día con 1 ticket incumplido de 1 (100 %) y otro con 0 de 19 (0 %) no dan 50 %, sino 1 de 20 (5 %).
   - La vista suma incumplidos y tickets, y recién después divide. Hay una prueba con ese caso exacto.
5. **Cómo se sabe que Cassandra devuelve lo correcto.** Hay tres comparaciones, y si algo no cierra, el proceso falla:
   - el total y la suma por organización de cada vista contra su mart de Gold, en Spark;
   - filas y medida de cada partición de Cassandra contra Gold;
   - cada consulta CQL contra la misma consulta calculada en Spark.
6. **Los resultados.**
   - Consulta 3: en los últimos 30 días hubo 246 tickets, 17 críticos y 30 con SLA incumplido. Ninguno de los críticos incumplió.
   - Consulta 4: el revenue baja de USD 60.493 (junio) a 54.038 (julio) y a 49.763 (agosto).
   - Consulta 5: 60 días, y los primeros 15 sin tokens medidos (eventos v1).

## Cómo revisar el PR (unos 30 minutos)

```bash
git fetch && git switch f/03-serving
python -m unittest tests.test_serving tests.test_serving_views -v     # 14 pruebas
python scripts/run_serving_views.py                                    # filas de cada vista
```

Leer, en este orden:
1. Los comentarios de `cql/01_schema.cql`: las tres tablas nuevas.
2. `cql/02_queries.cql`: las cinco consultas.
3. El encabezado de `src/gold/serving_views.py`.
4. D-25 en `DECISIONS.md`.
5. Las capturas de `evidence/final/capturas/`.

Si tenés acceso a Astra, ejecutá una de las consultas en el CQL Console, primero con `'all'` y después con un `org_id`.

Aprobar el PR si podés responder las preguntas de abajo sin mirar el código.

## Preguntas que puede hacer el docente

- ¿Qué es la clave de partición y qué la de clustering en `support_daily_by_scope`? ¿Por qué ese orden?
- ¿Por qué no consultan directamente `tickets_by_org_date` en Cassandra?
- ¿Qué pasa si piden la consulta 3 para una sola organización?
- ¿Cuántas particiones lee cada consulta? ¿Por qué no usan `ALLOW FILTERING`?
- ¿Cómo calcularon la tasa de SLA del total de organizaciones?
- Si mañana cambia un dato en Gold, ¿qué pasa con la fila vieja en Cassandra? (Se reemplaza por clave, y `prune_stale` borra la que ya no existe.)
- ¿Por qué hay días con `genai_tokens` vacío en la consulta 5?
