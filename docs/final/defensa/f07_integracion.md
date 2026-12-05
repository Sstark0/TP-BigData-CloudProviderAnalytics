# F-07 · Integración, idempotencia, modo demo y plan B

**Aprueba y defiende:** Gianluca (Plataforma y gobierno) · **Decisiones:** D-27, D-28 ·
**Evidencia:** `evidence/final/f_pipeline_run.json`, `f_idempotency.json`, `f_pipeline_rerun.json` y
`f_pipeline_muestra.json`

## Qué resuelve

Este paquete cierra dos pendientes de la lista de la entrega final:
- **B-07.** El pipeline completo con las cinco consultas, y la idempotencia sin diferencias con los marts nuevos.
- **B-09.** El modo demo con la muestra y un plan alternativo para la demostración remota (§8.4).

Además explica por qué la cantidad de eventos "a tiempo" cambia entre equipos.

## Qué hay que saber explicar

1. **El pipeline completo** (`run_pipeline.py`).
   - Son 14 etapas, cada una un script en su propio proceso. Si una falla, se corta.
   - Respecto de la entrega 2 (nueve etapas) se agregaron cinco: normalización, facturación, soporte, GenAI y vistas de serving.
   - La etapa de AstraDB carga cinco tablas y ejecuta las cinco consultas.
2. **Idempotencia** (`check_idempotency.py`).
   - Toma la huella del contenido de cada tabla (Bronze, Silver, Gold, registros de calidad) y de cada tabla de Cassandra.
   - Re-ejecuta el pipeline completo sin `--clean` y vuelve a medir.
   - Si cambia algo, falla.
   - Por qué no duplica: el stream sigue desde su checkpoint, Silver y Gold se reescriben completos, y Cassandra reemplaza por clave y borra lo que ya no está en Gold.
3. **Modo demo** (`--muestra`).
   - El mismo pipeline, con los mismos scripts, sobre `data/sample/` y en un lago aparte (`datalake/_muestra/`).
   - Tarda unos 5 minutos (6:20 en la evidencia, 4:31 en el ensayo del 05/12) y no toca el lago completo.
   - **Nunca carga AstraDB**: la carga borra de Cassandra lo que no está en Gold, así que cargar la muestra borraría los datos completos. Hay una prueba que lo verifica aun con credenciales.
4. **Plan B** (`docs/final/plan_b_demo.md`), en tres niveles:
   - todo funciona;
   - falla AstraDB o Internet: `run_queries_offline.py` calcula las cinco consultas con Spark y las compara con lo que devolvió Cassandra;
   - falla la máquina: otro integrante corre el modo demo, o se muestra la evidencia guardada, diciendo que es guardada.
5. **El orden de llegada** (D-28).
   - El stream lee los archivos de eventos por fecha de modificación, y esa fecha depende de cómo se copió el dataset en cada equipo.
   - Por eso los eventos a tiempo fueron 1.428 en el equipo de referencia (el que generó `f_pipeline_run.json`), 1.436 con las fechas en orden de nombre y 1.439 con fechas empatadas.
   - No cambian los 43.200 eventos, ni los costos, ni los marts, ni las consultas: las cinco consultas calculadas en otro equipo dieron igual a lo que devolvió Cassandra.
   - El control de Landing ahora registra ese orden en cada ejecución.

## Cómo revisar el PR (unos 30 minutos, más la ejecución)

```bash
git fetch && git switch f/07-integracion
python -m unittest tests.test_pipeline tests.test_landing_check -v
python scripts/run_pipeline.py --muestra --clean        # unos 5 minutos; al final, "serving_astra omitida: --muestra"
python scripts/run_queries_offline.py                   # cinco consultas, todas "igual a ... Cassandra: True"
```

Leer:
1. La sección "Modo demo" del encabezado de `scripts/run_pipeline.py`.
2. `docs/final/plan_b_demo.md`.
3. D-27 y D-28 en `DECISIONS.md`.
4. `evidence/final/f_idempotency.json`: `idempotente: true` y la lista de métricas.

Aprobar el PR si podés responder las preguntas de abajo sin mirar el código.

## Preguntas que puede hacer el docente

- ¿Cómo demuestran que re-ejecutar no duplica? ¿Qué comparan antes y después?
- ¿Qué pasa en Cassandra si se re-ejecuta la carga?
- ¿Por qué la demo no carga la muestra en AstraDB?
- Si AstraDB está suspendida durante la defensa, ¿qué muestran?
- ¿Por qué otro integrante puede obtener otra cantidad de eventos a tiempo? ¿Es un error?
- ¿Cuánto tarda el pipeline completo? ¿Y la demo?
