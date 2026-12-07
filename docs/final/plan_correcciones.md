# Plan de correcciones posterior a la entrega 2

> Los cambios hechos para responder a la devolución de la entrega 2 se identifican en los commits con el prefijo `fix(e2-feedback)`.

## 1. Feedback recibido

Nota final 10/10 (rúbrica 9,98; penalización 0,00).

| Dimensión | Peso | Calificación | Observación del docente |
|---|---:|---:|---|
| Evolución del diseño | 10 % | 10,0 | La arquitectura evolucionó a partir de pruebas reales; E1 y E2 se distinguen claramente; D-01 a D-19 con alternativas y efectos |
| Ingesta | 15 % | 10,0 | Siete fuentes y 43.200 eventos por el pipeline; streaming probado con micro-lotes, checkpoints y camino de tardíos |
| Procesamiento Spark | 25 % | 10,0 | Reconciliación de 1.439 a tiempo y 41.761 tardíos; Gold con huella de contenido; UTC explícito |
| Serving / persistencia | 15 % | 10,0 | AstraDB real, consultas comparadas con Spark, limpieza de filas obsoletas y upsert por clave |
| Analítica o ML | 10 % | 10,0 | 222 spikes y validación contra los 34 conocidos, con evidencia y métricas |
| Calidad y gobierno | 10 % | 10,0 | Catálogo, linaje y metadatos de ejecución con trazabilidad |
| Pruebas y reproducibilidad | 10 % | 10,0 | Pruebas, `--clean --tests`, evidencia por etapa, ejecución en WSL/Linux |
| **Defensa / respuesta al feedback** | 5 % | **9,5** | "El medio punto queda para comprobar que el conocimiento esté distribuido entre los cinco integrantes" |

**Comentario general:** "Para el final, mantengan ese nivel de rigurosidad **sin ampliar innecesariamente el stack**."

## 2. Correcciones derivadas del feedback

| ID | Observación | Corrección | Prioridad | Responsable | Fecha objetivo | Evidencia esperada | Estado |
|---|---|---|---|---|---|---|---|
| CF-01 | Conocimiento concentrado en pocas personas | Cada paquete de la final entra a `final` por un PR **aprobado en GitHub por un integrante distinto del autor**, después de seguir la guía del paquete y dejar al menos una pregunta o comentario | Alta | Todo el equipo | Cada paquete, dentro de las 24 h siguientes a su entrega | PR aprobados con comentarios; columna "Aprobó" de [`plan_trabajo.md`](plan_trabajo.md) §5 | No se cumplió: por plazo, los PR se integraron el 07/12 sin la aprobación formal en GitHub (ver [`plan_trabajo.md`](plan_trabajo.md) §5). Se mantienen la asignación de revisión y defensa y las guías de [`defensa/`](defensa/README.md) |
| CF-02 | Que cada integrante pueda defender su parte | Quien aprueba un paquete lo presenta en la defensa. Cada guía de [`defensa/`](defensa/) cierra con las preguntas que el docente puede hacer sobre ese componente. Ensayo completo con los cinco | Alta | Todo el equipo | Ensayo: 07/12 | Guías en `docs/final/defensa/`; reparto de temas en la presentación | En curso |
| CF-03 | No ampliar el stack sin necesidad | No se agregan tecnologías para la final: los marts y consultas nuevos reutilizan Spark, Parquet, AstraDB y el orquestador existentes. Docker, alertas y orquestadores externos quedan como deseables o fuera de alcance | Media | Líder técnico | 04/12 (congelamiento) | [`plan_trabajo.md`](plan_trabajo.md) §3, sin dependencias nuevas en `requirements.txt` | En curso |

## 3. Compromisos pendientes de la entrega 2

Adicional a aquello marcado en la devolución, existen determinados aspectos que la propia entrega 2 dejó abiertos o desalineados.

| ID | Compromiso | Origen | Responsable | Fecha objetivo | Evidencia esperada | Estado |
|---|---|---|---|---|---|---|
| PF-01 | Resolver la normalización a USD y la semántica de signos de la facturación | P-05, D-08, D-09 | Batch y calidad | 28/11 | D-08 y D-09 en Aceptada; D-22 | Hecho (F-02a) |
| PF-02 | Que otra persona del equipo ejecute el pipeline desde cero siguiendo el README | Criterio de cierre de E2-12 | Streaming (Agustín) | 03/12 | `evidence/final/f_pipeline_run_<nombre>.json` | No se hizo antes de la entrega (F-07b) |
| PF-03 | Validar Colab o declararlo fuera de alcance | P-04, D-01 | Plataforma y gobierno | 30/11 | D-01 actualizada. Si no se validó al 30/11, queda fuera de alcance: WSL2 es el entorno equivalente validado | Hecho: fuera de alcance (D-01, cierre del 05/12) |
| PF-04 | Que el seguimiento coincida con el historial del repositorio. En E2, §6 asignó como "Responsable" a quien no escribió el paquete, y los paquetes no se integraron por PR | Revisión propia del historial de E2 | Líder técnico | 28/11 | [`plan_trabajo.md`](plan_trabajo.md) §5 con columnas Autor y Aprobó, y PR integrados desde GitHub | Hecho: todo entró a `final` por PR (#3 a #10 y el de cierre) |

La evidencia de cada entrada está en la ruta indicada; esta tabla solo la resume.
