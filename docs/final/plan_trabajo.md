# Plan de trabajo · Entrega final

**Versión:** 1.1 · **Fecha:** 28/11/2026 · **Seguimiento actualizado:** 05/12/2026 · **Entrega:** lunes 07/12/2026, 21:30 · **Congelamiento de alcance:** viernes 04/12

Parte del backlog de la entrega 2 ([`docs/entrega2/backlog.md`](../entrega2/backlog.md)) y de las correcciones de
[`plan_correcciones.md`](plan_correcciones.md). 

## 1. Asignación

Los roles y responsables son los mismos de la entrega 2 ([`plan_trabajo.md`](../entrega2/plan_trabajo.md) §1).

**Modo de trabajo para la final.** Cada paquete lo aprueba en GitHub un
integrante distinto (**Aprueba**), según su rol. Quien aprueba es quien defiende ese componente (CF-01, CF-02). Así,
el seguimiento dicta quién hizo cada cosa y quién la revisó.

| Integrante | Rol | Aprueba y defiende |
|---|---|---|
| Stephanie Amairany Castillo Avendaño | Batch y calidad | F-02a (facturación), F-06 (pruebas y normalización) |
| Tomas Lautaro Reymundo | Gold y serving | F-02b (soporte), F-03 (consultas en AstraDB) |
| Agustín Ezequiel Pagani | Streaming | F-02c (producto); ejecuta el README desde cero (F-07b) |
| Gianluca Giannine Lizarraga | Plataforma y gobierno | F-01 (planes), F-07 (integración y demo), F-05 (documentación) |
| Antonio Uriel Serrano Jaimes | Líder técnico | Autor; coordina F-09 (presentación, video, ensayo) y F-10 (entrega) |

## 2. Decisiones organizativas

| Tema | Decisión |
|---|---|
| Ramas | `main` es lo que se evalúa. La final se integra en la rama `final`; cada paquete, en una rama `f/<paquete>` que sale de la anterior |
| Integración | **Solo por PR desde GitHub**, con la aprobación del integrante de §1. Se integra con el botón *Merge*, para que quede el commit de merge con el número del PR |
| Revisión | El revisor sigue la guía del paquete en [`defensa/`](defensa/) y deja al menos una pregunta o comentario en el PR. Plazo: **24 h** desde que se abre el PR |
| Si el plazo vence | El paquete siguiente avanza igual (las ramas están encadenadas); el PR pendiente se marca en §5 y se avisa en el grupo |
| Congelamiento | Desde el **viernes 04/12** solo se integran correcciones (`fix(...)`). Lo deseable que no esté integrado ese día queda afuera |
| Entrega | `final` se integra en `main` el **07/12 antes de las 18:00**, para dejar margen antes de las 21:30 |
| Cambios posteriores al corte | Commits con prefijo `fix(final-feedback)` |
| Representante de la entrega | Antonio Uriel Serrano Jaimes: verifica el commit entregado, envía el correo y guarda la constancia |
| Canal y formato | Correo al docente con el enlace al repositorio y al commit de `main` |
| Credenciales | Token de AstraDB y Secure Connect Bundle solo en `~/.astra/`, nunca en el repositorio. Un token por persona |

## 3. Paquetes de la entrega final

Las horas son la estimación por paquete. El **criterio de cierre** es lo que tiene que ser verdadero para dar el
paquete por terminado. Los ítems B-xx son los del backlog.

| ID | Paquete | Backlog | Aprueba | Horas | Depende de | Criterio de cierre | Evidencia | Fecha |
|---|---|---|---|---:|---|---|---|---|
| F-02a | Facturación en USD y `revenue_by_org_month` | B-01, B-02, B-03 | Stephanie | 11 | — | D-08 y D-09 resueltas; Silver de facturación concilia con Bronze; mart con una fila por organización y mes que concilia al centavo | `evidence/final/f02_revenue.json`, D-22 | 28/11 |
| F-01 | Planes de la final: correcciones y trabajo | B-17 | Gianluca | 2 | — | Correcciones de la devolución con responsable, fecha y evidencia; paquetes con horas, criterio de cierre y aprobador | Este documento y `plan_correcciones.md` | 28/11 |
| F-02b | Soporte: `tickets_by_org_date` | B-04 | Tomas | 5 | — | Silver de tickets con reglas de calidad; mart org × día × severidad con conteos, tasa de SLA breach y CSAT promedio, conciliado con Bronze | `evidence/final/f02b_tickets.json` | 29/11 |
| F-02c | Producto: `genai_tokens_by_org_date` | B-05 | Agustín | 3 | — | Mart org × día con tokens y costo, conciliado con Silver | `evidence/final/f02c_genai.json` | 29/11 |
| F-03 | Consultas 3, 4 y 5 en AstraDB | B-06 | Tomas | 8 | F-02a, F-02b, F-02c | Una tabla *query-first* por consulta; cada consulta devuelve lo mismo que Spark; capturas del CQL Console | `cql/`, `evidence/final/f03_serving.json`, capturas | 30/11 |
| F-06 | Pruebas de los marts nuevos y normalización de regiones y servicios | B-08, B-13 | Stephanie | 6 | F-02a a F-02c | Una prueba por regla y por cálculo de cada mart; conteo de valores distintos de región y servicio, con mapeo si aparece alguna variante | `tests/`, `evidence/final/f06_normalizacion.json` | 01/12 |
| F-07 | Integración, idempotencia, modo demo y plan B | B-07, B-09 | Gianluca | 7 | F-03, F-06 | `run_pipeline.py` corre las cinco consultas; `check_idempotency.py` sin diferencias; `--muestra` corre con `data/sample/`; plan B documentado | `evidence/final/f_pipeline_run.json`, `f_idempotency.json` | 02/12 |
| F-07b | README ejecutado desde cero por otra persona | B-10 | Agustín (ejecuta) | 2 | F-07 | Un integrante que no es el autor corre el pipeline desde un clon nuevo siguiendo solo el README | `evidence/final/f_pipeline_run_<nombre>.json` | 03/12 |
| F-05 | Documentación final | B-11, B-12 | Gianluca | 9 | F-07 | Arquitectura v3 sin nada aspiracional; catálogo sin columnas sin describir; matriz requisito → componente → evidencia; evolución de esquema v1/v2 documentada | `docs/final/` | 04/12 |
| — | **Congelamiento de alcance** | | | | | | | **04/12** |
| F-09 | Presentación, video y ensayo de la defensa | B-14, B-15, B-16 | Todos | 15 | F-05 | Presentación revisada por los cinco; video publicado y enlazado en el README; ensayo completo en el que cada integrante presenta lo que aprobó | Presentación, enlace al video | 05/12 a 07/12 |
| F-10 | Integración en `main` y entrega | — | Gianluca | 3 | Todos | `final` integrada en `main` antes de las 18:00 del 07/12; correo enviado con el enlace al commit | Enlace al commit | 07/12 |
| | **Total** | | | **71** | | | | |

## 4. Esfuerzo y capacidad

| Tramo | Horas estimadas | Con 20 % de contingencia | Días hábiles |
|---|---:|---:|---|
| Construcción (F-01 a F-05) | 53 | 64 | 28/11 al 04/12 (7 días) |
| Presentación, video, ensayo y entrega (F-09, F-10) | 18 | 22 | 05/12 al 07/12 (3 días) |
| **Total** | **71** | **85** | |

El backlog de la entrega 2 estimaba 72 horas para lo obligatorio. La diferencia viene de dos cambios: las
correcciones de la devolución bajan de 6 a 2 horas (F-01), porque hubo una sola observación, y se agregan 3 horas
para la integración final (F-10), que el backlog no separaba.

**Capacidad de revisión.** Cada aprobación lleva entre 20 y 40 minutos siguiendo la guía del paquete: unas 2 horas por
integrante en toda la final, más su parte de la presentación y el ensayo.

## 5. Seguimiento

Se actualiza al abrir y al integrar cada PR. Estado: Pendiente · En curso · En revisión · Hecho.

| ID | Aprobó | Estado | Horas reales | Fecha de cierre | PR |
|---|---|---|---:|---|---|
| F-02a | Stephanie (pendiente) | En revisión | | | #3 |
| F-01 | Gianluca (pendiente) | En revisión | | | #4 |
| F-02b | Tomas (pendiente) | En revisión | | | #5 |
| F-02c | Agustín (pendiente) | En revisión | | | #6 |
| F-03 | Tomas (pendiente) | En revisión | | | #7 |
| F-06 | Stephanie (pendiente) | En revisión | | | #8 |
| F-07 | Gianluca (pendiente) | En revisión | | | #9 |
| F-07b | Antonio | Pendiente: se ejecuta sobre `final` con F-07 integrado | | | |
| F-05 | Gianluca (pendiente) | En revisión | | | #10 y el PR de cierre (`f/05b-cierre`) |
| F-09 | Todos | En curso: presentación corregida, guion con la demo y ensayo de la demo del 05/12 | | | |
| F-10 | Gianluca | Pendiente | | | |

Los PR se abrieron el 04/12, encadenados: cada uno tiene como base la rama del anterior y pasa a tener `final` como base
cuando se integra el anterior. Se integran en este orden, con *Create a merge commit*.

## 6. Riesgos

| Riesgo | Probabilidad / impacto | Mitigación | Responsable |
|---|---|---|---|
| Los PR se acumulan sin aprobar | Alta / alto | Plazo de 24 h (§2); las ramas encadenadas permiten avanzar igual; los PR vencidos se marcan en §5 | Líder técnico |
| AstraDB hiberna o falla en la demo | Media / alto | *Resume* el día anterior; plan B con salidas y capturas guardadas (F-07) | Gold y serving |
| La presentación y el video quedan para el último momento | Media / alto | Guion desde el 02/12 con lo ya integrado; el video se graba sobre la presentación | Líder técnico |
| Un integrante no puede defender lo que aprobó | Media / medio | Guías de [`defensa/`](defensa/) con preguntas; ensayo completo obligatorio | Todo el equipo |
| Ampliar el stack a último momento | Baja / medio | CF-03: sin tecnologías nuevas; congelamiento el 04/12 | Líder técnico |
