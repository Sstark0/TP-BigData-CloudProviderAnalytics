# Guías de defensa

Cada paquete de la final lo aprobó en GitHub un integrante distinto del autor, y quien lo aprobó es quien lo defiende
(CF-01 y CF-02 en [`plan_correcciones.md`](../plan_correcciones.md)). Cada guía explica qué resuelve el paquete, qué hay
que saber explicar, cómo revisar el PR y qué puede preguntar el docente.

## Quién defiende cada paquete

| Paquete | Aprueba y defiende | Guía | Decisiones | PR |
|---|---|---|---|---|
| F-02a · Facturación en USD y `revenue_by_org_month` | Stephanie | [`f02a_revenue.md`](f02a_revenue.md) | D-08, D-09, D-22 | #3 |
| F-01 · Planes de la final | Gianluca | [`plan_correcciones.md`](../plan_correcciones.md) y [`plan_trabajo.md`](../plan_trabajo.md) | — | #4 |
| F-02b · Soporte: `tickets_by_org_date` | Tomas | [`f02b_tickets.md`](f02b_tickets.md) | D-23 | #5 |
| F-02c · Producto: `genai_tokens_by_org_date` | Agustín | [`f02c_genai.md`](f02c_genai.md) | D-24 | #6 |
| F-03 · Las cinco consultas en AstraDB | Tomas | [`f03_serving.md`](f03_serving.md) | D-17, D-25 | #7 |
| F-06 · Pruebas de los marts nuevos y normalización | Stephanie | [`f06_pruebas_normalizacion.md`](f06_pruebas_normalizacion.md) | D-26 | #8 |
| F-07 · Integración, idempotencia, modo demo y plan B | Gianluca | [`f07_integracion.md`](f07_integracion.md) | D-27, D-28 | #9 |
| F-05 · Documentación final | Gianluca | [`f05_documentacion.md`](f05_documentacion.md) | — | #10 |
| F-07b · README ejecutado desde cero | Agustín ejecuta y defiende; Antonio aprueba | `evidence/final/f07b_validacion_readme.md` | — | — |

Los componentes de la entrega 2 se defienden según los roles del equipo: batch y calidad (Stephanie), streaming
(Agustín), Gold y serving (Tomas), plataforma y gobierno (Gianluca). Antonio, líder técnico,
presenta el problema, la arquitectura general (D-03, D-04), las anomalías (D-18) y las limitaciones y la deuda técnica
([`arquitectura_final.md`](../arquitectura_final.md) §9).

## Quién presenta cada parte de la defensa

La defensa sigue las 19 diapositivas de la presentación en orden, con la demo después de la 16. El guion de la demo,
con el tiempo de cada etapa y quién la narra, está en [`guion_demo.md`](../guion_demo.md).

| Diapositivas | Tema | Presenta |
|---|---|---|
| 1 a 4 | Problema, datos y arquitectura | Antonio |
| 5 a 7 | Batch, calidad y facturación | Stephanie |
| 8 a 10 | Streaming, eventos tardíos y evolución de esquema | Agustín |
| 11 a 13 | Gold, modelo de Cassandra y las cinco consultas | Tomas |
| 14 a 16 | Idempotencia, gobierno y modo muestra | Gianluca |
| Demo | El pipeline en vivo y las cinco consultas en AstraDB | Gianluca, Stephanie, Agustín y Tomas |
| 17 a 19 | Anomalías, limitaciones y deuda técnica | Antonio |
