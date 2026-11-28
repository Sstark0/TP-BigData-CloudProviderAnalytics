# Plan de la entrega final

**Versión:** 1.0 · **Fecha:** 27/11/2026 · **Entrega:** lunes 07/12/2026, 21:30 · **Congelamiento de alcance:** viernes 04/12

Retoma el backlog de la entrega 2 ([`docs/entrega2/backlog.md`](../entrega2/backlog.md)). 

## 1. Devolución de la entrega 2

La única observación fue en *Defensa*: "el medio punto queda para comprobar que el conocimiento esté distribuido entre los cinco integrantes".

| ID | Observación | Acción | Responsable | Evidencia | Estado |
|---|---|---|---|---|---|
| CF-01 | Conocimiento concentrado | Cada paquete de la final lo **aprueba en su PR un integrante distinto** del autor, según su rol, después de seguir la guía de revisión del paquete | Todos | PR aprobados en GitHub; guías en [`defensa/`](defensa/) | En curso |
| CF-02 | Que cada integrante pueda defender su parte | Cada guía de [`defensa/`](defensa/) cierra con las preguntas que el docente puede hacer sobre ese componente. Quien aprobó el paquete lo presenta en la defensa y en el ensayo | Todos | Ensayo del 07/12 con los cinco | Pendiente |

## 2. Paquetes, responsables y calendario

Cada paquete lo **aprueba** el integrante indicado, que es quien lo defiende.

| ID | Paquete | Ítems del backlog | Aprueba y defiende | Fecha | Estado |
|---|---|---|---|---|---|
| F-02a | Facturación en USD y `revenue_by_org_month` | B-01, B-02, B-03 | Stephanie | 28/11 | En revisión |
| F-02b | Soporte: `tickets_by_org_date` | B-04 | Tomas | 28/11 | Pendiente |
| F-02c | Producto: `genai_tokens_by_org_date` | B-05 | Agustín | 29/11 | Pendiente |
| F-03 | Consultas 3 a 5 en AstraDB, con capturas | B-06 | Tomas | 30/11 | Pendiente |
| F-07 | Integración: pipeline, idempotencia, modo demo y plan B | B-07, B-09 | Gianluca | 02/12 | Pendiente |
| F-06 | Pruebas de los marts nuevos y normalización de regiones y servicios | B-08, B-13 | Gianluca | 02/12 | Pendiente |
| F-07b | README validado desde un entorno limpio por otra persona | B-10 | Gianluca (ejecuta) | 03/12 | Pendiente |
| F-05 | Documentación final: arquitectura v3, catálogo, matriz requisito → evidencia | B-11, B-12 | Gianluca y Antonio | 04/12 | Pendiente |
| — | **Congelamiento de alcance** | | | **04/12** | |
| F-09 | Presentación, video y ensayo de la defensa | B-14, B-15, B-16 | Todos | 05/12 a 07/12 | Pendiente |

Las reglas de trabajo son las de la entrega 2 (plan de trabajo §2): una rama `f/<paquete>` por paquete, PR a
`final`, aprobación de otro integrante e integración de `final` a `main` el 07/12.

## 3. Riesgos de estos 8 días

| Riesgo | Mitigación |
|---|---|
| Los PR se acumulan sin revisar y se integra todo al final | Cada paquete se aprueba dentro de las 24 h siguientes a su entrega; si no, se marca en la tabla de §2 |
| AstraDB hiberna o falla en la demo | *Resume* el día anterior; plan B con salidas y capturas guardadas (F-07) |
| La presentación y el video quedan para el último día | El guion se arma en paralelo desde el 02/12 con lo que ya está hecho |
