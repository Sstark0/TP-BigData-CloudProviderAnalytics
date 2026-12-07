# Documentación

La documentación vigente es la de la **entrega final**, en [`final/`](final/). Las carpetas de las entregas 1 y 2 se
conservan sin cambios, con sus fechas, para mostrar cómo evolucionó el diseño.

## Entrega final (07/12/2026)

| Documento | Qué contiene |
|---|---|
| [`final/arquitectura_final.md`](final/arquitectura_final.md) | Arquitectura implementada v3.0: procesos, zonas y particiones, marts, modelo de serving, calidad, parámetros, reproducibilidad, limitaciones y deuda técnica |
| [`final/matriz_requisitos.md`](final/matriz_requisitos.md) | Cada requisito de la consigna con el componente que lo cumple y su evidencia |
| [`final/catalogo_datos.md`](final/catalogo_datos.md) | Diccionario de datos generado desde el código: 33 tablas y 448 columnas |
| [`final/gobierno.md`](final/gobierno.md) | Controles, clasificación, linaje, seguridad y observabilidad |
| [`final/evolucion_esquema.md`](final/evolucion_esquema.md) | Eventos v1 y v2, y qué hacer si llega una v3 |
| [`final/guion_demo.md`](final/guion_demo.md) | Guion de la demostración: etapas, tiempos del ensayo y quién narra cada una |
| [`final/plan_b_demo.md`](final/plan_b_demo.md) | Qué mostrar si fallan AstraDB, la conexión o la máquina |
| [`final/plan_correcciones.md`](final/plan_correcciones.md) y [`final/plan_trabajo.md`](final/plan_trabajo.md) | Correcciones de la devolución de la entrega 2, paquetes, aprobaciones y seguimiento |
| [`final/defensa/`](final/defensa/README.md) | Una guía por paquete, con lo que hay que saber explicar, y quién defiende cada uno |
| [`final/presentacion_ejecutiva.pdf`](final/presentacion_ejecutiva.pdf) | Presentación de la defensa |
| [`diagramas/arquitectura_final.svg`](diagramas/arquitectura_final.svg) | Diagrama de la arquitectura v3.0 (fuente: `arquitectura_final.mmd`) |

Las decisiones técnicas, de D-01 a D-28, están en [`DECISIONS.md`](../DECISIONS.md). La evidencia de cada paquete está en
[`evidence/final/`](../evidence/final/).

## Entrega 2 (16/11/2026)

Arquitectura v2.0 ([`entrega2/arquitectura_v2.md`](entrega2/arquitectura_v2.md) y diagramas `arquitectura_v2` y
`flujo_eventos_v2` en [`diagramas/`](diagramas/)), gobierno y catálogo preliminares, correcciones de la entrega 1,
plan de trabajo y backlog. Evidencia: [`evidence/entrega2/`](../evidence/entrega2/).

## Entrega 1 (05/10/2026)

Diseño integrado v1.1: [Markdown](entrega1/diseno_integrado.md), [PDF](entrega1/diseno_integrado.pdf) y
[Word editable](entrega1/diseno_integrado.docx), con el diagrama [fuente](entrega1/arquitectura.mmd) y
[render](entrega1/arquitectura.svg). Aportes originales: [caso y 5V](entrega1/01_caso_y_5v.md) e
[inventario de fuentes](entrega1/02_inventario_fuentes.md). En esa entrega el pipeline era una propuesta; lo que se
ejecutó está identificado en el [cierre](../evidence/entrega1/CIERRE.md) y en la
[verificación del 05/10](../evidence/entrega1/VERIFICACION_2026-10-05.md). La guía de entrega de esa instancia: [`entrega1/LEER_PRIMERO_ENTREGA1.txt`](entrega1/LEER_PRIMERO_ENTREGA1.txt).
