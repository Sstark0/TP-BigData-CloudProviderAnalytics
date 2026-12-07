# F-05 · Documentación final

**Aprueba y defiende:** Gianluca (Plataforma y gobierno) · **Pendientes que cierra:** B-11, B-12

## Qué resuelve

La consigna pide como artefacto una documentación técnica con arquitectura final, diccionario de datos, modelo de
serving, calidad, gobierno, linaje, decisiones y limitaciones (§7.5). También pide que la arquitectura coincida con
el producto real (§7.6) y que haya trazabilidad entre requisitos, datos, procesos y salidas (§7.2). Hasta ahora, la
documentación vigente era la de la entrega 2, con 2 consultas y sin los marts de la final.

| Documento | Qué tiene |
|---|---|
| `docs/final/arquitectura_final.md` y `docs/diagramas/arquitectura_final.*` | Arquitectura v3.0. Secciones: 1 procesos, 2 cambios respecto de v2.0, 3 particiones, 4 marts contra la consigna, 5 modelo de serving, 6 calidad, 7 parámetros, 8 reproducibilidad, 9 limitaciones y próximos pasos |
| `docs/final/matriz_requisitos.md` | Cada requisito de la consigna (§7.2, §4, §7.3 a §7.6) con su código, su evidencia y su decisión |
| `docs/final/evolucion_esquema.md` | Eventos v1 y v2: qué cambia, cómo se trata en cada capa, qué pruebas lo verifican y qué hacer con una v3 |
| `docs/final/gobierno.md` | Gobierno v2.0: el de la entrega 2 más facturación, soporte, GenAI, normalización, serving de 5 tablas y orden de llegada |
| `docs/final/catalogo_datos.md` | Generado: 33 tablas y 448 columnas, todas descritas |

## Qué hay que saber explicar

1. **"Sin nada aspiracional".**
   - Cada caja del diagrama es un proceso que corre en `run_pipeline.py` y tiene su evidencia.
   - Lo que no se hizo no está en el diagrama: está en la sección 9 de la arquitectura, como limitación con su impacto y su próximo paso.
2. **La matriz.** Sirve para responder "¿dónde está X?" con un archivo concreto, no con una explicación. Por ejemplo:
   - "¿Dónde demuestran la idempotencia?" `f_idempotency.json`, 37 de 37 métricas iguales.
   - "¿Dónde está la captura de la consulta 3?" `f03_q3.png`.
3. **El catálogo no se escribe a mano.**
   - `build_catalog.py` cruza las descripciones de `src/common/catalog.py` con el lago real.
   - Si una columna no tiene descripción, falla. Por eso no puede quedar desactualizado sin que se note.
4. **Evolución de esquema.**
   - Un solo esquema, superconjunto de v1 y v2.
   - Los campos nuevos quedan en NULL en v1, y nunca en 0.
   - La cobertura dice qué parte de cada día está medida.
   - La limitación: un campo de una v3 se ignoraría sin avisar, y está documentado cómo incorporarlo.
5. **Limitaciones** (sección 9). El docente pide explicarlas en la defensa (§7.1):
   - ejecución local;
   - latencia sin medir;
   - orden de llegada simulado;
   - sin tarifa de GenAI;
   - FX por supuesto;
   - sin alertas;
   - token con permiso de escritura;
   - anomalías sin etiquetas reales.

## Cómo revisar el PR (unos 40 minutos)

```bash
git fetch && git switch f/05-documentacion
python -m unittest tests.test_bronze_streaming -v     # incluye las 2 pruebas nuevas de v1/v2
python scripts/build_catalog.py                       # 33 tablas · 448 columnas · sin descripción: 0
```

Leer la arquitectura y la matriz con el repositorio al lado. Elegí cinco filas de la matriz al azar y abrí el archivo
de evidencia que citan: tiene que existir y decir lo que la fila afirma. Si algo no coincide, dejalo como comentario
en el PR.

## Preguntas que puede hacer el docente

- ¿Qué hay en el diagrama que todavía no funcione? (Nada: ver sección 9.)
- ¿Cómo sé que el diccionario de datos está al día?
- ¿Qué pasa con los eventos anteriores al 18/07 en el mart de GenAI?
- ¿Cuáles son las principales limitaciones y qué harían después?
- Muéstrenme la evidencia de que la re-ejecución no duplica.
