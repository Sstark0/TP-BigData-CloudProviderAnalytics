# F-06 · Pruebas de los marts nuevos y normalización de servicios y regiones

**Aprueba y defiende:** Stephanie (Batch y calidad) · **Decisión:** D-26 · **Evidencia:** `tests/`,
`evidence/final/f06_normalizacion.json`

## Qué resuelve

Dos pendientes de la lista de la entrega final:
- **B-08, "una prueba por regla y por cálculo de cada mart".** Las tablas nuevas de la final son la facturación, los tickets, GenAI y las vistas de las consultas 3 a 5. Cada regla de calidad y cada columna de esas tablas tiene que estar verificada por una prueba.
- **B-13, normalización de regiones y servicios.** La consigna la pide en Silver (§4.4). Hay que mostrar cuántos valores distintos hay y el mapeo, si aparece alguna variante.

## Qué hay que saber explicar

1. **La prueba de las pruebas** (`tests/test_coverage_final.py`). No mira datos: lee los archivos de pruebas. Hace dos verificaciones:
   - cada regla de calidad de facturación y de tickets aparece dentro de un `self.assert...`;
   - cada columna de negocio de las ocho tablas nuevas también aparece dentro de un `self.assert...`.

   Las columnas no salen de una lista escrita a mano: la prueba ejecuta las funciones reales sobre tablas vacías y lee las columnas que producen. Si mañana alguien agrega una columna a un mart y no la prueba, esta prueba falla.

   Al hacerla funcionar aparecieron 41 columnas sin verificar, entre ellas los montos originales de cada factura, `subtotal_usd` y `taxes_usd`, y `csat_open_responses`. Ahora todas tienen su prueba.
2. **Pruebas nuevas que cambian algo, no solo cobertura:**
   - **Conversión por componente:** cada monto (subtotal, créditos, impuestos) se convierte por separado, y revenue = subtotal − créditos + impuestos también en USD.
   - **Las tres políticas de FX con números chicos:** A 222,00, B 233,10, C 222,00. Así se puede explicar D-08 con un ejemplo.
   - **Orden de las reglas:** si una fila rompe dos reglas, se registra la primera de la lista.
   - **SLA sin dato:** un ticket sin `sla_breached` no cuenta en la tasa (1 de 1, no 1 de 2).
3. **Normalización.**
   - `code()` pasa el valor a minúsculas y le quita los espacios de los extremos.
   - Se aplica en Silver a `service` y `region` de eventos (batch y stream) y de recursos, y a `hq_region` de organizaciones.
   - Bronze queda como llegó.
4. **Qué se midió.**
   - Eventos: 43.200, con 6 servicios y 7 regiones.
   - Recursos: 400, con los mismos valores.
   - Organizaciones: 80, con 7 regiones.
   - 0 variantes y 0 valores fuera del dominio.
   - Cada evento tiene el mismo servicio y la misma región que su recurso.

   Por eso no hay tabla de mapeo: no hay nada que mapear.
5. **Por qué igual se normaliza y se verifica.** Una variante no rompe nada, pero parte una categoría en dos y los totales por servicio quedan mal sin que nadie lo note.
   - La etapa `normalization` del pipeline corre en cada ejecución. Si aparece un valor fuera del dominio, frena antes de Gold.
   - Hay una prueba que le pasa "Compute " y "us-east-1" y verifica que los detecta.

## Cómo revisar el PR (unos 30 minutos)

```bash
git fetch && git switch f/06-normalizacion
python -m unittest tests.test_coverage_final tests.test_normalization -v
python -m unittest tests.test_revenue tests.test_support tests.test_genai tests.test_serving_views -v
python scripts/check_normalization.py        # 5 columnas, 0 variantes, 0 fuera del dominio, "ok"
```

Para ver que la prueba de cobertura funciona, borrá una aserción de `tests/test_support.py`: por ejemplo, la línea
que verifica `csat_open_responses`. Corré `python -m unittest tests.test_coverage_final` y vas a ver el fallo con el
nombre de la columna. Después restaurá el archivo con `git checkout tests/test_support.py`.

Leer, en este orden:
1. `src/common/normalize.py`.
2. El encabezado de `scripts/check_normalization.py`.
3. D-26 en `DECISIONS.md`.
4. `resumen` y `eventos_contra_recursos` en la evidencia.

Aprobar el PR si podés responder las preguntas de abajo sin mirar el código.

## Preguntas que puede hacer el docente

- ¿Dónde normalizan los servicios y las regiones? ¿Por qué en Silver y no en Bronze?
- ¿Encontraron variantes? ¿Cómo lo saben?
- ¿Qué pasa si mañana llega "us-east-1"?
- ¿Cómo saben que cada regla de calidad tiene una prueba?
- ¿Qué pasa si un ticket rompe dos reglas a la vez?
- ¿Cuántas pruebas tiene el proyecto y qué cubren? (117: ingesta, streaming, Silver, Gold, serving, pipeline y las de la final.)
