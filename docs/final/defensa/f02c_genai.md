# F-02c · Producto: `genai_tokens_by_org_date`

**Aprueba y defiende:** Agustín (Streaming) · **Decisión:** D-24 · **Evidencia:** `evidence/final/f02c_genai.json`

## Qué resuelve

La consigna pide el mart de Producto `genai_tokens_by_org_date` (grano `org_id, date`) con "tokens totales y costo
estimado cuando existan" (§7.3), y la consulta 5: "tokens GenAI y costo estimado por día, cuando existan" (§7.4).
Es la parte del proyecto que muestra la **evolución de esquema**, que es tu tema: `genai_tokens` solo aparece en los
eventos v2.

## Qué hay que saber explicar

1. **De dónde salen los datos.** Del Silver enriquecido de eventos, filtrando el servicio genai: 4.158 eventos de 27
   organizaciones. El mart tiene una fila por organización y día (1.131 filas).
2. **Qué significa "cuando existan".**
   - Los eventos v1 (03/07 al 17/07) no traen tokens. Esos 283 días quedan en el mart con su costo y `genai_tokens` en **NULL**.
   - NULL quiere decir "no se midió", no "se consumió 0".
   - Un 0 en un evento v2 sí es una medición: hay dos, y quedan como 0.
   - `token_events` y `tokens_coverage` dicen cuántos eventos del día traen tokens.
3. **Qué es el "costo estimado".**
   - Es el costo de uso del servicio genai ese día: la suma del costo de sus eventos, con el mismo criterio que el mart FinOps. Incluye los costos negativos marcados en Silver, que se cuentan aparte.
   - Es "estimado" porque sale de los eventos de uso, no de la factura.
   - No se calcula tokens × precio, porque no hay tarifa: el costo por mil tokens de un evento va de −65 a 3.226 USD.
4. **Cómo se sabe que está bien.** Se concilia contra Silver (eventos, tokens y costo) y contra las filas genai del mart FinOps (filas, tokens y costo). Si los dos marts no dan lo mismo, el proceso falla. Hay una prueba que lo verifica.
5. **Las cifras.**
   - Del 18/07 al 31/08: 2.558.359 tokens y USD 22.149,90.
   - En todo el período, el costo genai fue de USD 29.544,43, de los cuales USD 7.394,53 son de días sin tokens medidos.

## Cómo revisar el PR (unos 15 minutos)

```bash
git fetch && git switch f/02c-genai
python -m unittest tests.test_genai -v      # 6 pruebas: grano, NULL vs 0, costos negativos, conciliación, falla
python scripts/run_genai.py                 # imprime filas, tokens, costo y días sin tokens medidos
```

Leer, en este orden:
1. El encabezado de `src/gold/genai.py`.
2. `genai_tokens_by_org_date()`: cómo se calcula cada columna.
3. D-24 en `DECISIONS.md`.
4. `cobertura_por_version_de_esquema` en la evidencia.

Aprobar el PR si podés responder las preguntas de abajo sin mirar el código.

## Preguntas que puede hacer el docente

- ¿Por qué hay filas con `genai_tokens` vacío? ¿No sería más simple poner 0?
- ¿Cómo calcularon el costo estimado? ¿Por qué no multiplicaron los tokens por un precio?
- ¿Qué pasa con este mart si mañana llegan eventos v3 con otro campo?
- ¿Cómo saben que los tokens de este mart y los del mart FinOps son los mismos?
- Si `sum()` de Spark ignora los nulos, ¿cómo distinguen un día sin medición de un día con 0 tokens?
