# F-02a · Facturación en USD y `revenue_by_org_month`

**Aprueba y defiende:** Stephanie (Batch y calidad) · **Decisiones:** D-08, D-09, D-22 · **Evidencia:** `evidence/final/f02_revenue.json`

## Qué resuelve

La consigna pide un mart de revenue mensual por organización, en USD, con créditos, impuestos y "FX aplicado"
(§7.3), y una consulta de Cassandra que lo devuelva (§7.4, consulta 4). La facturación del dataset viene en tres
monedas, con errores **intencionales**: el docente lo confirmó en la entrega 1.

## Qué hay que saber explicar

1. **La conversión a USD (política B).**
   - A las facturas en ARS y EUR se les aplica la tasa informada.
   - A las facturas en USD se les aplica 1. Las 160 traen tasas entre 0,85 y 1,12, y una tasa de dólares a dólares distinta de 1 es un error del dato.
2. **Por qué no las otras dos políticas.**
   - La **A** aplicaría esas tasas erróneas a montos que ya están en dólares.
   - La **C** (no convertir nada) era la que sugería la evidencia de la entrega 1, porque los montos en ARS tienen la misma escala que los de USD. Pero no cumple "FX aplicado".
   - Las tres están medidas: A USD 164.184,90 · **B USD 164.293,06** · C USD 211.294,58.
3. **Qué se hace con los datos raros.** Nada se borra ni se cambia de signo:
   - créditos vacíos se toman como 0 (*corregido*, 137 facturas);
   - subtotales negativos (13) y impuestos con signo distinto (13) se conservan y se marcan (*marcado*);
   - organizaciones que cambian de moneda entre meses se marcan (50 organizaciones).

   Todo queda en el registro de calidad, con el dato original.
4. **Cómo se sabe que está bien.** El proceso concilia, y si algo no cierra, falla:
   - Bronze = Silver + rechazados;
   - cada regla = su bandera;
   - Gold = Silver al centavo en revenue, créditos e impuestos.

## Cómo revisar el PR (unos 20 minutos)

```bash
git fetch && git switch f/02a-revenue
python -m unittest tests.test_revenue -v       # 7 pruebas: política B, originales, signos, monedas, rechazos, conciliación
python scripts/run_revenue.py                  # al final imprime las tres políticas
```

Leer, en este orden:
1. El encabezado de `src/batch/silver_billing.py`: reglas y política en castellano.
2. `conform()`: cómo se calcula cada monto.
3. D-22 en `DECISIONS.md`.

Aprobar el PR si podés responder las preguntas de abajo sin mirar el código.

## Preguntas que puede hacer el docente

- ¿Por qué no usaron la tasa que viene en la factura para todas?
- Si los montos en ARS parecen ya estar en dólares, ¿por qué los convierten igual? ¿Qué harían si el negocio confirma que ya están en USD?
- ¿Qué significa un subtotal negativo? ¿Por qué no lo corrigieron?
- ¿Cómo saben que el revenue de Gold es igual al de Silver? ¿Y por qué usan decimal y no double?
- ¿Por qué el mart no está particionado, si los demás sí?
