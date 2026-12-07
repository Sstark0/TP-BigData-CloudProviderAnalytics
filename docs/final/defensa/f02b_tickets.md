# F-02b · Soporte: `support_tickets` en Silver y `tickets_by_org_date`

**Aprueba y defiende:** Tomas (Gold y serving) · **Decisión:** D-23 · **Evidencia:** `evidence/final/f02b_tickets.json`

## Qué resuelve

La consigna pide el mart de Soporte `tickets_by_org_date` con grano `org_id, date, severity` y "conteos, SLA breach
rate y CSAT promedio" (§7.3). También pide la consulta 3: "evolución de tickets críticos y tasa de SLA breach por
día durante los últimos 30 días" (§7.4). Hasta ahora los tickets llegaban a Bronze y no pasaban de ahí.

## Qué hay que saber explicar

1. **El grano y la fecha.**
   - Una fila por organización, día y severidad: 984 filas para 1.000 tickets.
   - La fecha es la de **creación** (`ticket_date`). La consulta 3 sigue cuántos tickets se abren por día.
   - Los 240 tickets abiertos no tienen fecha de resolución y quedarían afuera.
2. **El CSAT con errores.** La escala es de 1 a 5, pero hay 11 ceros, 28 seises y un 7.
   - Esos 40 valores se excluyen del promedio (*corregido*). El valor original queda en `csat_original` y en el registro de calidad.
   - Comparación: promedio tal cual 3,30; **solo válidos 3,24**.
3. **CSAT en tickets abiertos.** Hay 172.
   - Se conservan y cuentan en el promedio (*marcado*). Pueden ser encuestas intermedias, y no hay evidencia de que sean erróneos.
   - Excluirlos tiraría 1 de cada 4 respuestas.
   - El mart informa cuántos hay en cada fila (`csat_open_responses`).
4. **Las métricas.**
   - `sla_breach_rate` = incumplidos / tickets.
   - `csat_avg` va siempre con su base `csat_responses`: un promedio de 1 respuesta no vale lo mismo que uno de 20.
   - `avg_resolution_days` solo cuenta los resueltos.
5. **Cómo se sabe que está bien.** Si algo no cierra, el proceso falla. Se concilia:
   - Bronze = Silver + rechazados;
   - cada regla = su bandera;
   - tickets, SLA incumplidos y respuestas de CSAT de Gold = Silver;
   - una fila por clave.
6. **Lo que viene en F-03 (también tuyo).** La evidencia trae los 30 días de la consulta 3 calculados desde el mart: 246 tickets, 17 críticos y 30 con SLA incumplido. Es la referencia para comprobar que Cassandra devuelve lo mismo.

## Cómo revisar el PR (unos 20 minutos)

```bash
git fetch && git switch f/02b-tickets
python -m unittest tests.test_support -v       # 5 pruebas: rechazos, CSAT fuera de escala, abiertos, métricas, conciliación
python scripts/run_support.py                  # imprime cuántas veces aplicó cada regla
```

Leer, en este orden:
1. El encabezado de `src/batch/silver_tickets.py`: las reglas en castellano.
2. `tickets_by_org_date()` en `src/gold/support.py`: cómo se calcula cada métrica.
3. D-23 en `DECISIONS.md`.
4. `consulta3_referencia_ultimos_30_dias` en la evidencia.

Aprobar el PR si podés responder las preguntas de abajo sin mirar el código.

## Preguntas que puede hacer el docente

- ¿Por qué la fecha del mart es la de creación y no la de resolución?
- ¿Qué hicieron con un CSAT de 0 o de 6? ¿Por qué no lo llevaron a 1 o a 5?
- ¿Tiene sentido un CSAT en un ticket que no se resolvió? ¿Por qué lo dejaron en el promedio?
- Si una fila tiene `csat_avg` 5 con una sola respuesta, ¿cómo lo ve el usuario del mart?
- ¿Cómo se calcula la tasa de SLA de un día para todas las organizaciones? ¿Se pueden promediar las tasas de cada fila? (No: se suman incumplidos y tickets, y se divide.)
- ¿Por qué el mart no está particionado?
