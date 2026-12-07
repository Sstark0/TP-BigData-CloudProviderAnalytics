# Evolución de esquema de los eventos: v1 y v2

**Entrega:** final · **Paquete:** F-05 (B-12) · **Decisiones:** D-05, D-12, D-24

La consigna pide "compatibilidad v1/v2" en Silver (§4) y la evolución de esquema documentada (§7.2). El dataset
avisa que el esquema de los eventos cambia alrededor del 18/07/2025. Este documento reúne cómo se trata ese cambio en
cada capa y dónde se verifica.

## 1. Qué cambia

| | v1 | v2 |
|---|---|---|
| `schema_version` | 1 | 2 |
| Período (fecha del evento) | 03/07 al 17/07/2025 (15 días) | 18/07 al 31/08/2025 (45 días) |
| Eventos en Silver | 10.800 | 32.400 |
| `carbon_kg` | no existe | en los 32.400 eventos |
| `genai_tokens` | no existe | en los 3.132 eventos del servicio genai |
| Resto de los campos | iguales | iguales |

Ningún evento queda sin versión, y no hay eventos v1 con campos de v2. Medido sobre `silver/usage_events` del lago
completo.

## 2. Cómo se trata en cada capa

| Capa | Tratamiento | Por qué | Dónde |
|---|---|---|---|
| **Landing → Bronze (S1)** | Un único esquema explícito, superconjunto de v1 y v2 (`EVENTS_RAW_SCHEMA`). Los campos de v2 se leen como texto y se tipan después (`carbon_kg` a `double`, `genai_tokens` a `long`). En un evento v1, esos campos quedan en NULL | Un solo stream para las dos versiones, sin inferir el esquema. Leer como texto evita que un valor mal escrito se convierta en NULL en silencio: si está presente y no es numérico, va a quarantine (`cast_error`) | `src/common/schemas.py`, `src/streaming/bronze_events.py`, D-05, D-12 |
| **Silver de eventos (B2)** | Una sola tabla con `schema_version`, `carbon_kg` y `genai_tokens`. Las reglas de calidad son las mismas para las dos versiones | Las dos versiones describen el mismo hecho; separarlas obligaría a unirlas en cada consumo | `src/batch/silver_events.py` |
| **Features diarias (B3b)** | `genai_tokens` y `carbon_kg` se suman, y quedan en NULL si ese día no hubo ningún evento v2. `carbon_coverage` = eventos con `carbon_kg` / eventos del día | La suma de "no medido" no es 0. La cobertura dice cuán completo es el dato de cada día | `src/batch/silver_features.py`, D-14 |
| **Gold FinOps (G1)** | Igual que las features, por organización, día y servicio, con `carbon_coverage` | Mismo criterio en todas las capas | `src/gold/finops.py`, D-16 |
| **Gold Producto (G6)** | `genai_tokens` en NULL los 283 días de organización sin medición, con `token_events` y `tokens_coverage`. El costo de esos días sí está | "Cuando existan" (§7.3): el costo existe en v1, los tokens no. Un 0 afirmaría un consumo que nadie midió | `src/gold/genai.py`, D-24 |
| **Serving (consulta 5)** | Los 15 días v1 se devuelven con `genai_tokens` en NULL y `tokens_coverage` 0 | El consumidor ve la diferencia entre "sin medición" y "cero" | `cql/02_queries.cql`, capturas `f03_q5_1.png` y `f03_q5_2.png` |

## 3. Cómo se verifica

| Qué | Prueba o evidencia |
|---|---|
| Un evento v1 llega a Bronze con los campos de v2 en NULL, y uno v2 con sus valores tipados | `tests/test_bronze_streaming.py`: `test_v1_events_get_the_v2_fields_as_null` |
| Un `genai_tokens` no numérico va a quarantine (`cast_error`) y no se pierde | `tests/test_bronze_streaming.py`: `test_a_v2_field_that_is_not_numeric_goes_to_quarantine` |
| Los días v1 tienen tokens NULL y un 0 informado en v2 queda como 0 | `tests/test_genai.py`: `test_days_without_measured_tokens_keep_null_not_zero`, `test_zero_tokens_is_a_measurement` |
| La suma del total por día mantiene NULL cuando ninguna organización midió | `tests/test_serving_views.py`: `test_genai_tokens_stay_null_when_nobody_measured_them` |
| Cobertura por versión en el lago real | `evidence/final/f02c_genai.json` (`cobertura_por_version_de_esquema`) |
| La consulta 5 en Cassandra muestra los días sin medición | `evidence/final/capturas/f03_q5_2.png` |

## 4. Si llegara una versión 3

El esquema explícito tiene un costo: un campo que no está en `EVENTS_RAW_SCHEMA` se ignora al leer. No falla y no
va a quarantine. Ese comportamiento es deliberado, porque no se infiere el esquema, pero un campo nuevo pasaría
inadvertido. El procedimiento para incorporarlo:

1. Agregar el campo a `EVENTS_RAW_SCHEMA` como texto, y su tipo en `NUMERIC` de `bronze_events.py` si es numérico.
2. Agregarlo a `SILVER_COLUMNS` y, si se agrega a un mart, con el mismo criterio de NULL y cobertura que `carbon_kg`.
3. Describirlo en `src/common/catalog.py`. `build_catalog.py` falla si una columna real no tiene descripción.
4. Agregar una prueba con un evento de la versión nueva. `tests/test_coverage_final.py` falla si una columna de los marts de la final no aparece en ninguna aserción.

La detección automática de campos desconocidos (por ejemplo, comparar las claves de cada JSON con el esquema) no
está implementada y figura como próximo paso.
