# TP-BigData-CloudProviderAnalytics

Proyecto integrador · **Big Data (72.80) · ITBA · 2.º cuatrimestre 2026** · Prof. Diego Mosquera

Pipeline de datos para un proveedor de nube. Ingesta datos en batch y en streaming, los procesa con PySpark en un
Data Lake en Parquet (Landing → Bronze → Silver → Gold) y publica marts para **FinOps, Soporte y Producto/Usage**
en Cassandra/AstraDB.

**Entrega final:** [presentación ejecutiva](docs/final/presentacion_ejecutiva.pdf) · [video explicativo](https://drive.google.com/file/d/1LWCN4W_zvZjKgH_La3m-JJNqOHvvLyDQ/view?usp=sharing) · [guía para revisar la entrega](LEER_PRIMERO_ENTREGA.txt)

## Integrantes

- Stephanie Amairany Castillo Avendaño
- Gianluca Giannine Lizarraga
- Agustín Ezequiel Pagani
- Tomas Lautaro Reymundo
- Antonio Uriel Serrano Jaimes

## Estado

| Instancia | Foco | Estado |
|---|---|---|
| Entrega 1 · 05/10/2026 | Diseño y fundación de datos | Entregada (diseño v1.1 y exploración) |
| Entrega 2 · 16/11/2026 18:30 | Implementación técnica end-to-end mínima | Entregada: pipeline completo de Landing a AstraDB |
| Final · 07/12/2026 21:30 | MVP integrado y defensa | MVP integrado de punta a punta: cinco marts de Gold, cinco consultas en AstraDB, modo demo y defensa con los cinco integrantes |

Correcciones de la entrega 1 y plan de la entrega 2: [`docs/entrega2/`](docs/entrega2/). Correcciones de la entrega 2
y plan de la final: [`docs/final/`](docs/final/).

## Arquitectura implementada

![Arquitectura implementada v3.0](docs/diagramas/arquitectura_final.png)

El detalle está en [`docs/final/arquitectura_final.md`](docs/final/arquitectura_final.md):
- procesos y etapas;
- cambios respecto de la entrega 2;
- particiones y archivos;
- correspondencia de los marts con la consigna;
- modelo de serving de las cinco consultas;
- calidad;
- limitaciones y próximos pasos.

Para saber dónde se demuestra cada requisito de la consigna, ver
[`docs/final/matriz_requisitos.md`](docs/final/matriz_requisitos.md).

## Limitaciones

Lo que este MVP no resuelve, con su impacto y su próximo paso, está en
[`arquitectura_final.md` §9](docs/final/arquitectura_final.md#9-limitaciones-y-próximos-pasos). En resumen:
- **Escala:** corre en una sola máquina (`local[*]`), probado con 43.200 eventos. El código no depende del modo local.
- **Latencia:** no se midió la latencia de punta a punta; el orden de llegada de los eventos es simulado (D-28).
- **Supuestos de datos:** el costo de GenAI es estimado (no hay tarifa) y el revenue en USD depende de la política B de tipo de cambio (D-08).
- **Operación:** no hay alertas automáticas y el token de AstraDB tiene permiso de escritura.
- **Deuda técnica:** cada corrida recalcula Silver y Gold completos; las anomalías están en Gold pero no se sirven en Cassandra; un campo nuevo de una versión 3 de los eventos se ignoraría sin aviso ([`evolucion_esquema.md` §4](docs/final/evolucion_esquema.md#4-si-llegara-una-versión-3)).

## Quickstart

Lo probamos en **Linux o WSL2 (Ubuntu) con Python 3.11 y Java 17**. En Windows conviene usar WSL2: sin
`winutils.exe` Spark no escribe Parquet, y los workers de Python pueden terminar llamando al alias de Microsoft Store.

### 1. Preparar el entorno (una sola vez)

En Windows, primero instalá WSL2 desde PowerShell como administrador (`wsl --install -d Ubuntu`), reiniciá y
abrí la terminal de Ubuntu. Después, en Linux o en Ubuntu:

```bash
sudo apt update && sudo apt install -y openjdk-17-jdk software-properties-common git unzip
sudo add-apt-repository -y ppa:deadsnakes/ppa && sudo apt install -y python3.11 python3.11-venv
mkdir -p ~/projects && cd ~/projects        # en WSL: dentro de Linux, no en /mnt/c (es mucho más lento)
git clone https://github.com/Sstark0/TP-BigData-CloudProviderAnalytics.git
cd TP-BigData-CloudProviderAnalytics
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

Para editar con VS Code desde WSL, ejecutá `code .` en la carpeta del repo (requiere la extensión *WSL*).

### 2. Copiar el dataset

El dataset no se versiona (ver [`data/README.md`](data/README.md)). Copiá el contenido de su `datalake/landing/`
dentro de `datalake/landing/` del repo. Desde WSL, si el ZIP se descomprimió en Descargas:

```bash
cp -r "/mnt/c/Users/<usuario>/Downloads/<dataset>/datalake/landing/." datalake/landing/
ls datalake/landing/                         # 7 CSV y la carpeta usage_events_stream/ (120 JSONL)
```

### 3. Ejecutar las pruebas y el pipeline completo

```bash
source .venv/bin/activate
python scripts/run_pipeline.py --clean --tests --operador "Tu nombre"
```

- **Duración:** unos 15 minutos: 3 de pruebas, 7 de construcción del lago y 6 de carga en AstraDB.
- **Qué hace:** corre las pruebas, vacía las zonas derivadas y ejecuta las 14 etapas en orden. Si una etapa falla, se corta ahí. Las etapas son:
  - control de Landing;
  - Bronze batch y Bronze streaming;
  - Silver de eventos, enriquecimiento, reporte de calidad y normalización;
  - Gold FinOps, facturación, soporte, GenAI, vistas de serving y anomalías;
  - AstraDB.
- **Registro:** `evidence/final/f_pipeline_run.json` guarda quién lo corrió, el entorno, las pruebas y los conteos de cada etapa. La salida completa queda en `datalake/_runs/pipeline/<run_id>/`.
- **AstraDB:** si no hay credenciales, esa etapa se saltea (y queda registrado) y el resto corre igual. Ver el paso 4.

### 4. AstraDB (etapa de serving)

1. En [astra.datastax.com](https://astra.datastax.com), creá una base **Serverless (non-vector)** con el keyspace `cloud_analytics`.
2. Generá un token (pestaña *Overview*, *Generate Token*) y descargá el *Secure Connect Bundle*. Pasos detallados en D-17.
3. Guardá las credenciales **fuera del repo** (el repo es público):

```bash
mkdir -p ~/.astra && chmod 700 ~/.astra
cp /mnt/c/Users/<usuario>/Downloads/secure-connect-*.zip ~/.astra/
cat > ~/.astra/astra.env <<'EOF'
export ASTRA_DB_KEYSPACE=cloud_analytics
export ASTRA_DB_REGION=<región>
export ASTRA_DB_APPLICATION_TOKEN=<token AstraCS:...>
export ASTRA_SECURE_BUNDLE_PATH=$HOME/.astra/<archivo secure-connect>.zip
EOF
chmod 600 ~/.astra/astra.env
set -a; source ~/.astra/astra.env; set +a          # en cada terminal nueva
python scripts/run_pipeline.py --desde serving_astra
```

Las bases del plan Free **hibernan** después de 48 h sin uso: antes de una demo, entrá al portal y hacé clic en *Resume*.
Las cinco consultas para el CQL Console están en [`cql/02_queries.cql`](cql/02_queries.cql).

### Salida esperada

| Capa | Resultado |
|---|---|
| Landing | 7 CSV (4.112 filas) y 120 JSONL (43.200 eventos) |
| Bronze | 4.112 filas y 43.200 eventos, sin rechazos estructurales |
| Silver | 43.200 eventos únicos. Unos 1.430 llegan a tiempo por el stream y el resto son tardíos recuperados; el número exacto depende del orden de llegada de los archivos en cada equipo (D-28). 2.038 unidades inferidas y 211 costos negativos marcados. 240 facturas y 1.000 tickets, sin rechazos |
| Normalización | 6 servicios y 7 regiones; 0 variantes y 0 valores fuera del dominio |
| Features | 4.580 filas organización × día; costo total USD 147.433,98 |
| Gold FinOps | 11.050 filas organización × día × servicio (huella de contenido `144780998816`) y 15.599 filas de ranking |
| Gold final | Revenue: 240 filas, USD 164.293,06. Soporte: 984 filas. GenAI: 1.131 filas, 2.558.359 tokens. Vistas de las consultas 3 a 5: 1.059, 243 y 1.191 filas |
| Anomalías | 222 spikes (34 de 34 spikes conocidos) y 208 días con costos negativos |
| AstraDB | 5 tablas iguales a Gold (11.050, 15.599, 1.059, 243 y 1.191 filas); 5 consultas iguales a Spark |

### Etapas sueltas y opciones

También se puede correr cada script de `scripts/` por separado, en este orden: `check_common.py`, `run_bronze_batch.py`,
`run_bronze_streaming.py`, `run_silver_events.py`, `run_silver_enrichment.py`, `report_quality.py`,
`check_normalization.py`, `run_gold_finops.py`, `run_revenue.py`, `run_support.py`, `run_genai.py`,
`run_serving_views.py`, `run_cost_anomalies.py` y `run_serving_astra.py`. Cada uno usa lo que dejó el anterior, así que
si cambia una capa hay que volver a correr las siguientes. Para eso está `run_pipeline.py --desde <etapa>`.

| Opción de `run_pipeline.py` | Efecto |
|---|---|
| `--tests` | Corre las pruebas antes; si fallan, no ejecuta el pipeline |
| `--clean` | Vacía `bronze/`, `silver/`, `gold/`, `quarantine/` y `_checkpoints/`. Nunca toca `landing/` ni `_runs/` |
| `--desde` / `--hasta` | Ejecuta solo un tramo de etapas |
| `--sin-serving` | Omite la carga en AstraDB |
| `--muestra` | Modo demo: corre sobre `data/sample/` en un lago aparte (`datalake/_muestra/`) y nunca carga AstraDB. Ver abajo |
| `--operador` | Quién ejecuta, para el registro |
| `--evidencia` | Nombre del registro en `evidence/final/` (por defecto `f_pipeline_run.json`, o `f_pipeline_muestra.json` con `--muestra`) |
| `--actualizar-evidencias` | Cada etapa reescribe su evidencia en `evidence/`; por defecto va a `_runs/pipeline/<run_id>/evidence/` |

### Modo demo y plan B

```bash
python scripts/run_pipeline.py --muestra --clean      # unos 5 minutos, sin tocar el lago completo
python scripts/run_queries_offline.py                  # las cinco consultas sin AstraDB, comparadas con Cassandra
```

El modo demo usa la muestra de `data/sample/` (20 filas por CSV y un archivo de eventos). Nunca carga AstraDB, porque
la carga reemplazaría en Cassandra los datos completos por los de la muestra. Qué mostrar si falla AstraDB, la conexión
o la máquina está en [`docs/final/plan_b_demo.md`](docs/final/plan_b_demo.md); el guion de la demo, con los tiempos de
cada etapa, en [`docs/final/guion_demo.md`](docs/final/guion_demo.md).

### Limpieza y reinicio

- **Reconstruir el lago desde cero:** `python scripts/run_pipeline.py --clean`. Landing es inmutable y nunca se borra.
- **Re-ejecutar sin limpiar:** no duplica nada. El streaming sigue desde su checkpoint, Silver y Gold se recalculan completos y AstraDB reescribe por clave y borra lo que ya no está en Gold (D-13, D-16, D-17).

### Problemas frecuentes

| Síntoma | Causa y solución |
|---|---|
| `WARN Utils: Your hostname ... resolves to a loopback address` | Aviso de Spark sin efecto. Para ocultarlo: `export SPARK_LOCAL_IP=127.0.0.1` |
| En las pruebas aparece `ERROR ... fallo simulado` | Es intencional: una prueba verifica que el registro guarde los errores. Lo que cuenta es el `OK` final |
| `Falta X: ejecutá antes scripts/...` | Una etapa necesita la salida de la anterior: usá `run_pipeline.py --desde <esa etapa>` |
| `Faltan variables de entorno: ASTRA_...` | Falta `set -a; source ~/.astra/astra.env; set +a` en esa terminal |
| Timeout o `NoHostAvailable` contra AstraDB | La base hiberna: *Resume* en el portal y esperar a que diga *Active* |
| Otro número de eventos "a tiempo" en Silver (no 1.428) | Depende del orden en que quedaron las fechas de los archivos de eventos al copiarlos (D-28); el control de Landing lo registra. Los demás totales tienen que coincidir |
| En Windows: `Python worker failed to connect back` o falta `winutils.exe` | Usar WSL2 (paso 1) |


## Estructura del repositorio

```
.
├── README.md              ← este archivo
├── DECISIONS.md           ← decisiones técnicas (D-01 … D-28), alternativas y trade-offs
├── requirements.txt       ← dependencias de Python (Python 3.11)
├── config/                ← configuración de ejemplo (.env.example), sin credenciales
├── cql/                   ← esquema y consultas de Cassandra/AstraDB
├── data/                  ← cómo obtener el dataset + muestra chica versionada (data/sample/, la del modo demo)
├── datalake/              ← zonas del lago; los datos NO se versionan
│   ├── landing/           ←   datos originales, inmutables
│   ├── bronze/ silver/ gold/ quarantine/ _checkpoints/ _runs/
│   └── _muestra/          ←   lago aparte del modo demo (--muestra)
├── docs/                  ← diseño (entrega 1), entrega 2, entrega final (arquitectura, catálogo, gobierno, defensa) y diagramas
├── notebooks/             ← exploración (01_exploracion_fuentes.ipynb)
├── scripts/               ← un script por etapa, run_pipeline.py, idempotencia, catálogo, linaje y plan B
├── src/
│   ├── common/            ←   rutas, sesión Spark, esquemas, lectura, normalización, huellas, catálogo y registro de ejecuciones
│   ├── batch/             ←   Bronze batch y Silver de eventos, maestros, facturación, tickets y features
│   ├── streaming/         ←   S1 (Landing → Bronze) y S2 (Bronze → Silver con watermark)
│   ├── gold/              ←   marts FinOps, facturación, soporte, GenAI, vistas de serving y anomalías
│   └── serving/           ←   carga y consultas en Cassandra/AstraDB
├── tests/                 ← pruebas automáticas (python -m unittest discover -s tests)
├── infra/                 ← entorno de ejecución: Linux/WSL2, sin contenedores (ver D-01)
└── evidence/              ← resultados de ejecución por entrega (entrega1/, entrega2/, final/)
```

## Entrega 1 · 05/10/2026

Diseño integrado v1.1: [Markdown](docs/entrega1/diseno_integrado.md) y [PDF](docs/entrega1/diseno_integrado.pdf) y [Word editable](docs/entrega1/diseno_integrado.docx).
Matriz: [Markdown](docs/entrega1/matriz_requisitos.md). Plan: [Markdown](docs/entrega1/plan_inicial.md).
Verificación y cierre: [cambios y validación](evidence/entrega1/VERIFICACION_2026-10-05.md) y [cierre](evidence/entrega1/CIERRE.md).

La entrega 1 era de diseño: la arquitectura era una propuesta y todavía no había pipeline, streaming ni Cassandra.
La evidencia de esa etapa se conserva con sus fechas.

## Exploración de datos (entrega 1)

El notebook de la entrega 1 se puede volver a ejecutar en el mismo entorno del Quickstart.

**Google Colab queda fuera de alcance** (PF-03, D-01). La consigna pide Colab o un entorno equivalente validado, y el
equivalente validado es Linux o WSL2 con Python 3.11 y Java 17: ahí corrieron el pipeline completo, las pruebas, la
idempotencia y el modo demo. El notebook conserva la celda de preparación para Drive, pero nunca se probó en Colab.

Requisitos: **Python 3.11** (evitar Python 3.14 con Spark 3.5), **Java 17** (Spark corre sobre Java; no se instala con pip) y PySpark 3.5.x.
```bash
git clone https://github.com/Sstark0/TP-BigData-CloudProviderAnalytics.git
cd TP-BigData-CloudProviderAnalytics
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
# Copiar el dataset dentro de datalake/landing/ (ver data/README.md)
python -m ipykernel install --user --name python3
python scripts/run_exploration.py
# Alternativa interactiva: jupyter notebook notebooks/01_exploracion_fuentes.ipynb
```

Si el dataset está fuera del repo, exportar `LANDING_PATH=/ruta/absoluta/datalake/landing` antes de ejecutar. Con `EVIDENCE_DIR` se puede guardar la evidencia en otra carpeta (va a la subcarpeta `entrega1/`). El `.env.example` solo documenta las variables: no se carga solo.

**Salida esperada:** tablas de perfil en el notebook y `evidence/entrega1/perfil_fuentes.json`
(43.200 eventos, 120 archivos, 0 `event_id` duplicados).

**Limpieza / reinicio:** el notebook solo lee Landing; para regenerar la evidencia basta con volver a ejecutarlo.

## Convenciones

| Tema | Convención |
|---|---|
| Idioma | Documentación en español; código, columnas y rutas en inglés `snake_case` |
| Zonas | `landing` (inmutable) → `bronze` → `silver` → `gold`; rechazados y correcciones en `quarantine` |
| Tiempo | Todo en **UTC** |
| Columnas técnicas | `source_file`, `ingest_ts`, `run_id` desde Bronze; `batch_id` en eventos |
| Ejecuciones | Cada proceso deja su registro en `datalake/_runs/<proceso>/<run_id>.json`, con conteos y balances |
| Configuración | Variables de entorno (`config/.env.example`); nunca credenciales en el repo |
| Commits | `tipo(ámbito): mensaje`; tipos: `feat`, `docs`, `test`, `chore`, `fix`. Desde el congelamiento del 04/12, solo `fix(...)` |
| Ramas | `main` siempre entregable. Entrega 2: `entrega2` integra las ramas `e2/<paquete>`. Final: `final` integra las ramas `f/<paquete>` por PR, y cada paquete tiene asignado un revisor distinto del autor.([`plan_trabajo.md`](docs/final/plan_trabajo.md) §5) |


## Documentación

**Entrega final** ([`docs/final/`](docs/final/)):
- Arquitectura implementada v3.0: [`arquitectura_final.md`](docs/final/arquitectura_final.md).
- Matriz requisito → componente → evidencia: [`matriz_requisitos.md`](docs/final/matriz_requisitos.md).
- Catálogo de datos: [`catalogo_datos.md`](docs/final/catalogo_datos.md). Gobierno: [`gobierno.md`](docs/final/gobierno.md).
- Evolución de esquema v1/v2: [`evolucion_esquema.md`](docs/final/evolucion_esquema.md).
- Demo y plan B: [`guion_demo.md`](docs/final/guion_demo.md) (tiempos y quién narra cada etapa) y [`plan_b_demo.md`](docs/final/plan_b_demo.md).
- Correcciones y plan de trabajo: [`plan_correcciones.md`](docs/final/plan_correcciones.md) y [`plan_trabajo.md`](docs/final/plan_trabajo.md). Guías de defensa por paquete y quién defiende cada uno: [`defensa/`](docs/final/defensa/README.md).
- Evidencia: [`evidence/final/`](evidence/final/), con un JSON por paquete y las capturas de las cinco consultas en AstraDB.
- Presentación ejecutiva: [`presentacion_ejecutiva.pdf`](docs/final/presentacion_ejecutiva.pdf). Video explicativo: [enlace](https://drive.google.com/file/d/1LWCN4W_zvZjKgH_La3m-JJNqOHvvLyDQ/view?usp=sharing).

**Registro de decisiones** (D-01 a D-28): [`DECISIONS.md`](DECISIONS.md).

**Entregas anteriores**, que se conservan sin cambios:
- Diseño de la entrega 1: [`docs/`](docs/README.md). Evidencia: [`evidence/entrega1/`](evidence/entrega1/README.md).
- Entrega 2 ([`docs/entrega2/`](docs/entrega2/)): arquitectura v2.0, gobierno preliminar, catálogo y backlog. Evidencia: [`evidence/entrega2/`](evidence/entrega2/).


## Validación conservada

- 02/10: runner y notebook ejecutado, según evidencia versionada.
- 04/10: las 19 celdas funcionales se ejecutaron en orden con Spark en un proceso Python directo; el runner Jupyter quedó bloqueado al iniciar kernel por restricciones de puertos/ZeroMQ del entorno usado.
- 05/10: correcciones y pruebas de regresión documentadas en [verificación del 05/10](evidence/entrega1/VERIFICACION_2026-10-05.md).
- Colab: no se validó y queda fuera de alcance (PF-03, D-01).

Para reproducir los números documentados hay que usar el dataset completo. La muestra de `data/sample/` sirve para probar que corre (tiene un solo JSONL), pero no mantiene las relaciones entre tablas ni da los mismos totales. Los percentiles aproximados pueden variar un poco entre corridas. Más detalle en `evidence/entrega1/VERIFICACION_2026-10-04.txt`.

## Pruebas de regresión

Con el entorno local activado y Java disponible:
```bash
python -m unittest discover -s tests -v
```
Son 125 pruebas y tardan unos 3 minutos. Usan datos armados a mano, no el dataset. Cubren:
- la ingesta batch y streaming, incluidos los eventos v1 y v2;
- cada regla de calidad de Silver;
- cada cálculo de los marts;
- la normalización;
- la carga en Cassandra, con una sesión simulada;
- el pipeline (limpieza segura y modo demo);
- el catálogo;
- las pruebas de exploración de la entrega 1.

`tests/test_coverage_final.py` falla si una regla de calidad o una columna de los marts de la final no aparece en
ninguna aserción.
