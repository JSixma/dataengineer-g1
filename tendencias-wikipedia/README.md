# Tendencias Wikipedia

Pipeline ELT que recolecta a diario los artículos más vistos de Wikipedia en español,
los guarda crudos, los transforma con dbt y responde tres preguntas de negocio:

1. **¿Qué temas se repiten en el top 10 cada semana?**
2. **¿Qué artículos se dispararon de un día para el otro?**
3. **¿Cuántos días dura una tendencia?**

> **En 30 segundos:** Wikipedia recibe millones de visitas al día y esa demanda deja una
> huella: el top diario de artículos. Este proyecto lo guarda tal cual llega, lo limpia y
> lo convierte en un modelo estrella para responder, con un `SELECT`, qué temas se
> repiten, qué artículos explotan y cuánto dura el interés. Airflow lo orquesta y dbt lo
> prueba; todo corre local con Docker y PostgreSQL.

**Autor:** Joel Jam Paredes Gordillo
**Stack:** Python · PostgreSQL · dbt · Apache Airflow
**GitHub:** [@JSixma](https://github.com/JSixma)
**Datos cargados:** 7 días de respaldo (2026-11-22 → 2026-11-28), 6.994 filas de staging,
2.424 artículos y 6.832 hechos. La API se puede consultar para cualquier fecha desde 2015.

## Índice

- [El problema y los resultados](#1-el-problema)
- [Arquitectura Bronze → Silver → Gold](#2-arquitectura)
- [Stack y decisiones](#3-stack)
- [Cómo ejecutarlo](#5-cómo-ejecutar-paso-a-paso)
- [Notebooks de la demo](notebooks/README.md)
- [Modelo de datos](#6-modelo-de-datos)
- [Calidad y pruebas](#8-calidad-de-datos)
- [Pruebas realizadas](#85-pruebas-realizadas)
- [Qué salió mal y qué aprendimos](#101-qué-salió-mal-y-qué-aprendimos)
- [Documentación por capas](docs/README.md)

---

## 1. El problema

Cada día millones de personas consultan Wikipedia. Esa demanda deja una huella: los
artículos más vistos del día. Leer esa lista a mano no dice nada; procesada como serie
temporal, responde preguntas valiosas para medios, marketing o análisis de actualidad:

- qué temas concentran la atención semana a semana,
- qué noticias o personas explotan de un día para otro,
- y cuánto dura ese interés antes de volver a la normalidad.

Este proyecto construye un pipeline **diario, idempotente y reproducible** que convierte
la API pública de Wikimedia en un modelo estrella listo para consultar desde SQL o Power BI.

### Las 3 preguntas y su resultado real

Resultados de la corrida de referencia con **7 días** (22–28 de noviembre de 2026,
6.994 filas crudas, 1.000 artículos por día):

| Pregunta | Consulta | Resultado |
|---|---|---|
| ¿Qué temas se repiten en el top 10? | `consultas/preguntas_negocio.sql` §1 | `otros` apareció en las 2 semanas (18 puestos, 1.592.459 visitas); `deportes` en 1 semana (2 puestos, 42.273 visitas). |
| ¿Qué artículos se dispararon de un día para otro? | §2 | 172 picos. El mayor: **Jordi_Wild**, de 1.085 a 35.350 visitas (**32,58×**) el 23/11. Le siguen María_Casado_Paredes (30,47×) e Ignacio_Garriga (21,58×). |
| ¿Cuántos días dura una tendencia? | §3 | 6 episodios; duración media **2,0 días** (máximo 2 en esta ventana). El pico más alto: **Ada_Colau**, 89.586 visitas y 11,61× su promedio de 7 días. |

**Lectura honesta:** con solo 7 días, la duración máxima es 2 días porque la ventana es
corta. El pipeline está listo para correr 90 días o más y obtener duraciones reales; el
`README` no inventa esa cifra. La lógica y los tests sí están completos.

---

## 2. Arquitectura

```mermaid
flowchart LR
    A[API Pageviews<br/>Wikimedia] -->|requests + tenacity| B[(Bronze<br/>raw.pageviews_top<br/>JSONB append-only)]
    R[JSON de respaldo<br/>7 días] -->|modo offline| B
    B -->|dbt staging| C[Silver<br/>stg_pageviews / stg_articulos<br/>vistas]
    C -->|dbt marts| D[Gold<br/>dim_articulo · dim_fecha<br/>fact_visitas_diarias]
    D --> E[marts de negocio<br/>top10 · temas · picos · tendencias]
    E --> F[BI<br/>vistas en español]
    G[Airflow] -. orquesta .-> A
    G -. orquesta .-> C
    G -. orquesta .-> D
    G -. orquesta .-> F
```

**Capas y por qué (medallion):**

| Capa | Nombre físico | Dónde | Qué guarda | Por qué |
|---|---|---|---|---|
| **Bronze** | `raw.pageviews_top` | PostgreSQL, schema `raw` | La respuesta completa de la API, tal cual llegó, más `batch_id`, `source`, fechas de carga | Si la API cambia o una transformación falla, se reprocesa sin volver a descargar. Es auditable y append-only. [Detalle](docs/01_bronze.md) |
| **Silver** | `analytics.stg_*` | dbt, `models/staging` (vistas) | Una fila por proyecto + artículo + día, tipada y normalizada | Separar "limpiar" de "decidir". dbt puede recrear la vista sin duplicar datos. [Detalle](docs/02_silver.md) |
| **Gold** | `analytics.dim_*`, `fact_*`, `mart_*` | dbt, `models/marts` (tablas) | Modelo estrella y 4 agregados de negocio | Hechos al centro, dimensiones alrededor. Consultas simples y rápidas. [Detalle](docs/03_gold.md) |
| **BI** | `analytics.bi_*` | dbt, `models/bi` (vistas) | Nombres en español, sin columnas técnicas | Es el contrato con Power BI / Excel / SQL. Si Gold cambia, la vista mantiene el nombre. [Calidad](docs/04_calidad.md) |

> **¿Por qué no hay carpetas llamadas `bronze/`, `silver/` y `gold/`?** Porque en este stack
> los nombres físicos son los que entiende cada herramienta: Bronze es una **tabla de
> PostgreSQL** (`raw`), Silver son **vistas de dbt** (`staging`) y Gold son **tablas de dbt**
> (`marts`). Es la misma arquitectura medallion; solo cambia el rótulo. La explicación
> completa está en [`docs/README.md`](docs/README.md).

**¿Por qué no Parquet/Delta?** El volumen es de miles de filas por día; PostgreSQL local
es suficiente y simplifica el despliegue. Si el volumen creciera a millones de filas, el
siguiente paso sería evaluar un formato columnar particionado por fecha.

---

## 3. Stack

| Herramienta | Versión | Uso en este proyecto |
|---|---|---|
| Python + `uv` | 3.12.14 + uv 0.12 | Ingesta y entorno reproducible (`pyproject.toml` + `uv.lock`). |
| `requests` | 2.34.2 | Llamadas HTTP a la API. |
| `tenacity` | 9.2.1 | Reintentos con backoff exponencial. |
| `psycopg2-binary` | 2.9.10 | Driver de PostgreSQL para Python. |
| PostgreSQL | 16 | Warehouse local; schema `raw` y `analytics`. |
| dbt Core + `dbt-postgres` | 1.9.1 | Staging, marts, tests, documentación y linaje. |
| Apache Airflow | 2.10.5 | Orquestación diaria, reintentos, catchup/backfill. |
| Docker Compose | v2 | Levantar PostgreSQL y Airflow sin instalar nada a mano. |
| pytest | 9.2.0 | Tests de la ingesta sin red. |

**Notas técnicas:**

- Se usa `dbt-postgres` como adaptador de dbt. Cambiar de motor solo requiere otro
  adaptador; los modelos SQL y los tests se mantienen.
- `psycopg2-binary` es el driver estándar de PostgreSQL para Python.

---

## 4. Requisitos

- **Docker Desktop** encendido (para PostgreSQL y Airflow).
- **uv** instalado (`winget install astral-sh.uv` o el instalador de astral.sh).
- **Git**.
- Puertos libres: `5432` (PostgreSQL) y `8081` (Airflow).
- ~2 GB de disco para las imágenes de Docker.

Comprobación rápida:

```bash
docker --version
uv --version
```

---

## 5. Cómo ejecutar (paso a paso)

Todos los comandos se ejecutan **desde la raíz del repo** salvo que se indique otra cosa.
En Windows usa PowerShell; en macOS/Linux cambia `Copy-Item` por `cp`.

### Paso 1 — Dependencias de Python

```bash
uv sync
```

Esto crea `.venv`, instala dbt, `requests`, `tenacity`, `psycopg2` y pytest con las
versiones fijadas en `uv.lock`.

### Paso 2 — Configuración local

```bash
Copy-Item .env.example .env
```

Abre `.env` y verifica el User-Agent (ya viene configurado con tu correo):

```text
WIKIMEDIA_USER_AGENT="tendencias-wikipedia/1.0 (treibal666@gmail.com)"
```

> La API de Wikimedia no pide API key, pero **exige** un User-Agent identificable. Sin él
> puede bloquear al cliente sin aviso. El `.env` está en `.gitignore`: nunca se sube.

### Paso 3 — Levantar PostgreSQL

```bash
docker compose up -d postgres
docker compose ps
```

Espera a ver `wikipedia-postgres ... (healthy)`. La primera vez descarga la imagen y
ejecuta `docker/initdb/01_init.sql`, que crea el schema `raw` y la tabla Bronze con un
trigger que prohíbe `UPDATE`/`DELETE`.

### Paso 4 — Cargar los datos

**Opción A (recomendada para el demo, sin internet):** usa los 7 días de respaldo.

```bash
uv run --env-file .env python -m ingestion.cli ingest --start 2026-11-22 --end 2026-11-28 --source respaldo
```

**Opción B (datos reales desde la API):**

```bash
uv run --env-file .env python -m ingestion.cli ingest --start 2026-11-22 --end 2026-11-28 --source api
```

**Opción C (automático):** `--source auto` usa el respaldo si existe y, si no, llama a la API.

Salida esperada:

```json
{
  "requested": 7,
  "inserted": 7,
  "skipped": 0,
  "no_data": 0,
  "failed": 0,
  "sources": {"respaldo": 7}
}
```

Si lo corres **dos veces**, la segunda debe decir `"inserted": 0, "skipped": 7`. Esa es la
prueba de idempotencia (verificada en la corrida de referencia).

### Paso 5 — Transformar y probar con dbt

```bash
cd dbt
uv run dbt build --profiles-dir .
```

`dbt build` ejecuta en orden: seeds → modelos → tests. La primera corrida termina así:

```text
Finished running 2 seeds, 7 table models, 56 data tests, 10 view models ...
Completed successfully
Done. PASS=75 WARN=0 ERROR=0 SKIP=0 TOTAL=75
```

Comandos útiles:

```bash
uv run dbt run --profiles-dir .                 # solo modelos
uv run dbt test --profiles-dir .                # solo tests
uv run dbt docs generate --profiles-dir .       # documentación + linaje
uv run dbt docs serve --profiles-dir . --port 8082
```

El linaje queda en `http://localhost:8082`.

### Paso 6 — Airflow (opcional, para el demo de orquestación)

```bash
cd ..
docker compose up -d
docker compose ps
```

La primera vez instala dbt dentro del contenedor (puede tardar 5–10 minutos). Cuando
`airflow-webserver` esté arriba:

- URL: **http://localhost:8081**
- Usuario: `admin`
- Contraseña: `admin`

Activa el DAG `wikipedia_trends` y dispáralo con el botón ▶. El DAG tiene 6 tareas:

```text
ingesta_bronze → dbt_seed → dbt_staging_silver → dbt_marts_gold → dbt_bi_vistas → dbt_test_calidad
```

**Backfill de un rango** (por ejemplo, los 7 días del respaldo):

```bash
docker compose exec airflow-scheduler airflow dags backfill wikipedia_trends -s 2026-11-22 -e 2026-11-28
```

> El DAG tiene `catchup=True` y `start_date=2026-11-22`. Si lo activas en diciembre,
> intentará ponerse al día con los días intermedios. Para el demo, déjalo pausado hasta
> disparar el backfill o cambia `start_date` en `dags/wikipedia_trends_dag.py`.

### Paso 7 — Responder las preguntas

Conéctate con DBeaver, pgAdmin o `psql` a:

```text
host=localhost  port=5432  db=wikipedia  user=airflow  password=airflow
```

Ejecuta `consultas/preguntas_negocio.sql`. También puedes usar `psql` dentro del contenedor:

```bash
docker exec -it wikipedia-postgres psql -U airflow -d wikipedia
```

```sql
select * from analytics.bi_temas_semanales;
select * from analytics.bi_picos_diarios order by ratio_diario desc limit 10;
select * from analytics.bi_tendencias order by dias desc;
```

### Paso 8 — Notebooks de la demo (opcional, recomendado)

```bash
uv sync --group notebooks
uv run jupyter lab notebooks/
```

Abre y ejecuta en orden `00_setup` → `01_bronze` → `02_silver` → `03_gold` →
`04_respuestas`. Los notebooks importan el mismo código del pipeline; no tienen lógica
duplicada. Vienen ejecutados con los resultados de referencia, así que sirven de plan B
si falla el internet durante la demo.

---

## 6. Modelo de datos

### Modelo estrella

```text
                 dim_fecha
                    │
dim_articulo ── fact_visitas_diarias
                    │
      ┌─────────────┼─────────────┐
      │             │             │
mart_top10   mart_temas    mart_picos / mart_tendencias
```

### Grano (la frase que hay que saber explicar)

- `fact_visitas_diarias`: **una fila = las visitas de un artículo en un día concreto**
  (proyecto + artículo + fecha).
- `dim_articulo`: una fila por artículo (clave `md5(proyecto | título_normalizado)`).
- `dim_fecha`: una fila por día del período.
- `mart_top10_semanal`: una fila por semana + posición (1–10).
- `mart_temas_semanales`: una fila por semana + tema.
- `mart_picos_diarios`: una fila por artículo + día que al menos duplicó el día anterior.
- `mart_tendencias`: una fila por episodio de picos consecutivos.

### Diccionario resumido

| Tabla | Columnas principales | Qué significa |
|---|---|---|
| `raw.pageviews_top` | `project`, `request_date`, `payload`, `source`, `batch_id`, `extracted_at` | Respuesta cruda de la API. `payload` es JSONB. Append-only. |
| `stg_pageviews` | `proyecto`, `fecha`, `titulo`, `titulo_normalizado`, `visitas`, `posicion`, `espacio` | JSON abierto y tipado. Deduplica por proyecto + título + fecha. |
| `stg_articulos` | `titulo`, `tema`, `primera_fecha`, `ultima_fecha` | Un registro por artículo; tema asignado por `temas.csv`. |
| `dim_articulo` | `id_articulo`, `titulo`, `tema`, `espacio` | Dimensión de artículos. |
| `dim_fecha` | `id_fecha`, `fecha`, `anio`, `mes`, `dia`, `inicio_semana`, `dia_semana` | Dimensión de calendario (semana ISO: lunes a domingo). |
| `fact_visitas_diarias` | `id_articulo`, `id_fecha`, `visitas`, `posicion`, `en_top10` | Hecho diario. Solo namespace 0 (artículos). |
| `mart_top10_semanal` | `inicio_semana`, `posicion_semana`, `visitas`, `dias_en_top10`, `semanas_en_top10` | Top 10 por visitas acumuladas de la semana. |
| `mart_temas_semanales` | `inicio_semana`, `tema`, `articulos_en_top10`, `visitas_tema` | Agregado para la pregunta 1. |
| `mart_picos_diarios` | `fecha`, `titulo`, `visitas_dia_anterior`, `visitas`, `ratio_diario` | Pregunta 2. |
| `mart_tendencias` | `titulo`, `fecha_inicio`, `fecha_fin`, `dias`, `visitas_pico`, `ratio_pico` | Pregunta 3. |

### Reglas de negocio

- **Temas:** `seeds/temas.csv` tiene `tema, palabra_clave, prioridad`. Se busca cada palabra
  dentro del título en minúsculas y gana la de menor `prioridad`. Si no hay coincidencia,
  el tema es `otros`. Es una regla simple y explicable; la limitación está en §10.
- **Pico diario:** `visitas >= 2 × visitas del día calendario anterior` y al menos 1.000
  visitas.
- **Pico de tendencia:** `visitas >= 3 × promedio de los 7 días calendario previos` y al
  menos 1.000 visitas. Los picos consecutivos se agrupan en un episodio; se reportan los
  de 2 días o más.
- **Namespace:** solo `id_espacio = 0`. Se excluyen Portada, Especial:Buscar, Anexos y
  páginas de discusión, que no son artículos de conocimiento y distorsionan el top.

---

## 7. Capas y archivos

```text
tendencias-wikipedia/
├── README.md
├── pyproject.toml / uv.lock
├── .env.example / .gitignore
├── docker-compose.yml
├── docker/initdb/01_init.sql
├── dags/wikipedia_trends_dag.py
├── ingestion/
│   ├── config.py                 # settings desde .env
│   ├── wikimedia.py              # API + contrato + reintentos
│   ├── postgres.py               # inserts en Bronze
│   ├── pipeline.py               # rango de fechas + idempotencia
│   └── cli.py                    # comando de ingesta
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml              # conexión por variables de entorno
│   ├── seeds/                    # temas.csv, espacios.csv
│   ├── models/staging/           # Silver (vistas)
│   ├── models/marts/             # Gold (tablas)
│   ├── models/bi/                # vistas finales
│   ├── models/schema.yml         # tests de columnas
│   └── tests/                    # 10 tests singulares
├── docs/                         # explicación de Bronze, Silver, Gold y calidad
│   ├── README.md                 # mapa medallion
│   ├── 01_bronze.md
│   ├── 02_silver.md
│   ├── 03_gold.md
│   └── 04_calidad.md
├── notebooks/                    # demo guiada 00 → 04 (ya ejecutada)
│   ├── README.md
│   ├── 00_setup.ipynb
│   ├── 01_bronze.ipynb
│   ├── 02_silver.ipynb
│   ├── 03_gold.ipynb
│   └── 04_respuestas.ipynb
├── consultas/preguntas_negocio.sql
├── tests/test_wikimedia.py       # pytest sin red
└── data/respaldo/es_wikipedia/   # 7 días JSON (modo offline)
```

### Qué hace cada pieza (para defenderla)

| Archivo | Explicación corta |
|---|---|
| `ingestion/wikimedia.py` | Arma la URL, llama con `requests`, exige User-Agent, valida el contrato y reintenta solo errores transitorios (429, 5xx, timeout). Un 404 significa "sin datos" y **no** se reintenta. |
| `ingestion/postgres.py` | Inserta el JSON completo en `raw.pageviews_top`. La base impide updates/deletes con un trigger: Bronze es append-only. |
| `ingestion/pipeline.py` | Recorre las fechas. Si el día ya está cargado, lo salta. Si hay respaldo local, lo usa; si no, llama a la API. |
| `dags/wikipedia_trends_dag.py` | Orquesta las 6 tareas con `catchup=True`, 2 reintentos y parámetros por fecha (`ds`). |
| `stg_pageviews.sql` | Abre el JSONB con `jsonb_array_elements`, tipa fechas/visitas, normaliza el título y deduplica. |
| `stg_articulos.sql` | Une títulos con `temas.csv` y calcula primera/última fecha. |
| `dim_articulo` / `dim_fecha` | Dimensiones del estrella. La clave de artículo es un `md5` estable. |
| `fact_visitas_diarias` | Hecho con grano proyecto + artículo + día. Filtra namespace 0. |
| `mart_top10_semanal` | Suma visitas por semana y artículo; `row_number()` elige el top 10; cuenta en cuántas semanas entró. |
| `mart_temas_semanales` | Agrupa el top 10 por tema y semana. |
| `mart_picos_diarios` | Se une con el día anterior (`fecha - 1`) y calcula el ratio. |
| `mart_tendencias` | Promedio móvil de 7 días con `RANGE BETWEEN`; agrupa picos consecutivos con `fecha - row_number()`. |
| `models/bi/*` | Vistas en español, sin columnas técnicas, para Power BI o SQL. |
| `notebooks/00`–`04` | Demo guiada: setup, Bronze, Silver, Gold y respuestas. Importan el pipeline, no duplican lógica. |

---

## 8. Calidad de datos

**56 tests automáticos de dbt** (46 de columnas + 10 singulares) y 8 de pytest. Se
ejecutan con `dbt build` o `dbt test`; si uno falla, el comando termina con error y el DAG
se detiene.

| Tipo | Ejemplos | Qué protege |
|---|---|---|
| `not_null` | `id_articulo`, `fecha`, `visitas`, `posicion` | Campos clave completos. |
| `unique` | `dim_articulo.id_articulo`, `dim_fecha.fecha`, `espacios.prefijo` | Sin duplicados en dimensiones. |
| `relationships` | `fact.id_articulo → dim_articulo`, `fact.id_fecha → dim_fecha` | Integridad referencial. |
| `accepted_values` | `en_top10 ∈ {true, false}` | Valores válidos. |
| `assert_grano_fact` | 1 fila por proyecto + artículo + fecha | El grano no se rompe. |
| `assert_posicion_valida` | `1 ≤ posicion ≤ 1000` | Límite real de la API. |
| `assert_volumen_diario` | ≥ 500 artículos por día | Detecta cargas a medias. |
| `assert_sin_fechas_futuras` | `fecha ≤ current_date` | Detecta errores de fecha. |
| `assert_temas_validos` | El tema existe en el seed | Evita temas huérfanos. |
| `assert_top10_unicidad` | Una posición por semana | No hay dos artículos en el puesto 3. |
| `assert_ratio_pico` | `ratio_pico ≥ 3` | La definición de tendencia se cumple. |
| `assert_ratio_diario` | `ratio_diario ≥ 2` | La definición de pico se cumple. |
| Frescura | `sources.yml`, `warn_after: 2 days` | Avisa si Bronze se quedó viejo. |

**Datos raros encontrados y cómo se trataron:**

- Títulos con `_` en vez de espacios → se normalizan en staging.
- `Wikipedia:Portada` y `Especial:Buscar` aparecen en el top → se excluyen del hecho por
  namespace, pero quedan en staging para auditoría.
- Días sin datos (404) → se cuentan como `no_data`, no como error.
- El top trae como máximo 1.000 artículos → es una limitación de la fuente, documentada.
- Posibles duplicados si se repite una carga → la ingesta salta el día y staging deduplica.

---

## 8.5. Pruebas realizadas

| Qué se probó | Resultado |
|---|---|
| Carga de los 7 días de respaldo | `requested=7`, `inserted=7`, `failed=0`. 6.994 filas en staging. |
| **Idempotencia:** correr la misma ingesta dos veces | Segunda corrida: `inserted=0`, `skipped=7`. No se duplicó nada. |
| `dbt build` completo | `PASS=75 WARN=0 ERROR=0 SKIP=0` (2 seeds + 17 modelos + 56 tests). |
| `pytest` sin red | 8/8 pruebas pasan. |
| Grano del hecho | 6.832 filas, 0 duplicados por proyecto + artículo + fecha (`assert_grano_fact`). |
| Volumen diario | Los 7 días tienen ~1.000 artículos; el test `assert_volumen_diario` pasa. |
| Resultados de negocio | Las 3 consultas devuelven datos: 172 picos, 6 tendencias, 2 semanas de top 10. |
| Notebooks de la demo | `00` a `04` ejecutados de punta a punta, sin errores, con los 7 días de respaldo. |

> No se ejecutó el DAG completo de Airflow en esta máquina por tiempo; sí se validó el
> mismo flujo con los comandos equivalentes (`ingesta` → `dbt build`). El DAG usa esos
> mismos comandos, con `catchup=True` y 2 reintentos.

## 9. Orquestación

`dags/wikipedia_trends_dag.py`:

- **Schedule:** `@daily`.
- **Retries:** 2, con 5 minutos de espera.
- **Parámetros por fecha:** cada corrida usa `context["ds"]` para cargar su día.
- **Backfill:** `catchup=True` + comando `airflow dags backfill`.
- **Orden:** ingesta → seeds → staging → marts → BI → tests.
- **Falla cerrada:** si la ingesta reporta días fallidos o un test falla, la tarea
  termina en error y no se publican datos incompletos.

---

## 10. Decisiones, limitaciones y qué mejoraría

**Decisiones:**

- **PostgreSQL local**: se levanta con Docker, sin cuentas externas ni credenciales de nube.
  dbt es el mismo; cambiar de motor solo requiere otro adaptador.
- **JSONB en Bronze**: se guarda el dato tal cual, sin interpretarlo. Permite reprocesar.
- **dbt para transformar y Airflow para orquestar**: dbt no extrae ni programa; Airflow
  ejecuta el flujo diario.
- **Modelo estrella**: `dim_articulo`, `dim_fecha`, `fact_visitas_diarias`; los marts son
  agregados de negocio, no tablas sueltas.
- **Temas por palabra clave**: simple, transparente y sin dependencias externas. Es una
  regla de negocio, no un modelo de machine learning.

**Qué salió mal y qué aprendimos:**

- **El `.env` con el User-Agent sin comillas rompía `uv --env-file`.** El valor tiene
  espacios y paréntesis; se dejó entre comillas en `.env.example`. Aprendizaje: los
  archivos de entorno no son tan tolerantes como parecen.
- **El puerto 8080 ya estaba ocupado por otro Airflow** de la máquina. Se movió el
  webserver a `8081` con `AIRFLOW_PORT`. Aprendizaje: documentar los puertos y no asumir
  que están libres.
- **La regla de temas por palabra clave deja mucho en `otros`.** En el top 10 de la
  ventana de 7 días, 18 de 20 puestos quedaron en `otros`. Es útil para una demo, pero no
  reemplaza las categorías oficiales de Wikipedia. Queda como limitación y mejora.
- **Con 7 días no se puede medir una tendencia larga.** El resultado de "2 días" es
  honesto, pero es el máximo de la ventana, no una conclusión sobre Wikipedia. Para eso
  hay que hacer backfill de 90 días o más.

**Limitaciones:**

- La API `top` devuelve hasta 1.000 artículos por día; un artículo muy pequeño puede no
  aparecer. No es una muestra completa de Wikipedia.
- La asignación de temas por palabra clave puede fallar con homónimos (`liga`, `papa`).
  Con más tiempo usaría las categorías oficiales de MediaWiki.
- Con 7 días no se pueden medir tendencias largas; hay que correr 90 días o más.
- El modo respaldo usa 7 días fijos; para datos nuevos se usa `--source api`.

**Qué mejoraría con más tiempo:**

- Ingerir 365 días con backfill y comparar español vs. inglés.
- Usar la API de categorías para reemplazar `temas.csv`.
- Añadir un dashboard en Power BI conectado solo a `analytics.bi_*`.
- Programar alertas si un test de frescura falla dos días seguidos.

---

## 11. Solución de problemas

| Síntoma | Causa probable | Solución |
|---|---|---|
| `failed to connect ... dockerDesktopLinuxEngine` | Docker Desktop apagado | Abre Docker Desktop y espera a "Engine running". |
| `port is already allocated` en 5432 | Otro PostgreSQL local | Cambia `POSTGRES_PORT` y el puerto en `docker-compose.yml`, o para el otro servicio. |
| `port is already allocated` en 8081 | Otro Airflow | Cambia `AIRFLOW_PORT` en `.env`. |
| `dbt could not find profile` | Ejecutaste fuera de `dbt/` | `cd dbt` y usa `--profiles-dir .`. |
| `password authentication failed` | `.env` distinto al de Docker | Los valores por defecto son `airflow/airflow`; si los cambiaste, recrea el volumen (`docker compose down -v`) y vuelve a cargar. |
| `uv` no reconoce `.env` | Valor con espacios sin comillas | Deja el User-Agent entre comillas, como en `.env.example`. |
| La API devuelve 404 | Ese día no tiene datos | Es normal; usa otro día o el respaldo. |
| `dbt test` falla en `assert_volumen_diario` | Cargaste un día a medias | Vuelve a cargar ese día con `--force` o revisa el JSON. |

---

## 12. Glosario mínimo

- **ELT:** Extract, Load, Transform. Primero se carga crudo y luego se transforma.
- **Bronze/Silver/Gold:** capas de calidad creciente (crudo, limpio, listo para negocio).
- **Modelo estrella:** un hecho central con medidas y dimensiones que lo describen.
- **Grano:** qué representa exactamente una fila.
- **dbt:** herramienta que compila SQL, resuelve dependencias, ejecuta tests y genera linaje.
- **DAG:** grafo de tareas con orden y dependencias (Airflow).
- **Backfill:** volver a ejecutar fechas pasadas.
- **Idempotencia:** correr dos veces produce el mismo resultado, sin duplicar.

---

## 13. Fuentes y créditos

- Wikimedia Pageviews API: <https://wikimedia.org/api/rest_v1/> (datos CC0; User-Agent obligatorio).

> Los 7 JSON de `data/respaldo/` son respuestas reales de la API guardadas para poder
> ejecutar el proyecto sin internet. No se inventaron datos.
