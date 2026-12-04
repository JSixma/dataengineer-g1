# Notebooks de la demo

Estos notebooks son la **demo guiada** de Tendencias Wikipedia. No tienen lógica propia:
importan `ingestion/` y ejecutan los mismos comandos de dbt que el pipeline real.

## Requisitos

```bash
uv sync --group notebooks
docker compose up -d postgres
```

## Abrirlos

```bash
uv run jupyter lab notebooks/
```

También puedes abrirlos en VS Code y seleccionar el intérprete `.venv`.

## Orden

| Notebook | Qué muestra |
|---|---|
| `00_setup.ipynb` | Conexión a PostgreSQL y estado de las tres capas. |
| `01_bronze.ipynb` | Ingesta de los 7 días de respaldo y JSON crudo en `raw`. |
| `02_silver.ipynb` | `dbt seed` + `dbt run --select staging` + tests de staging. |
| `03_gold.ipynb` | Modelo estrella, marts y tests completos. |
| `04_respuestas.ipynb` | Las 3 preguntas de negocio con sus tablas de resultados. |

## Plan B sin internet

Los notebooks 01–04 usan los 7 días de respaldo que están en `data/respaldo/`. No
necesitan la API. Solo el notebook 01 podría llamar a la API si cambias
`source="respaldo"` por `source="api"`.

## Nota

Los notebooks ya vienen **ejecutados** con los resultados de la corrida de referencia,
para que puedas usarlos como respaldo visual si falla el wifi durante la demo.
