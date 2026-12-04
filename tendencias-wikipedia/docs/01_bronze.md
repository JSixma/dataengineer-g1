# Bronze — capa `raw`

**Nombre físico:** `raw.pageviews_top` (PostgreSQL)
**Se crea en:** `docker/initdb/01_init.sql`
**La escribe:** `ingestion/postgres.py`
**La lee:** dbt, como *source* `wikimedia.pageviews_top`

## Qué guarda

Una fila por **proyecto + día** con la respuesta completa de la API en una columna
`JSONB`. No se aplana ni se interpreta: si mañana cambia una regla de negocio, se
reprocesa desde aquí sin volver a llamar a la API.

| Columna | Tipo | Para qué |
|---|---|---|
| `id` | `bigserial` | Clave técnica. |
| `project` | `text` | `es.wikipedia`. |
| `request_date` | `date` | Día solicitado. |
| `payload` | `jsonb` | Respuesta cruda de Wikimedia. |
| `source` | `text` | `api` o `respaldo`. |
| `batch_id` | `text` | Identifica la corrida. |
| `extracted_at` | `timestamptz` | Cuándo se descargó. |
| `ingestion_timestamp` | `timestamptz` | Cuándo se insertó. |

## Reglas

- **Append-only:** un trigger `prevent_update_delete` lanza una excepción si alguien
  intenta `UPDATE` o `DELETE`. Bronze es un histórico, no una tabla editable.
- **Idempotencia:** antes de insertar, `ingestion/pipeline.py` consulta si ya existe
  `(project, request_date)`; si existe, salta el día.
- **Un día = una fila:** aunque la API devuelva 1.000 artículos, se guardan dentro del
  mismo JSON. Eso mantiene Bronze pequeño y facilita reprocesar.
- **404:** si la API responde 404, el día no tiene datos y **no** se inserta. Se cuenta
  como `no_data`, no como error.

## Cómo inspeccionarla

```sql
-- Cuántas cargas hay y de qué fuente
select source, count(*) from raw.pageviews_top group by source;

-- Ver el JSON de un día
select request_date, jsonb_pretty(payload)
from raw.pageviews_top
where request_date = '2026-11-28';

-- Cuántos artículos trajo cada día
select request_date, jsonb_array_length(payload -> 'items' -> 0 -> 'articles') as articulos
from raw.pageviews_top
order by request_date;
```

## Por qué JSONB y no Parquet/Delta

El volumen es de miles de filas por día y la fuente ya entrega JSON. PostgreSQL lo
consulta bien con `jsonb` y no exige instalar un lago de datos. Si el proyecto creciera a
millones de filas, el siguiente paso sería Parquet/Delta particionado por fecha; está
documentado como mejora, no como requisito.
