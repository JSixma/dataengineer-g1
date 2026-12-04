# Gold — capa `marts`

**Nombre físico:** schema `analytics`, modelos `dim_*`, `fact_*`, `mart_*` (tablas de dbt)
**Carpeta:** `dbt/models/marts/`
**Materialización:** `table`

## Modelo estrella

```text
                 dim_fecha
                    │
dim_articulo ── fact_visitas_diarias
                    │
      ┌─────────────┼─────────────┐
      │             │             │
mart_top10   mart_temas    mart_picos / mart_tendencias
```

## Grano de cada tabla

| Tabla | Una fila representa... |
|---|---|
| `dim_articulo` | un artículo (clave `md5` de proyecto + título normalizado) |
| `dim_fecha` | un día del período |
| `fact_visitas_diarias` | las visitas de un artículo en un día |
| `mart_top10_semanal` | una posición (1–10) de una semana |
| `mart_temas_semanales` | un tema en una semana |
| `mart_picos_diarios` | un artículo y día que duplicó el día anterior |
| `mart_tendencias` | un episodio de picos consecutivos |

## Reglas de negocio

- **Solo artículos:** `fact_visitas_diarias` filtra `id_espacio = 0`. Portada,
  `Especial:Buscar` y Anexos no son artículos de conocimiento.
- **Pico diario:** `visitas >= 2 × visitas del día calendario anterior` y ≥ 1.000 visitas.
- **Tendencia:** `visitas >= 3 × promedio de los 7 días calendario previos` y ≥ 1.000
  visitas; los picos consecutivos se agrupan en un episodio y se reportan los de ≥ 2 días.
- **Top semanal:** se suman las visitas de la semana y se ordena con `row_number()`;
  `semanas_en_top10` cuenta en cuántas semanas entró el artículo.

## Vistas de consumo (`dbt/models/bi/`)

Son el contrato con Power BI / Excel / SQL. Ocultán columnas técnicas y usan nombres en
español:

- `bi_dim_articulo`
- `bi_dim_fecha`
- `bi_fact_visitas_diarias`
- `bi_top10_semanal`
- `bi_temas_semanales`
- `bi_picos_diarios`
- `bi_tendencias`

## Consultas de las 3 preguntas

```sql
-- P1: temas que se repiten en el top 10
select tema, count(*) as semanas_en_top10, sum(visitas_tema) as visitas
from analytics.bi_temas_semanales
group by tema
order by semanas_en_top10 desc, visitas desc;

-- P2: artículos que se dispararon de un día para otro
select fecha, titulo, tema, visitas_dia_anterior, visitas, ratio_diario
from analytics.bi_picos_diarios
order by ratio_diario desc
limit 20;

-- P3: duración de las tendencias
select titulo, tema, fecha_inicio, fecha_fin, dias, visitas_pico, ratio_pico
from analytics.bi_tendencias
order by dias desc, visitas_pico desc;
```
