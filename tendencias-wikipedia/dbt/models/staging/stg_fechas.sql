-- Staging: calendario completo entre la primera y la ultima fecha observada.
-- Sirve para que dim_fecha tenga todos los dias, incluso los que no tuvieron datos.
with rango as (

    select
        min(fecha) as fecha_min,
        max(fecha) as fecha_max
    from {{ ref('stg_pageviews') }}

)

select
    generate_series(fecha_min, fecha_max, interval '1 day')::date as fecha
from rango
