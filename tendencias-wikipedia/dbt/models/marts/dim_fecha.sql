-- Dimension: un registro por dia del periodo observado.
select
    to_char(fecha, 'YYYYMMDD')::int as id_fecha,
    fecha,
    extract(year from fecha)::int as anio,
    extract(month from fecha)::int as mes,
    extract(day from fecha)::int as dia,
    date_trunc('week', fecha)::date as inicio_semana,
    extract(isodow from fecha)::int as dia_semana,
    extract(isodow from fecha) in (6, 7) as es_fin_de_semana
from {{ ref('stg_fechas') }}
