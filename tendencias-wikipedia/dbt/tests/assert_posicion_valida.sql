-- Test singular: la posicion viene entre 1 y 1000 (limite de la API).
select *
from {{ ref('fact_visitas_diarias') }}
where posicion < 1 or posicion > 1000
