-- Test singular: no puede haber dos articulos en la misma posicion de una semana.
select
    inicio_semana,
    posicion_semana,
    count(*) as filas
from {{ ref('mart_top10_semanal') }}
group by inicio_semana, posicion_semana
having count(*) > 1
