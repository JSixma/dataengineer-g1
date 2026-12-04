-- Test singular: el top semanal no puede tener mas de 10 filas.
select
    inicio_semana,
    count(*) as filas
from {{ ref('mart_top10_semanal') }}
group by inicio_semana
having count(*) > 10
