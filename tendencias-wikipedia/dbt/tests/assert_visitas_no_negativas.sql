-- Test singular: las visitas nunca pueden ser negativas.
select *
from {{ ref('fact_visitas_diarias') }}
where visitas < 0
