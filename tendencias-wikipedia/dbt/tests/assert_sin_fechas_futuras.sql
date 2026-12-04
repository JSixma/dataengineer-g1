-- Test singular: no deben existir fechas futuras.
select *
from {{ ref('fact_visitas_diarias') }}
where fecha > current_date
