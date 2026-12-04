-- Test singular: el grano del hecho es proyecto + articulo + dia.
select
    proyecto,
    id_articulo,
    fecha,
    count(*) as filas
from {{ ref('fact_visitas_diarias') }}
group by proyecto, id_articulo, fecha
having count(*) > 1
