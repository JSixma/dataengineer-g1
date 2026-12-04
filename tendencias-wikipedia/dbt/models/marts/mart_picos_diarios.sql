-- Mart: picos de un dia para otro.
-- Responde "que articulos se dispararon de un dia para el otro".
-- Se une cada dia con el dia calendario anterior del mismo articulo.
-- Un pico diario es duplicar (o mas) las visitas del dia anterior,
-- con un minimo de visitas para evitar ruido de articulos diminutos.
with base as (

    select
        f.id_articulo,
        a.titulo,
        a.tema,
        f.fecha,
        f.visitas,
        anterior.visitas as visitas_dia_anterior
    from {{ ref('fact_visitas_diarias') }} f
    inner join {{ ref('dim_articulo') }} a
        on f.id_articulo = a.id_articulo
    left join {{ ref('fact_visitas_diarias') }} anterior
        on anterior.id_articulo = f.id_articulo
       and anterior.fecha = f.fecha - 1

)

select
    id_articulo,
    titulo,
    tema,
    fecha,
    visitas_dia_anterior,
    visitas,
    round(visitas::numeric / nullif(visitas_dia_anterior, 0), 2) as ratio_diario
from base
where visitas_dia_anterior is not null
  and visitas >= {{ var('visitas_minimas') }}
  and visitas >= 2 * visitas_dia_anterior
