-- Mart: top 10 semanal por visitas acumuladas.
-- "semanas_en_top10" cuenta en cuantas semanas el articulo entro al top 10.
with agregado as (

    select
        d.inicio_semana,
        f.id_articulo,
        a.titulo,
        a.tema,
        sum(f.visitas) as visitas,
        count(distinct f.fecha) filter (where f.posicion <= 10) as dias_en_top10
    from {{ ref('fact_visitas_diarias') }} f
    inner join {{ ref('dim_fecha') }} d on f.id_fecha = d.id_fecha
    inner join {{ ref('dim_articulo') }} a on f.id_articulo = a.id_articulo
    group by d.inicio_semana, f.id_articulo, a.titulo, a.tema

),

ranking as (

    select
        *,
        row_number() over (
            partition by inicio_semana
            order by visitas desc, id_articulo asc
        ) as posicion_semana
    from agregado

),

top10 as (

    select *
    from ranking
    where posicion_semana <= 10

)

select
    inicio_semana,
    posicion_semana,
    id_articulo,
    titulo,
    tema,
    visitas,
    dias_en_top10,
    count(*) over (partition by id_articulo)::int as semanas_en_top10
from top10
