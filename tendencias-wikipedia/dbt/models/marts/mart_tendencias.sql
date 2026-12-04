-- Mart: episodios de tendencia.
-- Un dia es "pico" si supera el promedio de los 7 dias previos por el factor
-- definido en dbt_project.yml. Los picos consecutivos se agrupan en un episodio.
with base as (

    select
        f.id_articulo,
        a.titulo,
        a.tema,
        f.fecha,
        f.visitas,
        avg(f.visitas) over (
            partition by f.id_articulo
            order by f.fecha
            range between interval '7 days' preceding
                      and interval '1 day' preceding
        ) as promedio_7d
    from {{ ref('fact_visitas_diarias') }} f
    inner join {{ ref('dim_articulo') }} a on f.id_articulo = a.id_articulo

),

picos as (

    select
        *,
        visitas::numeric / promedio_7d as ratio_pico
    from base
    where promedio_7d is not null
      and visitas >= {{ var('visitas_minimas') }}
      and visitas >= {{ var('factor_pico') }} * promedio_7d

),

islas as (

    select
        *,
        fecha - row_number() over (
            partition by id_articulo order by fecha
        )::int as grupo
    from picos

),

episodios as (

    select
        id_articulo,
        titulo,
        tema,
        min(fecha) as fecha_inicio,
        max(fecha) as fecha_fin,
        count(*)::int as dias,
        max(visitas) as visitas_pico,
        round(max(ratio_pico), 2) as ratio_pico
    from islas
    group by id_articulo, titulo, tema, grupo

)

select *
from episodios
where dias >= {{ var('dias_minimos_tendencia') }}
