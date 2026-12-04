-- Staging: un registro por proyecto + articulo.
-- Agrega primera/ultima fecha y asigna un tema con el seed temas.csv.
-- La regla es: gana la palabra clave con menor "prioridad".
with paginas as (

    select * from {{ ref('stg_pageviews') }}

),

candidatos as (

    select
        p.proyecto,
        p.titulo_normalizado,
        t.tema,
        row_number() over (
            partition by p.proyecto, p.titulo_normalizado
            order by t.prioridad asc
        ) as rn
    from paginas p
    left join {{ ref('temas') }} t
        on lower(p.titulo_normalizado) like '%' || lower(t.palabra_clave) || '%'

),

tema_elegido as (

    select proyecto, titulo_normalizado, tema
    from candidatos
    where rn = 1

),

resumen as (

    select
        proyecto,
        titulo_normalizado,
        max(titulo) as titulo,
        min(fecha) as primera_fecha,
        max(fecha) as ultima_fecha,
        max(id_espacio) as id_espacio,
        max(espacio) as espacio
    from paginas
    group by proyecto, titulo_normalizado

)

select
    r.proyecto,
    r.titulo_normalizado,
    r.titulo,
    r.id_espacio,
    r.espacio,
    coalesce(t.tema, 'otros') as tema,
    r.primera_fecha,
    r.ultima_fecha
from resumen r
left join tema_elegido t
    on r.proyecto = t.proyecto
   and r.titulo_normalizado = t.titulo_normalizado
