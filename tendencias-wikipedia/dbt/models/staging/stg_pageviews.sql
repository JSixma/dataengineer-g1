-- Staging: una fila por proyecto + articulo + dia.
-- Aqui se "abre" el JSON de Bronze, se tipa y se normaliza el titulo.
-- No se filtra ni se agrega: eso pasa en marts.
with origen as (

    select
        id as id_carga,
        project as proyecto_origen,
        request_date as fecha_solicitud,
        payload,
        source as origen_dato,
        batch_id as lote_id,
        ingestion_timestamp as cargado_en
    from {{ source('wikimedia', 'pageviews_top') }}

),

items as (

    select
        o.id_carga,
        o.proyecto_origen,
        o.fecha_solicitud,
        o.origen_dato,
        o.lote_id,
        o.cargado_en,
        item as item_json
    from origen o
    cross join lateral jsonb_array_elements(o.payload -> 'items') as item

),

articulos as (

    select
        i.id_carga,
        i.proyecto_origen,
        i.fecha_solicitud,
        i.origen_dato,
        i.lote_id,
        i.cargado_en,
        i.item_json ->> 'project' as proyecto,
        (i.item_json ->> 'year')::int as anio,
        (i.item_json ->> 'month')::int as mes,
        (i.item_json ->> 'day')::int as dia,
        articulo as articulo_json
    from items i
    cross join lateral jsonb_array_elements(i.item_json -> 'articles') as articulo

),

limpio as (

    select
        proyecto,
        make_date(anio, mes, dia) as fecha,
        articulo_json ->> 'article' as titulo,
        trim(replace(articulo_json ->> 'article', '_', ' ')) as titulo_normalizado,
        (articulo_json ->> 'views')::bigint as visitas,
        (articulo_json ->> 'rank')::int as posicion,
        id_carga,
        lote_id,
        cargado_en
    from articulos

),

con_espacio as (

    select
        l.*,
        coalesce(e.id_espacio, 0) as id_espacio,
        coalesce(e.nombre_espacio, 'Articulo') as espacio
    from limpio l
    left join {{ ref('espacios') }} e
        on position(':' in l.titulo) > 0
       and lower(split_part(l.titulo, ':', 1)) = e.prefijo

),

deduplicado as (

    select
        *,
        row_number() over (
            partition by proyecto, titulo_normalizado, fecha
            order by visitas desc, posicion asc, cargado_en desc
        ) as rn
    from con_espacio

)

select
    proyecto,
    fecha,
    titulo,
    titulo_normalizado,
    visitas,
    posicion,
    id_espacio,
    espacio,
    id_carga,
    lote_id,
    cargado_en
from deduplicado
where rn = 1
