-- Mart: que temas se repiten en el top 10 cada semana.
-- Responde directamente la primera pregunta del proyecto.
with top10 as (

    select * from {{ ref('mart_top10_semanal') }}

)

select
    inicio_semana,
    tema,
    count(distinct id_articulo)::int as articulos_en_top10,
    sum(visitas) as visitas_tema,
    count(*) over (partition by tema)::int as semanas_en_top10
from top10
group by inicio_semana, tema
