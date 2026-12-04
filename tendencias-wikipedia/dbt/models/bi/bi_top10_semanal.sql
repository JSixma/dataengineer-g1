-- Vista BI: top 10 por semana.
select
    inicio_semana,
    posicion_semana as posicion,
    id_articulo,
    titulo,
    tema,
    visitas,
    dias_en_top10,
    semanas_en_top10
from {{ ref('mart_top10_semanal') }}
