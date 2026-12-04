-- Vista BI: temas que se repiten en el top 10.
select
    inicio_semana,
    tema,
    articulos_en_top10,
    visitas_tema,
    semanas_en_top10
from {{ ref('mart_temas_semanales') }}
