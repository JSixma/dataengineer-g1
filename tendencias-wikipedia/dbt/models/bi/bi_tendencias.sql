-- Vista BI: episodios de tendencia.
select
    id_articulo,
    titulo,
    tema,
    fecha_inicio,
    fecha_fin,
    dias,
    visitas_pico,
    ratio_pico
from {{ ref('mart_tendencias') }}
