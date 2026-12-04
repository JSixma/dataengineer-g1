-- Vista BI: articulos que se dispararon de un dia para otro.
select
    id_articulo,
    titulo,
    tema,
    fecha,
    visitas_dia_anterior,
    visitas,
    ratio_diario
from {{ ref('mart_picos_diarios') }}
