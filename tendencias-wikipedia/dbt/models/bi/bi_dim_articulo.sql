-- Vista BI: dimension de articulos con nombres en espanol.
select
    id_articulo,
    proyecto,
    titulo,
    tema,
    espacio,
    primera_fecha,
    ultima_fecha
from {{ ref('dim_articulo') }}
