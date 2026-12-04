-- Dimension: un registro por articulo, con su tema y su espacio.
-- La clave es un md5 estable: el mismo articulo siempre tiene el mismo id.
select
    md5(proyecto || '|' || titulo_normalizado) as id_articulo,
    proyecto,
    titulo,
    titulo_normalizado,
    id_espacio,
    espacio,
    tema,
    primera_fecha,
    ultima_fecha
from {{ ref('stg_articulos') }}
