-- Vista BI: visitas diarias listas para Power BI / Excel / SQL.
select
    id_articulo,
    id_fecha,
    fecha,
    proyecto,
    visitas,
    posicion,
    en_top10
from {{ ref('fact_visitas_diarias') }}
