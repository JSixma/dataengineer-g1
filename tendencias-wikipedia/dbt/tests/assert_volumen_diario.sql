-- Test singular: cada dia cargado debe tener un volumen razonable.
-- La API devuelve hasta 1000 articulos; con menos de 500 algo se cargo a medias.
select
    fecha,
    count(*) as articulos
from {{ ref('stg_pageviews') }}
group by fecha
having count(*) < 500
