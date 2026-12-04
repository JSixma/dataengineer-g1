-- Tabla de hechos: el grano es proyecto + articulo + dia.
-- Cada fila responde "cuantas visitas tuvo este articulo este dia".
-- Solo entran articulos (namespace 0): Portada, Especial:Buscar y Anexos
-- no son articulos de conocimiento y distorsionan las tendencias.
select
    a.id_articulo,
    d.id_fecha,
    f.fecha,
    f.proyecto,
    f.visitas,
    f.posicion,
    f.posicion <= 10 as en_top10
from {{ ref('stg_pageviews') }} f
inner join {{ ref('dim_articulo') }} a
    on f.proyecto = a.proyecto
   and f.titulo_normalizado = a.titulo_normalizado
inner join {{ ref('dim_fecha') }} d
    on f.fecha = d.fecha
where f.id_espacio = 0
