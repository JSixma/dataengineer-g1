-- ============================================================
-- Las 3 preguntas del proyecto, respondidas con SQL.
-- Ejecuta estos SELECT en DBeaver / pgAdmin / psql contra la
-- base "wikipedia", schema "analytics" (o "bi").
-- ============================================================

-- Pregunta 1: ¿Qué temas se repiten en el top 10 cada semana?
-- "semanas_en_top10" = en cuantas semanas el tema metio algun articulo.
select
    tema,
    count(*)              as semanas_en_top10,
    sum(articulos_en_top10) as apariciones_totales,
    sum(visitas_tema)     as visitas_totales
from analytics.bi_temas_semanales
group by tema
order by semanas_en_top10 desc, visitas_totales desc;


-- Pregunta 2: ¿Qué artículos se dispararon de un día para el otro?
-- Un pico diario = al menos 2x las visitas del día calendario anterior.
select
    fecha,
    titulo,
    tema,
    visitas_dia_anterior,
    visitas,
    ratio_diario
from analytics.bi_picos_diarios
order by ratio_diario desc, visitas desc
limit 20;


-- Pregunta 3: ¿Cuántos días dura una tendencia?
-- Un episodio agrupa picos consecutivos del mismo artículo.
select
    titulo,
    tema,
    fecha_inicio,
    fecha_fin,
    dias,
    visitas_pico,
    ratio_pico
from analytics.bi_tendencias
order by dias desc, visitas_pico desc;


-- Resumen: duración media y máxima de las tendencias detectadas.
select
    count(*)                    as episodios,
    round(avg(dias), 1)         as dias_promedio,
    max(dias)                   as dias_maximo,
    round(avg(ratio_pico), 2)   as ratio_pico_promedio
from analytics.bi_tendencias;
