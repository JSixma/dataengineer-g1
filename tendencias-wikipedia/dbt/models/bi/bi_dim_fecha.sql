-- Vista BI: calendario.
select
    id_fecha,
    fecha,
    anio,
    mes,
    dia,
    inicio_semana,
    dia_semana,
    es_fin_de_semana
from {{ ref('dim_fecha') }}
