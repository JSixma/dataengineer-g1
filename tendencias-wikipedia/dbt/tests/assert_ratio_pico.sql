-- Test singular: el ratio de un pico siempre debe superar el factor configurado.
select *
from {{ ref('mart_tendencias') }}
where ratio_pico < {{ var('factor_pico') }}
