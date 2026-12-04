-- Test singular: un pico diario debe duplicar (o mas) el dia anterior.
select *
from {{ ref('mart_picos_diarios') }}
where ratio_diario < 2
