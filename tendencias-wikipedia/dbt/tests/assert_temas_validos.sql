-- Test singular: todo tema asignado debe existir en el seed temas.csv.
select distinct tema
from {{ ref('dim_articulo') }}
where tema not in (select tema from {{ ref('temas') }})
  and tema <> 'otros'
