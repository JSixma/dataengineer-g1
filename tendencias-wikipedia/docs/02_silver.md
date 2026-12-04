# Silver — capa `staging`

**Nombre físico:** schema `analytics`, modelos `stg_*` (vistas de dbt)
**Carpeta:** `dbt/models/staging/`
**Materialización:** `view`

## Qué hace

Abre el JSON de Bronze, lo tipa, normaliza el título y deduplica. **No filtra** ni
agrega: eso es responsabilidad de Gold.

| Modelo | Grano | Qué resuelve |
|---|---|---|
| `stg_pageviews` | proyecto + artículo + día | `jsonb_array_elements`, `make_date`, `visitas::bigint`, `posicion::int`, título sin `_`, namespace y deduplicación. |
| `stg_articulos` | proyecto + artículo | Primera/última fecha y asignación de tema con `seeds/temas.csv`. |
| `stg_fechas` | día | Calendario completo entre la primera y la última fecha. |

## Transformaciones clave

1. **Abrir el JSON:**

```sql
cross join lateral jsonb_array_elements(o.payload -> 'items') as item
cross join lateral jsonb_array_elements(i.item_json -> 'articles') as articulo
```

2. **Normalizar el título:** `trim(replace(article, '_', ' '))`.

3. **Asignar namespace:** se compara el prefijo antes de `:` con `seeds/espacios.csv`.
   Si no coincide, es artículo (`id_espacio = 0`).

4. **Asignar tema:** se busca cada palabra clave de `seeds/temas.csv` dentro del título;
   gana la de menor `prioridad`. Si no hay coincidencia, `otros`.

5. **Deduplicar:** `row_number()` por `(proyecto, titulo_normalizado, fecha)`, quedándose
   con la carga más reciente.

## Cómo inspeccionarla

```sql
-- Una fila por artículo y día
select * from analytics.stg_pageviews limit 10;

-- Cobertura por día
select fecha, count(*) from analytics.stg_pageviews group by fecha order by fecha;

-- Temas asignados
select tema, count(*) from analytics.stg_articulos group by tema order by 2 desc;
```

## Decisiones

- **No se filtra Portada/Especial en Silver.** Se conservan para auditoría; el filtro de
  namespace 0 se aplica en el hecho (Gold).
- **No se agrega en Silver.** Las sumas semanales y los promedios móviles viven en marts.
- **Los seeds son la regla de negocio.** Cambiar un tema no exige tocar SQL: se edita
  `temas.csv`, se corre `dbt seed` y se reconstruye.
