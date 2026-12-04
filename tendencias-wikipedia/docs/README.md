# Documentación por capas — Tendencias Wikipedia

Este proyecto usa la **arquitectura medallion**. Los nombres físicos cambian según la
herramienta, pero el concepto es el mismo:

| Capa | Nombre físico en este proyecto | Dónde vive | Qué contiene |
|---|---|---|---|
| **Bronze** | `raw` | PostgreSQL, schema `raw` | El JSON de la API tal cual llegó. |
| **Silver** | `staging` | dbt, `dbt/models/staging/` | JSON abierto, tipado, normalizado y deduplicado. |
| **Gold** | `marts` | dbt, `dbt/models/marts/` | Modelo estrella y agregados de negocio. |
| **Consumo** | `bi` | dbt, `dbt/models/bi/` | Vistas en español para Power BI / SQL. |

## Índice

1. [Bronze — `raw`](01_bronze.md)
2. [Silver — `staging`](02_silver.md)
3. [Gold — `marts`](03_gold.md)
4. [Calidad y pruebas](04_calidad.md)

## ¿Por qué no hay carpetas llamadas `bronze/`, `silver/` y `gold/`?

Porque en este stack los nombres físicos son los que entiende cada herramienta:

- **Bronze** no es un modelo de dbt: es una **tabla de PostgreSQL** creada por
  `docker/initdb/01_init.sql`. Su nombre es `raw.pageviews_top`. dbt la declara como
  *source* en `dbt/models/staging/sources.yml`.
- **Silver** son las **vistas** `stg_*` de dbt.
- **Gold** son las **tablas** `dim_*`, `fact_*` y `mart_*` de dbt.

Si renombrara las carpetas a `bronze/`, `silver/` y `gold/`, dbt seguiría funcionando,
pero perdería la convención `staging`/`marts` de dbt. La arquitectura es idéntica; solo
cambia el rótulo. Esta tabla es el puente entre ambos lenguajes y está repetida en el
README principal.
