# Calidad y pruebas

**56 tests de dbt + 8 tests de pytest.** Se ejecutan con `dbt build`, `dbt test` o
`pytest`; si un test de dbt falla, el comando termina en error y el DAG se detiene.

## Tests de dbt (`dbt/models/schema.yml`)

| Tipo | Dónde se aplica | Qué protege |
|---|---|---|
| `not_null` | claves y medidas | Campos clave completos. |
| `unique` | dimensiones y seeds | Sin duplicados. |
| `relationships` | hecho → dimensiones; marts → `dim_articulo` | Integridad referencial. |
| `accepted_values` | `en_top10` | Solo `true`/`false`. |

## Tests singulares (`dbt/tests/`)

| Test | Regla |
|---|---|
| `assert_grano_fact` | Una fila por proyecto + artículo + fecha. |
| `assert_visitas_no_negativas` | `visitas >= 0`. |
| `assert_posicion_valida` | `1 <= posicion <= 1000`. |
| `assert_sin_fechas_futuras` | `fecha <= current_date`. |
| `assert_temas_validos` | El tema existe en `temas.csv` o es `otros`. |
| `assert_volumen_diario` | Al menos 500 artículos por día. |
| `assert_top10_unicidad` | Una posición por semana. |
| `assert_top10_maximo` | Máximo 10 filas por semana. |
| `assert_ratio_pico` | `ratio_pico >= 3`. |
| `assert_ratio_diario` | `ratio_diario >= 2`. |

## Frescura

`dbt/models/staging/sources.yml` declara `loaded_at_field: extracted_at` y avisa si
Bronze tiene más de **2 días** sin actualizarse. Se consulta con:

```bash
dbt source freshness --profiles-dir .
```

## pytest (`tests/test_wikimedia.py`)

8 pruebas sin red: rango de fechas, ruta de respaldo, contrato válido, proyecto
equivocado, visitas negativas, lista vacía y lectura de un respaldo temporal.

```bash
uv run pytest -q
```

## Resultado de la corrida de referencia

```text
dbt build
Done. PASS=75 WARN=0 ERROR=0 SKIP=0 TOTAL=75
```

75 = 2 seeds + 17 modelos + 56 tests. Todos en verde con los 7 días de respaldo.

## Si un test falla

1. dbt no construye los modelos que dependen del test.
2. La tarea de Airflow termina en `failed`.
3. El README y el log indican qué regla se rompió.
4. Se corrige el dato o la regla y se vuelve a correr; Bronze no se toca.
