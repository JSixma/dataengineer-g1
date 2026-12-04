"""DAG del proyecto final: Wikipedia Trends.

Flujo diario:
  1. Ingesta        -> API/respaldo -> raw.pageviews_top (Bronze)
  2. dbt seed       -> temas.csv y espacios.csv
  3. dbt staging    -> vistas stg_* (Silver)
  4. dbt marts      -> dimensiones, hecho y marts (Gold)
  5. dbt bi         -> vistas finales en espanol
  6. dbt test       -> pruebas de calidad

Para un backfill:  airflow dags backfill wikipedia_trends -s 2026-11-22 -e 2026-11-28
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

DBT_DIR = "/opt/airflow/dbt"
DBT = f"cd {DBT_DIR} && dbt"

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


def ingest_day(**context) -> None:
    """Carga un solo dia (la fecha logica de la corrida) en Bronze."""
    from ingestion.pipeline import run_ingestion

    ds = context["ds"]
    summary = run_ingestion(ds, ds)
    print(summary.as_dict())
    if summary.failed:
        raise RuntimeError(f"Fallaron {summary.failed} dias en la ingesta: {summary.as_dict()}")


with DAG(
    dag_id="wikipedia_trends",
    description="ELT diario de tendencias de Wikipedia en espanol",
    default_args=default_args,
    start_date=datetime(2026, 11, 22),
    schedule="@daily",
    catchup=True,
    max_active_runs=1,
    tags=["proyecto-final", "wikipedia", "dbt"],
    doc_md=__doc__,
) as dag:

    ingesta = PythonOperator(
        task_id="ingesta_bronze",
        python_callable=ingest_day,
    )

    dbt_seed = BashOperator(
        task_id="dbt_seed",
        bash_command=f"{DBT} seed --profiles-dir .",
    )

    dbt_staging = BashOperator(
        task_id="dbt_staging_silver",
        bash_command=f"{DBT} run --select staging --profiles-dir .",
    )

    dbt_marts = BashOperator(
        task_id="dbt_marts_gold",
        bash_command=f"{DBT} run --select marts --profiles-dir .",
    )

    dbt_bi = BashOperator(
        task_id="dbt_bi_vistas",
        bash_command=f"{DBT} run --select bi --profiles-dir .",
    )

    dbt_test = BashOperator(
        task_id="dbt_test_calidad",
        bash_command=f"{DBT} test --profiles-dir .",
    )

    ingesta >> dbt_seed >> dbt_staging >> dbt_marts >> dbt_bi >> dbt_test
