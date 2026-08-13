import os
import sys
from datetime import timedelta
from pathlib import Path

import pendulum
import pse_fetch
from airflow.decorators import dag, task
from airflow.providers.standard.operators.bash import BashOperator

INCLUDE = Path("/usr/local/airflow/include")
if str(INCLUDE) not in sys.path:
    sys.path.insert(0, str(INCLUDE))


@dag(
    schedule="0 17 * * *",
    start_date=pendulum.datetime(2024, 6, 14, tz="Europe/Warsaw"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": True,
    },
    tags=["pse"],
)
def pse_daily():

    @task
    def extract():
        os.chdir(INCLUDE)
        pse_fetch.update_all()

    @task
    def load():
        os.chdir(INCLUDE)
        pse_fetch.load_to_databricks()

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            "cd /usr/local/airflow/include/dbt && "
            "dbt build --target prod --profiles-dir ."
        ),
    )

    extract() >> load() >> dbt_build


pse_daily()
