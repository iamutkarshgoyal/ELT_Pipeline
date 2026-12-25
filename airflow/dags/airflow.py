from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

def print_message():
    print("This is a Python task")

with DAG(
    dag_id="elt_pipeline_dag",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    tags=["learning"]
) as dag:

    extract_load = BashOperator(
        task_id="extract_and_load",
        bash_command="python /opt/airflow/data_ingestion/main.py"
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/airflow/dbt_project/weather_data && dbt run"
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/airflow/dbt_project/weather_data && dbt test"
    )

    extract_load >> dbt_run >> dbt_test