from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'daily_dbt_run',
    default_args=default_args,
    description='Run dbt models and Great Expectations validation daily',
    schedule_interval=timedelta(days=1),
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['dbt', 'validation', 'gold'],
) as dag:

    # Run dbt
    dbt_run = BashOperator(
        task_id='dbt_run',
        bash_command='cd /opt/airflow/dbt_project && dbt run --profiles-dir .',
    )

    # Run Great Expectations
    ge_validate = BashOperator(
        task_id='great_expectations_validate',
        bash_command='python /opt/airflow/great_expectations/validate.py',
    )

    dbt_run >> ge_validate
