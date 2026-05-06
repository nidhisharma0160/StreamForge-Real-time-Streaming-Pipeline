from datetime import datetime
from dateutil.relativedelta import relativedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
}

with DAG(
    'monthly_archive',
    default_args=default_args,
    description='A DAG to run a monthly data archive/compaction job',
    schedule_interval='@monthly',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['archive', 'maintenance'],
) as dag:

    # Example of a bash operator that might run a Spark submit to compact Iceberg tables
    archive_task = BashOperator(
        task_id='archive_iceberg_data',
        bash_command='echo "Archiving and compacting Iceberg tables for the previous month..."'
    )

    archive_task
