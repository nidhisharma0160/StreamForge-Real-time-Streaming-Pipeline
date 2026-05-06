from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'hourly_ingestion',
    default_args=default_args,
    description='Run Spark structured streaming ingestion hourly',
    schedule_interval=timedelta(hours=1),
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['ingestion', 'spark'],
) as dag:

    # The spark-submit command runs inside the airflow container which has pyspark installed
    # We submit to the spark master running in the 'spark' container
    ingest_task = SparkSubmitOperator(
        task_id='ingest_kafka_to_iceberg',
        application='/opt/airflow/src/spark/ingest_kafka_to_iceberg.py',
        conn_id='spark_default',
        conf={
            'spark.master': 'spark://spark:7077',
            'spark.driver.memory': '1g',
            'spark.executor.memory': '1g'
        },
        packages='org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.spark:spark-token-provider-kafka-0-10_2.12:3.5.1,org.apache.kafka:kafka-clients:3.4.1,org.apache.commons:commons-pool2:2.11.1'
    )

    ingest_task
