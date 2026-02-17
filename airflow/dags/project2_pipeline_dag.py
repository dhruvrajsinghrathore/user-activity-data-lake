"""
Apache Airflow DAG for Project2 Analytics Pipeline.
Runs Bronze → Silver → Gold → Mongo sync by docker exec into project2-spark-client.
Uses same network as MinIO/MongoDB so Spark jobs connect via minio:9000, mongodb:27017.
"""
from datetime import timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.models import Variable
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'data-engineering',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
    'start_date': days_ago(7),
}

dag = DAG(
    'project2_analytics_pipeline',
    default_args=default_args,
    description='Project2 Data Lake: Bronze → Silver → Gold → MongoDB (via docker exec spark-client)',
    schedule_interval='0 2 * * *',
    max_active_runs=1,
    tags=['analytics', 'data-lake', 'project2'],
)

SPARK_CLIENT = Variable.get('spark_client_container', 'project2-spark-client')
PACKAGES = "io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4"
SPARK_CONF = (
    "--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension "
    "--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog "
    "--conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 "
    "--conf spark.hadoop.fs.s3a.access.key=minioadmin "
    "--conf spark.hadoop.fs.s3a.secret.key=minioadmin "
    "--conf spark.hadoop.fs.s3a.path.style.access=true"
)

def docker_exec_spark(job_name: str) -> str:
    return f'docker exec {SPARK_CLIENT} spark-submit --packages "{PACKAGES}" {SPARK_CONF} /workspace/spark-jobs/{job_name}'


bronze_task = BashOperator(
    task_id='bronze_ingestion',
    bash_command=f'echo "Bronze at $(date)" && {docker_exec_spark("01_bronze.py")} && echo "Bronze done"',
    dag=dag,
)

silver_task = BashOperator(
    task_id='silver_transformation',
    bash_command=f'echo "Silver at $(date)" && {docker_exec_spark("02_silver.py")} && echo "Silver done"',
    dag=dag,
)

gold_task = BashOperator(
    task_id='gold_aggregations',
    bash_command=f'echo "Gold at $(date)" && {docker_exec_spark("03_gold.py")} && echo "Gold done"',
    dag=dag,
)

mongo_sync_task = BashOperator(
    task_id='mongo_sync',
    bash_command=f'echo "Mongo sync at $(date)" && {docker_exec_spark("04_sync_mongo.py")} && echo "Mongo sync done"',
    dag=dag,
)

health_check_task = BashOperator(
    task_id='health_check',
    bash_command='echo "Pipeline complete at $(date)"',
    dag=dag,
)

bronze_task >> silver_task >> gold_task >> mongo_sync_task >> health_check_task
