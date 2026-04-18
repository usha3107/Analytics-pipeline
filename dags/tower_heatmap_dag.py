from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'retries': 0,
}

with DAG(
    'tower_utilization_heatmap_dag',
    default_args=default_args,
    schedule_interval=None,
    catchup=False
) as dag:
    
    run_id = "{{ dag_run.conf.get('run_id', 'manual_run') }}"
    
    spark_job = SparkSubmitOperator(
        task_id='submit_spark_job',
        conn_id='spark_default',
        application='/opt/airflow/jobs/tower_heatmap.py',
        application_args=['/data/cdr_data.csv', run_id],
        name='tower_utilization_heatmap_dag'
    )
