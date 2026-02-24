from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime

from functions.ingestion_functions import generate_sample_csv


with DAG(
    dag_id="snowflake_ingestion_dag",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["ingestion", "snowflake"],
) as dag:

    generate_file = PythonOperator(
        task_id="generate_csv",
        python_callable=generate_sample_csv,
    )

    verify_file = BashOperator(
        task_id="verify_file",
        bash_command="ls -l /opt/airflow/dags/ingestion",
    )

    generate_file >> verify_file