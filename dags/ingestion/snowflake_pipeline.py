from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from datetime import timedelta

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="snowflake_raw_pipeline",
    default_args=default_args,
    description="Pipeline RAW hacia Snowflake",
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=["snowflake", "raw"],
) as dag:

    create_table = SnowflakeOperator(
        task_id="create_raw_table",
        snowflake_conn_id="snowflakeconn",
        sql="""
        CREATE TABLE IF NOT EXISTS SNOWFLAKE_DBT_TEST.DBT_SCHEMA.RAW_CUSTOMERS (
            ID INT,
            NAME STRING,
            CREATED_AT TIMESTAMP
        );
        """,
    )

    insert_data = SnowflakeOperator(
        task_id="insert_sample_data",
        snowflake_conn_id="snowflakeconn",
        sql="""
        INSERT INTO SNOWFLAKE_DBT_TEST.DBT_SCHEMA.RAW_CUSTOMERS
        VALUES (1, 'Juan', CURRENT_TIMESTAMP),
               (2, 'Maria', CURRENT_TIMESTAMP);
        """,
    )

    create_table >> insert_data