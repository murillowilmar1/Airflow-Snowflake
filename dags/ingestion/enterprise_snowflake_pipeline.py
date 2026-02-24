from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.utils.task_group import TaskGroup
from datetime import timedelta

default_args = {
    "owner": "data_engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="enterprise_modern_data_platform",
    default_args=default_args,
    start_date=days_ago(1),
    schedule_interval=None,
    catchup=False,
    tags=["enterprise", "snowflake", "parallel"],
) as dag:

    # ==========================================================
    # 1️⃣ INPUT LAYER (Simulación tablas fuente)
    # ==========================================================

    create_input_tables = SnowflakeOperator(
        task_id="create_input_tables",
        snowflake_conn_id="snowflakeconn",
        sql="""
        CREATE OR REPLACE TABLE INPUT_CUSTOMERS (
            customer_id INT,
            full_name STRING,
            email STRING,
            country STRING
        );

        CREATE OR REPLACE TABLE INPUT_PRODUCTS (
            product_id INT,
            product_name STRING,
            category STRING,
            price FLOAT
        );

        CREATE OR REPLACE TABLE INPUT_ORDERS (
            order_id INT,
            customer_id INT,
            order_date TIMESTAMP
        );

        CREATE OR REPLACE TABLE INPUT_ORDER_ITEMS (
            order_id INT,
            product_id INT,
            quantity INT
        );
        """
    )

    insert_input_data = SnowflakeOperator(
        task_id="insert_input_data",
        snowflake_conn_id="snowflakeconn",
        sql="""
        INSERT INTO INPUT_CUSTOMERS VALUES
        (1,'juan perez ','juan@email.com','usa'),
        (2,'Maria Lopez','maria@email.com','mexico');

        INSERT INTO INPUT_PRODUCTS VALUES
        (10,'Laptop','tech',1000),
        (20,'Mouse','tech',50);

        INSERT INTO INPUT_ORDERS VALUES
        (100,1,CURRENT_TIMESTAMP),
        (101,2,CURRENT_TIMESTAMP);

        INSERT INTO INPUT_ORDER_ITEMS VALUES
        (100,10,1),
        (100,20,2),
        (101,20,3);
        """
    )

    # ==========================================================
    # 2️⃣ RAW LAYER (Paralelo)
    # ==========================================================

    with TaskGroup("raw_layer") as raw_layer:

        raw_customers = SnowflakeOperator(
            task_id="raw_customers",
            snowflake_conn_id="snowflakeconn",
            sql="CREATE OR REPLACE TABLE RAW_CUSTOMERS AS SELECT * FROM INPUT_CUSTOMERS;"
        )

        raw_products = SnowflakeOperator(
            task_id="raw_products",
            snowflake_conn_id="snowflakeconn",
            sql="CREATE OR REPLACE TABLE RAW_PRODUCTS AS SELECT * FROM INPUT_PRODUCTS;"
        )

        raw_orders = SnowflakeOperator(
            task_id="raw_orders",
            snowflake_conn_id="snowflakeconn",
            sql="CREATE OR REPLACE TABLE RAW_ORDERS AS SELECT * FROM INPUT_ORDERS;"
        )

        raw_order_items = SnowflakeOperator(
            task_id="raw_order_items",
            snowflake_conn_id="snowflakeconn",
            sql="CREATE OR REPLACE TABLE RAW_ORDER_ITEMS AS SELECT * FROM INPUT_ORDER_ITEMS;"
        )

    # ==========================================================
    # 3️⃣ STAGING LAYER (Normalización y limpieza)
    # ==========================================================

    with TaskGroup("staging_layer") as staging_layer:

        stg_customers = SnowflakeOperator(
            task_id="stg_customers",
            snowflake_conn_id="snowflakeconn",
            sql="""
            CREATE OR REPLACE TABLE STG_CUSTOMERS AS
            SELECT
                customer_id,
                TRIM(UPPER(full_name)) AS customer_name,
                LOWER(email) AS email,
                UPPER(country) AS country
            FROM RAW_CUSTOMERS;
            """
        )

        stg_products = SnowflakeOperator(
            task_id="stg_products",
            snowflake_conn_id="snowflakeconn",
            sql="""
            CREATE OR REPLACE TABLE STG_PRODUCTS AS
            SELECT
                product_id,
                INITCAP(product_name) AS product_name,
                UPPER(category) AS category,
                price
            FROM RAW_PRODUCTS;
            """
        )

        stg_orders = SnowflakeOperator(
            task_id="stg_orders",
            snowflake_conn_id="snowflakeconn",
            sql="CREATE OR REPLACE TABLE STG_ORDERS AS SELECT * FROM RAW_ORDERS;"
        )

        stg_order_items = SnowflakeOperator(
            task_id="stg_order_items",
            snowflake_conn_id="snowflakeconn",
            sql="CREATE OR REPLACE TABLE STG_ORDER_ITEMS AS SELECT * FROM RAW_ORDER_ITEMS;"
        )

    # ==========================================================
    # 4️⃣ INTERMEDIATE LAYER (Joins complejos)
    # ==========================================================

    int_sales = SnowflakeOperator(
        task_id="int_sales",
        snowflake_conn_id="snowflakeconn",
        sql="""
        CREATE OR REPLACE TABLE INT_SALES AS
        SELECT
            o.order_id,
            c.customer_name,
            c.country,
            p.product_name,
            p.category,
            oi.quantity,
            p.price,
            oi.quantity * p.price AS total_amount,
            o.order_date
        FROM STG_ORDERS o
        JOIN STG_CUSTOMERS c ON o.customer_id = c.customer_id
        JOIN STG_ORDER_ITEMS oi ON o.order_id = oi.order_id
        JOIN STG_PRODUCTS p ON oi.product_id = p.product_id;
        """
    )

    # ==========================================================
    # 5️⃣ MARTS (Dimensiones en paralelo + Fact)
    # ==========================================================

    with TaskGroup("marts_layer") as marts_layer:

        dim_customers = SnowflakeOperator(
            task_id="dim_customers",
            snowflake_conn_id="snowflakeconn",
            sql="""
            CREATE OR REPLACE TABLE DIM_CUSTOMERS AS
            SELECT DISTINCT customer_name, country
            FROM INT_SALES;
            """
        )

        dim_products = SnowflakeOperator(
            task_id="dim_products",
            snowflake_conn_id="snowflakeconn",
            sql="""
            CREATE OR REPLACE TABLE DIM_PRODUCTS AS
            SELECT DISTINCT product_name, category, price
            FROM INT_SALES;
            """
        )

        fact_sales = SnowflakeOperator(
            task_id="fact_sales",
            snowflake_conn_id="snowflakeconn",
            sql="""
            CREATE OR REPLACE TABLE FACT_SALES AS
            SELECT
                customer_name,
                product_name,
                SUM(quantity) AS total_quantity,
                SUM(total_amount) AS revenue
            FROM INT_SALES
            GROUP BY customer_name, product_name;
            """
        )

        [dim_customers, dim_products] >> fact_sales

    # ==========================================================
    # ORQUESTACIÓN
    # ==========================================================

    create_input_tables >> insert_input_data >> raw_layer
    raw_layer >> staging_layer
    staging_layer >> int_sales
    int_sales >> marts_layer