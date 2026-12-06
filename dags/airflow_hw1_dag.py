from sqlalchemy import text, inspect
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

import pandas as pd
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

start_date = datetime(2026, 12, 6)

POSTGRES_CONN_ID = "postgresql_conn"
BASE_URL = "https://raw.githubusercontent.com/erkansirin78/datasets/master/retail_db"

default_args = {
    "owner": "airflow",
    "start_date": start_date,
    "retries": 1,
    "retry_delay": timedelta(seconds=5)
}


def load_csv_to_postgres(file_name, table_name):

    url = f"{BASE_URL}/{file_name}"

    df = pd.read_csv(url)

    df.columns = df.columns.str.lower()

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

    engine = hook.get_sqlalchemy_engine()

    try:
        with engine.begin() as conn:

            if inspect(conn).has_table(table_name, schema="staging"):

                conn.execute(
                    text(f'TRUNCATE TABLE staging."{table_name}";')
                )

            df.to_sql(
                name=table_name,
                con=conn,
                schema="staging",
                if_exists="append",
                index=False,
                chunksize=1000
            )

        print(f"{len(df)} rows loaded into staging.{table_name}")

    finally:
        engine.dispose()


with DAG(
        dag_id="airflow_hw1_dag",
        default_args=default_args,
        schedule="@hourly",
        catchup=False,
        max_active_runs=1
) as dag:
    t1 = SQLExecuteQueryOperator(
        task_id="create_staging_schema",
        conn_id=POSTGRES_CONN_ID,
        sql="CREATE SCHEMA IF NOT EXISTS staging;"
    )

    t2 = PythonOperator(
        task_id="load_orders",
        python_callable=load_csv_to_postgres,
        op_kwargs={
            "file_name": "orders.csv",
            "table_name": "orders"
        }
    )

    t3 = PythonOperator(
        task_id="load_order_items",
        python_callable=load_csv_to_postgres,
        op_kwargs={
            "file_name": "order_items.csv",
            "table_name": "order_items"
        }
    )

    t4 = PythonOperator(
        task_id="load_products",
        python_callable=load_csv_to_postgres,
        op_kwargs={
            "file_name": "products.csv",
            "table_name": "products"
        }
    )

    t5 = SQLExecuteQueryOperator(
        task_id="create_serving_schema",
        conn_id=POSTGRES_CONN_ID,
        sql="CREATE SCHEMA IF NOT EXISTS serving;"
    )

    t6 = SQLExecuteQueryOperator(
        task_id="create_product_status_view",
        conn_id=POSTGRES_CONN_ID,
        sql="""
            CREATE OR REPLACE VIEW serving.v_product_status_track AS
            SELECT
                o.orderid,
                o.orderdate,
                o.ordercustomerid,
                o.orderstatus,
                oi.orderitemname,
                oi.orderitemquantity,
                oi.orderitemsubtotal,
                oi.orderitemproductprice,
                p.productid,
                p.productcategoryid,
                p.productname,
                p.productdescription,
                p.productprice,
                p.productimage
            FROM staging.orders AS o
            INNER JOIN staging.order_items AS oi
                ON o.orderid = oi.orderitemorderid
            INNER JOIN staging.products AS p
                ON oi.orderitemproductid = p.productid;
        """
    )

    t1 >> t2 >> t3 >> t4 >> t5 >> t6