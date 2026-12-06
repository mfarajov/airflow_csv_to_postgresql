# Airflow: CSV → PostgreSQL with Hourly Refresh

## Create the required directories

```bash
mkdir -p dags logs plugins config
```

## Configure Docker Compose and initialize Airflow

### Create the `.env` file

```bash
echo "AIRFLOW_UID=$(id -u)" > .env
echo "DOCKER_GID=$(getent group docker | cut -d: -f3)" >> .env
```

- `AIRFLOW_UID=1000`
- `DOCKER_GID=130`

- **`AIRFLOW_UID`** — Ensures Airflow containers can create files with the appropriate Linux user ownership.
- **`DOCKER_GID`** — Allows Airflow to access the host's Docker socket when required.

### Start Docker

```bash
systemctl --user start docker-desktop
docker ps
```

### Build the custom Airflow image

The build executes the instructions in the Dockerfile.

```bash
docker compose build
```

```bash
docker images
```

![Build custom Airflow image](screenshots/build_custom_airflow_image.png)

![Docker images](screenshots/docker_images.png)

### Inspect the Airflow configuration

Before starting Airflow services, we need to initialize its configuration and metadata database.

```bash
docker compose run --rm airflow-cli airflow config list

ls -lh config/
```

![airflow_cfg](screenshots/airflow_cfg.png)

### Initialize the Airflow metadata database

```bash
docker compose up airflow-init
```

This command will:

- Start the PostgreSQL 16 container.
- Initialize the Airflow metadata database.
- Apply database migrations.
- Create the default Airflow administrator account.
- Configure directory permissions.

```bash
docker compose ps -a
```

![docker_compose_ps](screenshots/docker_compose_ps.png)

### Start the Docker Compose environment

```bash
docker compose up -d
```

![docker_compose_up_d](screenshots/docker_compose_up_d.png)

```bash
docker compose ps --format "table {{.Name}}\t{{.Status}}\t{{.Ports}}"
```

![verify](screenshots/verify.png)

### Sign in to Airflow

Open the Airflow UI at <http://localhost:8081>.

For a fresh setup, sign in with username `airflow` and password `your_password`.

Airflow dashboard confirms that all core components are healthy:

- Metadata Database
- Scheduler
- Triggerer
- DAG Processor

![airflow_ui](screenshots/airflow_ui.png)

## Set up the PostgreSQL target database

Connect to PostgreSQL.

```bash
docker compose exec postgres psql -U airflow
```

- Create the database
- Connect to the new database
- Create the database user
- Grant the required permissions
- Grant schema-level permissions:

```sql
CREATE DATABASE traindb;
\c traindb
CREATE USER train WITH ENCRYPTED PASSWORD 'your_password';
GRANT ALL PRIVILEGES ON DATABASE traindb TO train;
GRANT ALL PRIVILEGES ON SCHEMA public TO train;
\l
```

- List databases
- List users and roles:
- Quit

```sql
\l
\du
\q
```

![create_connect_to_database](screenshots/create_connect_to_database.png)

### Test the new user

```bash
docker compose exec postgres psql -U train -d traindb
```

```sql
SELECT current_database(), current_user;
\q
```

![test_new_user](screenshots/test_new_user.png)

## Register the PostgreSQL connection in Airflow

Now we need to establish a connection between Airflow and our PostgreSQL database.

Open Airflow at <http://localhost:8081>.

- Admin → Connections → Add Connection
- Enter `your_password` for the PostgreSQL user `train`.

![airflow_posgresql_conn](screenshots/airflow_posgresql_conn.png)

### Test the PostgreSQL connection

```bash
docker compose exec airflow-scheduler airflow connections test postgresql_conn
```

![test_connection](screenshots/test_connection.png)

## Download the three CSV files

The dataset contains orders, order items, and products.

```bash
mkdir -p data

curl -fL -o data/orders.csv https://raw.githubusercontent.com/erkansirin78/datasets/master/retail_db/orders.csv
curl -fL -o data/order_items.csv https://raw.githubusercontent.com/erkansirin78/datasets/master/retail_db/order_items.csv
curl -fL -o data/products.csv https://raw.githubusercontent.com/erkansirin78/datasets/master/retail_db/products.csv

ls -lh data/
```

![download_3_csv_files](screenshots/download_3_csv_files.png)

![explore_files](screenshots/explore_files.png)

## Define the DAG

### Define task 1

`airflow_hw1_dag.py`

```python
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


start_date = datetime(2026, 12, 6)

POSTGRES_CONN_ID = "postgresql_conn"

default_args = {
    "owner": "airflow",
    "start_date": start_date,
    "retries": 1,
    "retry_delay": timedelta(seconds=5)
}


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
```

Verify that Airflow recognizes the DAG

```bash
docker compose exec airflow-scheduler airflow dags list
```

Also check for import errors:

```bash
docker compose exec airflow-scheduler airflow dags list-import-errors
```

![verify_dag](screenshots/verify_dag.png)

![airflow_ui_dag](screenshots/airflow_ui_dag.png)

For loading CSV data into PostgreSQL, we will use three technologies:

- PythonOperator — executes our Python function.
- Pandas — downloads and reads the CSV data.
- PostgresHook — retrieves the PostgreSQL connection configured in Airflow.

### Define tasks 2 through 6

`airflow_hw1_dag.py`

```python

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
        df.to_sql(
            name=table_name,
            con=engine,
            schema="staging",
            if_exists="append",
            index=False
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

```

### Implement an idempotent hourly refresh

We need to improve our load_csv_to_postgres() function because:

- if_exists="append" alone would create duplicate records every hour.
- if_exists="replace" would conflict with the dependent PostgreSQL view.
- A transactional TRUNCATE + INSERT approach will allow us to refresh the data without dropping the existing tables or breaking the view.

We will use the third approach.
At the top of airflow_hw1_dag.py, adding:

```python
from sqlalchemy import text, inspect
```

Replace your entire existing load_csv_to_postgres() function with the following:

```python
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

```

TRUNCATE removes all rows while preserving the table structure and its relationship with the SQL view.

## Trigger and execute the DAG

We have now implemented all six tasks, configured hourly scheduling and added idempotency to prevent duplicate records.

![dag_graph_success](screenshots/dag_graph_success.png)

## Verify PostgreSQL tables and view

### Connect to PostgreSQL

```bash
docker compose exec postgres psql -U train -d traindb
```

![connect_to_postgresql](screenshots/connect_to_postgresql.png)

### Check the number of records

![check_number_of_records](screenshots/check_number_of_records.png)

### Final row count verification

```sql
SELECT 'orders' AS table_name, COUNT(*) AS row_count
FROM staging.orders

UNION ALL

SELECT 'order_items', COUNT(*)
FROM staging.order_items

UNION ALL

SELECT 'products', COUNT(*)
FROM staging.products

UNION ALL

SELECT 'v_product_status_track', COUNT(*)
FROM serving.v_product_status_track;
```

![final_row_count_verification](screenshots/final_row_count_verification.png)

## Package the project

```bash
cd ..
zip -r airflow_csv_to_postgresql_Murad_Farajov.zip airflow_csv_to_postgresql \
  -x "airflow_csv_to_postgresql/.venv/*"

```

![create_zip](screenshots/create_zip.png)
