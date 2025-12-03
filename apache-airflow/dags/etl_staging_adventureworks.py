from datetime import datetime

import pandas as pd
from sqlalchemy import create_engine

from airflow import DAG
from airflow.decorators import task
from airflow.hooks.base import BaseHook

DW_CONN_ID = "postgres_dw"
STG_SCHEMA = "stg"

CSV_FILES = {
    "stg_sales_2015": "/opt/airflow/data/AdventureWorks_Sales_2015.csv",
    "stg_sales_2016": "/opt/airflow/data/AdventureWorks_Sales_2016.csv",
    "stg_customers": "/opt/airflow/data/AdventureWorks_Customers.csv",
    "stg_products": "/opt/airflow/data/AdventureWorks_Products.csv",
    "stg_product_categories": "/opt/airflow/data/AdventureWorks_Product_Categories.csv",
    "stg_product_subcategories": "/opt/airflow/data/AdventureWorks_Product_Subcategories.csv",
    "stg_territories": "/opt/airflow/data/AdventureWorks_Territories.csv",
    "stg_calendar": "/opt/airflow/data/AdventureWorks_Calendar.csv",
    "stg_returns": "/opt/airflow/data/AdventureWorks_Returns.csv",
}


def get_sqlalchemy_engine(conn_id: str):
    conn = BaseHook.get_connection(conn_id)
    user = conn.login
    password = conn.password
    host = conn.host
    port = conn.port or 5432
    database = conn.schema
    uri = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{database}"
    return create_engine(uri)


with DAG(
    dag_id="etl_staging_adventureworks",
    start_date=datetime(2025, 1, 1),
    schedule=None,  
    catchup=False,
    tags=["adventureworks", "staging"],
) as dag:

    @task
    def ensure_stg_schema():
        engine = get_sqlalchemy_engine(DW_CONN_ID)
        with engine.connect() as conn:
            conn.execute(f'CREATE SCHEMA IF NOT EXISTS {STG_SCHEMA};')

    @task
    def load_csv_to_staging(table_name: str, csv_path: str):
        # Lê o CSV com encoding mais permissivo
        df = pd.read_csv(csv_path, encoding="latin1")

        # Se ainda der problema, você pode usar:
        # df = pd.read_csv(csv_path, encoding="latin1", on_bad_lines="skip")

        df.columns = [c.lower().strip().replace(" ", "_") for c in df.columns]

        engine = get_sqlalchemy_engine(DW_CONN_ID)

        df.to_sql(
            table_name,
            engine,
            schema=STG_SCHEMA,
            if_exists="replace",
            index=False,
        )

    # Garante que o schema exista antes
    ensure_schema = ensure_stg_schema()

    # Cria uma task por arquivo de forma dinâmica
    load_tasks = []
    for table, path in CSV_FILES.items():
        t = load_csv_to_staging.override(task_id=f"load_{table}")(
            table_name=table,
            csv_path=path,
        )
        load_tasks.append(t)

    # Dependência: primeiro cria o schema, depois carrega tudo
    ensure_schema >> load_tasks
