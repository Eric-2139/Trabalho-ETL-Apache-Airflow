from datetime import datetime

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

DW_CONN_ID = "postgres_dw"

DW_DDL_SQL = """
CREATE SCHEMA IF NOT EXISTS dw;

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key        INTEGER PRIMARY KEY,
    full_date       DATE NOT NULL,
    year            INTEGER NOT NULL,
    quarter         INTEGER NOT NULL,
    month           INTEGER NOT NULL,
    day             INTEGER NOT NULL,
    day_name        VARCHAR(20),
    is_weekend      BOOLEAN
);

CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_key        SERIAL PRIMARY KEY,
    source_customer_id  INTEGER NOT NULL,
    full_name           VARCHAR(200),
    first_name          VARCHAR(100),
    last_name           VARCHAR(100),
    email_address       VARCHAR(200),
    phone_number        VARCHAR(50),
    city                VARCHAR(100),
    state_province      VARCHAR(100),
    country_region      VARCHAR(100)
);

CREATE TABLE IF NOT EXISTS dw.dim_product (
    product_key             SERIAL PRIMARY KEY,
    source_product_id       INTEGER NOT NULL,
    product_name            VARCHAR(200),
    product_number          VARCHAR(50),
    color                   VARCHAR(50),
    size                    VARCHAR(50),
    product_subcategory     VARCHAR(100),
    product_category        VARCHAR(100)
);

CREATE TABLE IF NOT EXISTS dw.dim_territory (
    territory_key       SERIAL PRIMARY KEY,
    source_territory_id INTEGER NOT NULL,
    territory_name      VARCHAR(100),
    country_region      VARCHAR(100),
    group_name          VARCHAR(100)
);

CREATE TABLE IF NOT EXISTS dw.fact_sales (
    sales_key           SERIAL PRIMARY KEY,
    order_number        VARCHAR(50),
    order_line_number   INTEGER,
    date_key            INTEGER REFERENCES dw.dim_date(date_key),
    customer_key        INTEGER REFERENCES dw.dim_customer(customer_key),
    product_key         INTEGER REFERENCES dw.dim_product(product_key),
    territory_key       INTEGER REFERENCES dw.dim_territory(territory_key),
    order_quantity      INTEGER,
    unit_price          NUMERIC(18,4),
    discount_amount     NUMERIC(18,4),
    extended_amount     NUMERIC(18,4),
    cost_amount         NUMERIC(18,4),
    profit_amount       NUMERIC(18,4)
);
"""

with DAG(
    dag_id="etl_dw_create_structure",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["adventureworks", "dw", "ddl"],
) as dag:

    create_dw_structure = SQLExecuteQueryOperator(
        task_id="create_dw_structure",
        conn_id=DW_CONN_ID,
        sql=DW_DDL_SQL,
    )
