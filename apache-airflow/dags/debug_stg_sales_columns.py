from datetime import datetime

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

DW_CONN_ID = "postgres_dw"

with DAG(
    dag_id="debug_stg_sales_columns",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["debug", "staging"],
) as dag:

    show_sales_2015_cols = SQLExecuteQueryOperator(
        task_id="show_sales_2015_cols",
        conn_id=DW_CONN_ID,
        sql="""
            SELECT
                'stg_sales_2015' AS table_name,
                column_name,
                data_type
            FROM information_schema.columns
            WHERE table_schema = 'stg' AND table_name = 'stg_sales_2015'
            ORDER BY ordinal_position;
        """,
    )

    show_sales_2016_cols = SQLExecuteQueryOperator(
        task_id="show_sales_2016_cols",
        conn_id=DW_CONN_ID,
        sql="""
            SELECT
                'stg_sales_2016' AS table_name,
                column_name,
                data_type
            FROM information_schema.columns
            WHERE table_schema = 'stg' AND table_name = 'stg_sales_2016'
            ORDER BY ordinal_position;
        """,
    )

    show_sales_2015_cols >> show_sales_2016_cols
