from datetime import datetime

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

DW_CONN_ID = "postgres_dw"

with DAG(
    dag_id="debug_stg_columns",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["debug", "staging"],
) as dag:

    show_customers_cols = SQLExecuteQueryOperator(
        task_id="show_customers_cols",
        conn_id=DW_CONN_ID,
        sql="""
            SELECT
                'stg_customers' AS table_name,
                column_name,
                data_type
            FROM information_schema.columns
            WHERE table_schema = 'stg' AND table_name = 'stg_customers'
            ORDER BY ordinal_position;
        """,
    )

    show_products_cols = SQLExecuteQueryOperator(
        task_id="show_products_cols",
        conn_id=DW_CONN_ID,
        sql="""
            SELECT
                'stg_products' AS table_name,
                column_name,
                data_type
            FROM information_schema.columns
            WHERE table_schema = 'stg' AND table_name = 'stg_products'
            ORDER BY ordinal_position;
        """,
    )

    show_subcats_cols = SQLExecuteQueryOperator(
        task_id="show_subcats_cols",
        conn_id=DW_CONN_ID,
        sql="""
            SELECT
                'stg_product_subcategories' AS table_name,
                column_name,
                data_type
            FROM information_schema.columns
            WHERE table_schema = 'stg' AND table_name = 'stg_product_subcategories'
            ORDER BY ordinal_position;
        """,
    )

    show_cats_cols = SQLExecuteQueryOperator(
        task_id="show_cats_cols",
        conn_id=DW_CONN_ID,
        sql="""
            SELECT
                'stg_product_categories' AS table_name,
                column_name,
                data_type
            FROM information_schema.columns
            WHERE table_schema = 'stg' AND table_name = 'stg_product_categories'
            ORDER BY ordinal_position;
        """,
    )

    show_territories_cols = SQLExecuteQueryOperator(
        task_id="show_territories_cols",
        conn_id=DW_CONN_ID,
        sql="""
            SELECT
                'stg_territories' AS table_name,
                column_name,
                data_type
            FROM information_schema.columns
            WHERE table_schema = 'stg' AND table_name = 'stg_territories'
            ORDER BY ordinal_position;
        """,
    )

    show_customers_cols >> show_products_cols >> show_subcats_cols >> show_cats_cols >> show_territories_cols
