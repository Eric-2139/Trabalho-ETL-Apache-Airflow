from datetime import datetime

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

DW_CONN_ID = "postgres_dw"

with DAG(
    dag_id="etl_dw_load_adventureworks",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["adventureworks", "dw", "transform"],
) as dag:

    # 1) Carregar dim_date a partir do calendário de staging
    load_dim_date = SQLExecuteQueryOperator(
        task_id="load_dim_date",
        conn_id=DW_CONN_ID,
        sql="""
            INSERT INTO dw.dim_date (
                date_key,
                full_date,
                year,
                quarter,
                month,
                day,
                day_name,
                is_weekend
            )
            SELECT
                CAST(TO_CHAR(date::date, 'YYYYMMDD') AS INTEGER) AS date_key,
                date::date                                   AS full_date,
                EXTRACT(YEAR    FROM date::date)::INT        AS year,
                EXTRACT(QUARTER FROM date::date)::INT        AS quarter,
                EXTRACT(MONTH   FROM date::date)::INT        AS month,
                EXTRACT(DAY     FROM date::date)::INT        AS day,
                TO_CHAR(date::date, 'Day')                   AS day_name,
                CASE WHEN EXTRACT(ISODOW FROM date::date) IN (6,7)
                     THEN TRUE ELSE FALSE END                AS is_weekend
            FROM stg.stg_calendar
            ON CONFLICT (date_key) DO NOTHING;
        """,
    )

    # 2) Carregar dim_customer
    load_dim_customer = SQLExecuteQueryOperator(
        task_id="load_dim_customer",
        conn_id=DW_CONN_ID,
        sql="""
            INSERT INTO dw.dim_customer (
                source_customer_id,
                full_name,
                first_name,
                last_name,
                email_address,
                city,
                state_province,
                country_region
            )
            SELECT
                customerkey                      AS source_customer_id,
                CONCAT(firstname, ' ', lastname) AS full_name,
                firstname,
                lastname,
                emailaddress,
                NULL::text                       AS city,
                NULL::text                       AS state_province,
                NULL::text                       AS country_region
            FROM stg.stg_customers;
        """,
    )

    # 3) Carregar dim_product (produto + categoria/subcategoria)
    load_dim_product = SQLExecuteQueryOperator(
        task_id="load_dim_product",
        conn_id=DW_CONN_ID,
        sql="""
            INSERT INTO dw.dim_product (
                source_product_id,
                product_name,
                product_number,
                color,
                size,
                product_subcategory,
                product_category
            )
            SELECT
                p.productkey              AS source_product_id,
                p.productname             AS product_name,
                p.productsku              AS product_number,
                p.productcolor            AS color,
                p.productsize             AS size,
                sc.subcategoryname        AS product_subcategory,
                c.categoryname            AS product_category
            FROM stg.stg_products p
            LEFT JOIN stg.stg_product_subcategories sc
                ON p.productsubcategorykey = sc.productsubcategorykey
            LEFT JOIN stg.stg_product_categories c
                ON sc.productcategorykey = c.productcategorykey;
        """,
    )

    # 4) Carregar dim_territory
    load_dim_territory = SQLExecuteQueryOperator(
        task_id="load_dim_territory",
        conn_id=DW_CONN_ID,
        sql="""
            INSERT INTO dw.dim_territory (
                source_territory_id,
                territory_name,
                country_region,
                group_name
            )
            SELECT
                salesterritorykey        AS source_territory_id,
                region                   AS territory_name,
                country                  AS country_region,
                continent                AS group_name
            FROM stg.stg_territories;
        """,
    )

    # 5) Carregar fact_sales (2015 + 2016)
    load_fact_sales = SQLExecuteQueryOperator(
        task_id="load_fact_sales",
        conn_id=DW_CONN_ID,
        sql="""
            INSERT INTO dw.fact_sales (
                order_number,
                order_line_number,
                date_key,
                customer_key,
                product_key,
                territory_key,
                order_quantity,
                unit_price,
                discount_amount,
                extended_amount,
                cost_amount,
                profit_amount
            )
            SELECT
                s.ordernumber                                  AS order_number,
                s.orderlineitem::INT                           AS order_line_number,
                CAST(TO_CHAR(s.orderdate::date, 'YYYYMMDD') AS INT) AS date_key,
                dc.customer_key,
                dp.product_key,
                dt.territory_key,
                s.orderquantity::INT                           AS order_quantity,
                NULL::NUMERIC(18,4)                            AS unit_price,
                NULL::NUMERIC(18,4)                            AS discount_amount,
                NULL::NUMERIC(18,4)                            AS extended_amount,
                NULL::NUMERIC(18,4)                            AS cost_amount,
                NULL::NUMERIC(18,4)                            AS profit_amount
            FROM (
                SELECT * FROM stg.stg_sales_2015
                UNION ALL
                SELECT * FROM stg.stg_sales_2016
            ) s
            LEFT JOIN dw.dim_customer  dc
                ON dc.source_customer_id = s.customerkey
            LEFT JOIN dw.dim_product   dp
                ON dp.source_product_id = s.productkey
            LEFT JOIN dw.dim_territory dt
                ON dt.source_territory_id = s.territorykey;
        """,
    )


    # Dependências: primeiro dimensões, depois fato
    load_dim_date >> [load_dim_customer, load_dim_product, load_dim_territory] >> load_fact_sales
