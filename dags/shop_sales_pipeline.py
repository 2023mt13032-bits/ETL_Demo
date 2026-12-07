"""
shop_sales_pipeline
===================
A daily BATCH pipeline for a small shop, orchestrated by Airflow.

Every day the shop's billing system drops one file:  data/orders/orders_YYYY-MM-DD.csv
This pipeline picks up that day's file and moves it into a star-schema data warehouse.

    create_tables
        -> extract_master_data   (E)  copy customers/products/stores CSVs into staging
        -> load_dimensions       (T+L) clean them and upsert into dim_* tables
        -> extract_orders        (E)  copy TODAY's orders CSV into staging
        -> transform_orders      (T)  clean, de-duplicate, add types
        -> quality_check              stop here if the data looks wrong
        -> load_fact_sales       (L)  delete-then-insert today's rows into fact_sales
"""

from datetime import datetime

from airflow.sdk import dag, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

DATA_DIR = "/opt/airflow/data"
CONN_ID = "shopdb"  # defined in docker-compose.yml as AIRFLOW_CONN_SHOPDB


def copy_csv_into_table(csv_path, table):
    """Empty the staging table, then bulk-copy the CSV file into it.
    Emptying first means a re-run never doubles the rows (idempotent)."""
    hook = PostgresHook(postgres_conn_id=CONN_ID)
    with hook.get_conn() as conn, conn.cursor() as cur:
        cur.execute(f"TRUNCATE {table}")
        with open(csv_path) as f:
            cur.copy_expert(f"COPY {table} FROM STDIN WITH CSV HEADER", f)
        cur.execute(f"SELECT COUNT(*) FROM {table}")
        print(f"Copied {cur.fetchone()[0]} rows from {csv_path} into {table}")


@dag(
    dag_id="shop_sales_pipeline",
    start_date=datetime(2026, 12, 1),
    end_date=datetime(2026, 12, 3),   # we only have 3 days of sample files
    schedule="@daily",                # one batch per day
    catchup=True,                     # run every missed day since start_date
    max_active_runs=1,                # process the days one at a time, in order
    template_searchpath="/opt/airflow/dags/sql",
    tags=["demo"],
)
def shop_sales_pipeline():

    create_tables = SQLExecuteQueryOperator(
        task_id="create_tables",
        conn_id=CONN_ID,
        sql="01_create_tables.sql",
    )

    @task
    def extract_master_data():
        copy_csv_into_table(f"{DATA_DIR}/customers.csv", "staging.customers_raw")
        copy_csv_into_table(f"{DATA_DIR}/products.csv", "staging.products_raw")
        copy_csv_into_table(f"{DATA_DIR}/stores.csv", "staging.stores_raw")

    load_dimensions = SQLExecuteQueryOperator(
        task_id="load_dimensions",
        conn_id=CONN_ID,
        sql="02_load_dimensions.sql",
    )

    @task
    def extract_orders(ds=None):
        # ds = the batch date Airflow is running for, e.g. "2026-12-01"
        copy_csv_into_table(f"{DATA_DIR}/orders/orders_{ds}.csv", "staging.orders_raw")

    transform_orders = SQLExecuteQueryOperator(
        task_id="transform_orders",
        conn_id=CONN_ID,
        sql="03_transform_orders.sql",
    )

    @task
    def quality_check(ds=None):
        # Each query counts the BAD rows. 0 bad rows = check passes.
        checks = [
            ("Completeness: the batch is not empty",
             "SELECT CASE WHEN COUNT(*) = 0 THEN 1 ELSE 0 END FROM staging.orders_clean"),

            ("Completeness: no missing ids",
             """SELECT COUNT(*) FROM staging.orders_clean
                WHERE order_id IS NULL OR customer_id IS NULL
                   OR product_id IS NULL OR store_id IS NULL"""),

            ("Uniqueness: no order_id appears twice",
             "SELECT COUNT(*) - COUNT(DISTINCT order_id) FROM staging.orders_clean"),

            ("Validity: quantity and price are above zero",
             "SELECT COUNT(*) FROM staging.orders_clean WHERE quantity <= 0 OR unit_price <= 0"),

            ("Consistency: every product exists in dim_product",
             """SELECT COUNT(*) FROM staging.orders_clean o
                LEFT JOIN dw.dim_product p ON o.product_id = p.product_id
                WHERE p.product_id IS NULL"""),

            ("Consistency: every customer exists in dim_customer",
             """SELECT COUNT(*) FROM staging.orders_clean o
                LEFT JOIN dw.dim_customer c ON o.customer_id = c.customer_id
                WHERE c.customer_id IS NULL"""),

            ("Consistency: every store exists in dim_store",
             """SELECT COUNT(*) FROM staging.orders_clean o
                LEFT JOIN dw.dim_store s ON o.store_id = s.store_id
                WHERE s.store_id IS NULL"""),

            ("Timeliness: every order belongs to this batch date",
             f"SELECT COUNT(*) FROM staging.orders_clean WHERE order_date <> '{ds}'"),
        ]

        hook = PostgresHook(postgres_conn_id=CONN_ID)
        failed = []
        for name, sql in checks:
            bad_rows = hook.get_first(sql)[0]
            status = "PASS" if bad_rows == 0 else f"FAIL ({bad_rows} bad)"
            print(f"{status:<14} {name}")
            if bad_rows != 0:
                failed.append(name)

        if failed:
            # Raising an error makes the task RED and stops the pipeline:
            # the bad data never reaches the warehouse.
            raise ValueError(f"Data quality failed for {ds}: {failed}")
        print("All data quality checks passed.")

    load_fact_sales = SQLExecuteQueryOperator(
        task_id="load_fact_sales",
        conn_id=CONN_ID,
        sql="04_load_fact_sales.sql",
    )

    # The order of the steps. Airflow runs them left to right.
    (
        create_tables
        >> extract_master_data()
        >> load_dimensions
        >> extract_orders()
        >> transform_orders
        >> quality_check()
        >> load_fact_sales
    )


shop_sales_pipeline()
