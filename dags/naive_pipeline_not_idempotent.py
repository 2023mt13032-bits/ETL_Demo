"""
naive_pipeline_NOT_idempotent
=============================
A BAD example, on purpose.

It simply APPENDS the 1 December orders file to a table every time it runs.
Trigger it 3 times and you have 3 copies of every order: revenue looks 3x bigger.

Compare with shop_sales_pipeline, which deletes the day before inserting it.
"""

from datetime import datetime

from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


@dag(
    dag_id="naive_pipeline_NOT_idempotent",
    start_date=datetime(2026, 12, 1),
    schedule=None,          # only runs when you press the "Trigger" button
    catchup=False,
    tags=["demo", "bad-example"],
)
def naive_pipeline():

    @task
    def append_orders():
        hook = PostgresHook(postgres_conn_id="shopdb")
        with hook.get_conn() as conn, conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS public.naive_sales (
                    order_id TEXT, order_date TEXT, customer_id TEXT, product_id TEXT,
                    store_id TEXT, quantity TEXT, unit_price TEXT
                )
            """)
            # No TRUNCATE, no DELETE: just keep adding rows. This is the mistake.
            with open("/opt/airflow/data/orders/orders_2026-12-01.csv") as f:
                cur.copy_expert("COPY public.naive_sales FROM STDIN WITH CSV HEADER", f)

            cur.execute("""
                SELECT COUNT(*), SUM(TRIM(quantity)::INT * TRIM(unit_price)::NUMERIC)
                FROM public.naive_sales
            """)
            rows, revenue = cur.fetchone()
            print(f"naive_sales now has {rows} rows and revenue of Rs {revenue}")

    append_orders()


naive_pipeline()
