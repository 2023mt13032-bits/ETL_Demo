-- =====================================================================
-- STEP 7: LOAD today's orders into the fact table
--
-- THE IDEMPOTENCY TRICK: "delete this day, then insert this day"
--   1st run for 2026-12-01: deletes 0 rows, inserts 5 rows  -> 5 rows
--   2nd run for 2026-12-01: deletes 5 rows, inserts 5 rows  -> still 5 rows
-- Both statements are in ONE transaction: either both happen, or neither.
--
-- {{ ds }} is filled in by Airflow with the batch date, e.g. '2026-12-01'
-- =====================================================================

BEGIN;

DELETE FROM dw.fact_sales
WHERE date_key = '{{ ds }}';

INSERT INTO dw.fact_sales
    (order_id, date_key, customer_id, product_id, store_id, quantity, unit_price, amount)
SELECT
    order_id, order_date, customer_id, product_id, store_id, quantity, unit_price, amount
FROM staging.orders_clean;

COMMIT;
