-- =====================================================================
-- STEP 5: TRANSFORM today's raw orders into clean, typed rows
--
-- Fixes we apply:
--   * remove spaces           ' 3 '  -> 3
--   * fix capitals in ids     'c003' -> 'C003'
--   * convert text to types   '650'  -> 650.00 (number), '2026-12-01' -> DATE
--   * remove duplicate orders (same order_id twice in the file)
--   * drop rows with no customer (we can't sell to nobody)
--   * calculate a new column: amount = quantity * unit_price
--
-- TRUNCATE first, so re-running this step starts from empty  ->  IDEMPOTENT.
-- =====================================================================

TRUNCATE staging.orders_clean;

INSERT INTO staging.orders_clean
    (order_id, order_date, customer_id, product_id, store_id, quantity, unit_price, amount)
SELECT DISTINCT ON (order_id)                -- keep only ONE row per order_id
    order_id, order_date, customer_id, product_id, store_id,
    quantity, unit_price,
    quantity * unit_price AS amount
FROM (
    SELECT
        TRIM(order_id)::INT                   AS order_id,
        TRIM(order_date)::DATE                AS order_date,
        NULLIF(UPPER(TRIM(customer_id)), '')  AS customer_id,
        UPPER(TRIM(product_id))               AS product_id,
        UPPER(TRIM(store_id))                 AS store_id,
        TRIM(quantity)::INT                   AS quantity,
        TRIM(unit_price)::NUMERIC(10,2)       AS unit_price
    FROM staging.orders_raw
) AS typed
WHERE customer_id IS NOT NULL
ORDER BY order_id;
