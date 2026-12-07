-- Open psql with:   docker compose exec postgres psql -U de -d shopdb
-- Then copy-paste any query below.


-- ===== 1. Look at the STAGING area (raw, messy, all text) =====
SELECT * FROM staging.customers_raw;     -- notice ' mumbai ', 'Bangalore' vs 'Bengaluru', 'pune'
SELECT * FROM staging.orders_raw;        -- the last day's raw file, exactly as it arrived


-- ===== 2. Look at the WAREHOUSE (clean) =====
SELECT * FROM dw.dim_customer;           -- cities are cleaned
SELECT * FROM dw.fact_sales ORDER BY order_id;


-- ===== 3. STAR SCHEMA in action: fact table joined to its dimensions =====

-- Revenue by city of the store, per day
SELECT d.date_key, d.day_name, s.city, SUM(f.amount) AS revenue
FROM dw.fact_sales f
JOIN dw.dim_date  d ON f.date_key = d.date_key
JOIN dw.dim_store s ON f.store_id = s.store_id
GROUP BY d.date_key, d.day_name, s.city
ORDER BY d.date_key, s.city;

-- Best-selling product categories
SELECT p.category, SUM(f.quantity) AS units, SUM(f.amount) AS revenue
FROM dw.fact_sales f
JOIN dw.dim_product p ON f.product_id = p.product_id
GROUP BY p.category
ORDER BY revenue DESC;

-- Top customers
SELECT c.customer_name, c.city, COUNT(*) AS orders, SUM(f.amount) AS spent
FROM dw.fact_sales f
JOIN dw.dim_customer c ON f.customer_id = c.customer_id
GROUP BY c.customer_name, c.city
ORDER BY spent DESC;


-- ===== 4. IDEMPOTENCY check: run before and after re-running a day =====
SELECT date_key, COUNT(*) AS orders, SUM(amount) AS revenue
FROM dw.fact_sales
GROUP BY date_key
ORDER BY date_key;
-- Expected every time:  2026-12-01 | 5 | 3669.00
--                       2026-12-02 | 5 | 3760.00
--                       2026-12-03 | 5 | 5418.00


-- ===== 5. The NON-idempotent table: grows every time you trigger the naive DAG =====
SELECT COUNT(*) AS rows, SUM(quantity::INT * unit_price::NUMERIC) AS revenue
FROM public.naive_sales;

SELECT order_id, COUNT(*) AS copies
FROM public.naive_sales
GROUP BY order_id
ORDER BY order_id;


-- ===== 6. Start over from scratch (wipes the warehouse) =====
-- DROP SCHEMA dw CASCADE; DROP SCHEMA staging CASCADE; DROP TABLE IF EXISTS public.naive_sales;
