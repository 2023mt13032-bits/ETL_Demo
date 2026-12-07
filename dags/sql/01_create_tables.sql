-- =====================================================================
-- STEP 1: Create all tables (only if they don't exist yet)
-- "IF NOT EXISTS" makes this step IDEMPOTENT: run it 100 times, same result.
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS staging;   -- landing area: raw copies of the source files
CREATE SCHEMA IF NOT EXISTS dw;        -- the data warehouse: clean star schema


-- ---------- STAGING AREA (everything is TEXT: we copy exactly what the file says) ----------
CREATE TABLE IF NOT EXISTS staging.customers_raw (customer_id TEXT, customer_name TEXT, city TEXT);
CREATE TABLE IF NOT EXISTS staging.products_raw  (product_id TEXT, product_name TEXT, category TEXT, list_price TEXT);
CREATE TABLE IF NOT EXISTS staging.stores_raw    (store_id TEXT, store_name TEXT, city TEXT);

CREATE TABLE IF NOT EXISTS staging.orders_raw (
    order_id TEXT, order_date TEXT, customer_id TEXT, product_id TEXT,
    store_id TEXT, quantity TEXT, unit_price TEXT
);

-- Cleaned orders for ONE day, with proper data types
CREATE TABLE IF NOT EXISTS staging.orders_clean (
    order_id    INT,
    order_date  DATE,
    customer_id TEXT,
    product_id  TEXT,
    store_id    TEXT,
    quantity    INT,
    unit_price  NUMERIC(10,2),
    amount      NUMERIC(12,2)
);


-- ---------- DATA WAREHOUSE: STAR SCHEMA ----------
-- Dimension tables = the "who / what / where / when" (descriptions)
CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_id   TEXT PRIMARY KEY,
    customer_name TEXT,
    city          TEXT
);

CREATE TABLE IF NOT EXISTS dw.dim_product (
    product_id   TEXT PRIMARY KEY,
    product_name TEXT,
    category     TEXT,
    list_price   NUMERIC(10,2)
);

CREATE TABLE IF NOT EXISTS dw.dim_store (
    store_id   TEXT PRIMARY KEY,
    store_name TEXT,
    city       TEXT
);

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key   DATE PRIMARY KEY,
    day        INT,
    month      INT,
    month_name TEXT,
    year       INT,
    day_name   TEXT,
    is_weekend BOOLEAN
);

-- Fact table = the events and the numbers (one row per order), in the middle of the star
CREATE TABLE IF NOT EXISTS dw.fact_sales (
    order_id    INT PRIMARY KEY,
    date_key    DATE REFERENCES dw.dim_date (date_key),
    customer_id TEXT REFERENCES dw.dim_customer (customer_id),
    product_id  TEXT REFERENCES dw.dim_product (product_id),
    store_id    TEXT REFERENCES dw.dim_store (store_id),
    quantity    INT,            -- measure
    unit_price  NUMERIC(10,2),  -- measure
    amount      NUMERIC(12,2),  -- measure
    loaded_at   TIMESTAMPTZ DEFAULT now()
);
