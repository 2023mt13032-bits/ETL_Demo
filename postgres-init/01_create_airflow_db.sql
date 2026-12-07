-- Runs once, the first time the Postgres container starts.
-- "shopdb" (our warehouse) is created automatically from POSTGRES_DB.
-- Airflow needs its own separate database for its bookkeeping:
CREATE DATABASE airflow;
