# Data Engineering Demo: Postgres + Airflow

A tiny shop sells rice, oil and bedsheets in three stores. Every day its billing system drops one CSV file of orders. We build a **daily batch pipeline** that cleans those files and loads them into a **star-schema data warehouse**. **Airflow** runs the steps in order, and a **data quality check** stops bad data before it reaches the warehouse. Every step is **idempotent**, so a re-run never creates duplicates.

Everything runs inside GitHub Codespaces. Nothing needs to be installed on a laptop.

---

## Where each concept lives

| Concept | Where to point in the demo |
|---|---|
| **Data pipeline** | The whole `shop_sales_pipeline` DAG: source files → staging → warehouse |
| **Batch processing** | `schedule="@daily"` plus one file per day in `data/orders/`. Each run handles one day's batch |
| **ETL** | Task names: `extract_*` (copy the CSV in), `transform_orders` (clean it), `load_*` (write it to the warehouse) |
| **Data warehouse** | Postgres schema `dw`. The `staging` schema is the landing area |
| **Star schema** | `fact_sales` in the middle, with `dim_customer`, `dim_product`, `dim_store` and `dim_date` around it |
| **Orchestrator (Airflow)** | The Airflow UI: task order, schedule, catch-up, retries, logs, red and green boxes |
| **Data quality check** | The `quality_check` task: completeness, uniqueness, validity, consistency and timeliness |
| **Idempotency** | `TRUNCATE` before staging loads, `ON CONFLICT` upserts for dimensions, and **delete-then-insert** for the fact table. The bad example is the `naive_pipeline_NOT_idempotent` DAG |

```
 data/orders/orders_2026-12-01.csv ──┐
 data/customers.csv, products.csv,  ─┤  EXTRACT        TRANSFORM          CHECK            LOAD
 stores.csv                          └──► staging.* ──► orders_clean ──► quality_check ──► dw.fact_sales
                                                                                           dw.dim_*
```

---

## Files

```
.devcontainer/devcontainer.json    Codespaces setup (starts everything automatically)
docker-compose.yml                 Two containers: postgres + airflow
dags/shop_sales_pipeline.py        THE pipeline (read this one with the class)
dags/naive_pipeline_not_idempotent.py   A bad example, on purpose
dags/sql/01_create_tables.sql      Staging tables + the star schema
dags/sql/02_load_dimensions.sql    Clean and upsert the dimension tables
dags/sql/03_transform_orders.sql   Clean one day's orders
dags/sql/04_load_fact_sales.sql    Delete-then-insert into the fact table
data/                              The "source system": CSV files
data/broken/                       A bad file, for the data quality demo
demo_queries/queries.sql           Queries to paste into psql during the demo
```

---

## Setup (do this before class)

1. Push this folder to a GitHub repository.
2. On the repo page click **Code → Codespaces → Create codespace on main**. It asks for a 4-core machine, because Airflow needs the memory.
3. Wait 2–3 minutes. The Codespace starts Postgres and Airflow by itself (`docker compose up -d`).
4. Open the **Ports** tab and click the globe icon next to port **8080**. That is the Airflow UI, with no login needed.
   If it's not ready yet, run `docker compose logs -f airflow` and wait for the line about the API server listening on port 8080.
5. Open a second terminal for SQL:
   ```bash
   docker compose exec postgres psql -U de -d shopdb
   ```

Do a full dry run once before class. To reset everything afterwards, run `docker compose down -v && docker compose up -d`.

---

## The demo script

### Act 1: The raw data (2 min)
Open `data/customers.csv` and `data/orders/orders_2026-12-01.csv` in the editor. Point out the mess:
- ` mumbai ` has stray spaces and a lowercase letter, and `Bangalore` and `Bengaluru` are the same city
- order `1004` appears twice, and order `1005` has no customer
- day 2 has lowercase ids (`c003`), and day 3 has a quantity of ` 3 ` with spaces

*"This is what real source data looks like. The pipeline's job is to turn it into something we can trust."*

### Act 2: Read the pipeline (5 min)
Open `dags/shop_sales_pipeline.py`. The docstring at the top shows the whole flow, and the `>>` chain at the bottom sets the order of the steps. In the Airflow UI, open `shop_sales_pipeline` → **Graph** to see the same seven boxes.

Point at `start_date`, `end_date`, `schedule="@daily"` and `catchup=True`: *"We have three days of files, so Airflow will run three batches, one per day."*

### Act 3: Run it, which shows orchestration and batch processing (5 min)
Click the **pause/unpause toggle** for `shop_sales_pipeline`. Airflow immediately creates **three runs** (1, 2 and 3 December) and runs them one after another. Watch the boxes go green.

Click a task → **Logs**. The `extract_orders` log shows `Copied 7 rows…`, and the `quality_check` log shows the `PASS` list.

### Act 4: The warehouse and the star schema (5 min)
In psql, paste from `demo_queries/queries.sql`:
- `staging.customers_raw` next to `dw.dim_customer`: the cities are cleaned
- `dw.fact_sales`: 15 orders, with the duplicates and the customer-less row gone
- the **"Revenue by city"** query: one fact table joined to two dimensions. *"That's why it's called a star."*

### Act 5: Idempotency (5 min) ⭐
1. Run the idempotency check query and note the result: `5 | 3669.00` for 1 December.
2. In Airflow, open the 1 December run and click **Clear** (or "Clear Run") so the whole day runs again. Wait for green.
3. Run the query again. **Same numbers.** Do it once more if they don't believe you.
4. Open `04_load_fact_sales.sql` and show the trick: `DELETE … WHERE date_key = '{{ ds }}'` and then `INSERT`, inside one transaction.

Now the bad example:
1. Trigger `naive_pipeline_NOT_idempotent` (▶ button) **three times**.
2. Open its log: `7 rows… 14 rows… 21 rows`, and revenue climbs from Rs 5108 to Rs 15324.
3. Run the `naive_sales` query in psql: every order appears three times.

*"Pipelines get re-run all the time: a task fails and retries, someone fixes a bug and re-runs last week. If re-running changes the answer, your sales dashboard is lying."*

### Act 6: Data quality stops bad data (5 min)
A bad file arrives for 2 December. It has a negative quantity and a product `P99` that doesn't exist:
```bash
cp data/broken/orders_2026-12-02.csv data/orders/orders_2026-12-02.csv
```
In Airflow, **Clear** the 2 December run. `quality_check` goes **red**, and `load_fact_sales` never runs. The log shows:
```
FAIL (1 bad)   Validity: quantity and price are above zero
FAIL (1 bad)   Consistency: every product exists in dim_product
```
In psql, the revenue query still shows the **old, good** numbers for 2 December. *"The bad data never reached the dashboard. A late report beats a wrong one."*

Then fix the source and recover:
```bash
git checkout data/orders/orders_2026-12-02.csv
```
Clear the 2 December run again. Everything goes green, and because the pipeline is idempotent, the re-run (or "backfill") is safe.

---

## Notes for the instructor

- **ETL or ELT?** We copy the raw file into a staging area and clean it with SQL inside Postgres. Strictly speaking that is closer to ELT, because the transform runs in the database. It's a good discussion point: the E, T and L steps are the same either way, and only where the T runs changes.
- **Full vs. incremental load:** customers, products and stores are tiny, so every run reloads them in full. Orders are loaded incrementally, one day per run.
- **Simplifications** made to keep the code readable: dimensions use the source ids as keys (real warehouses usually add surrogate keys); there is no slowly-changing-dimension history; the login screen is turned off (`SIMPLE_AUTH_MANAGER_ALL_ADMINS`). Never do that last one in production.
- Postgres login: user `de`, password `de`, database `shopdb`, port 5432.
