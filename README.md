# Automated E-Commerce Sales Reporting Pipeline

## Problem Statement

An e-commerce company wants to generate daily sales reports automatically.

Its data comes from three sources:

- Customer Database
- Order Database
- Payment API

As a Data Engineer, how would you automate this entire process?

## Objective

To design and develop an automated data pipeline that extracts data from multiple sources, processes and integrates the collected data, and generates daily sales reports automatically.

## Solution

An Apache Airflow DAG fetches **customers** from PostgreSQL `customers_db`, **orders** from PostgreSQL `orders_db`, and **payments** from a mock Flask REST API. The three extract tasks run in parallel, followed by integrity validation, joining by `customer_id` and `order_id`, an idempotent warehouse load, and daily CSV + JSON reports.

```text
Customer DB ---\
Order DB -------+--> Validate + join --> PostgreSQL warehouse --> CSV + JSON
Payment API ---/
```

### Tech stack

Python, Apache Airflow 3, PostgreSQL, Flask, Requests, Docker Compose. No separate frontend is required: Airflow provides its own workflow monitoring UI. This is a **local educational demo**, not a production deployment.

## Quick start (Ubuntu with Docker + Compose)

1. Clone the repository and prepare your environment:

   ```bash
   git clone https://github.com/AryanJha05/Ecommerce-Sales-ETL.git
   cd Ecommerce-Sales-ETL
   cp .env.example .env
   echo "AIRFLOW_UID=$(id -u)" >> .env
   ```

2. **Change** `POSTGRES_PASSWORD` in `.env` to a strong local password.
3. Build and run (host PostgreSQL port is not published, so existing database containers are not affected):

   ```bash
   docker compose up --build -d
   docker compose ps
   ```

4. Open **http://localhost:8082** (or `AIRFLOW_PORT`). Airflow standalone login credentials are shown in `docker compose logs airflow`.
5. Find `ecommerce_daily_sales`, unpause it and **Trigger DAG**. The seeded orders and mock payment records correspond to the **previous UTC calendar day**, so a manual run for yesterday should match the three example orders. For an exact date, use Airflow's trigger configuration:

   ```json
   {"report_date": "YYYY-MM-DD"}
   ```

   Replace `YYYY-MM-DD` with the date when your PostgreSQL demo database was **first initialized**, minus one day. The seed SQL runs only on first initialization of the persistent volume.

6. Open generated `reports/daily_sales_YYYY-MM-DD.csv` and `reports/daily_sales_YYYY-MM-DD_summary.json`.

Intermediate extraction files are stored in ignored `data/YYYY-MM-DD/`. If you have permission errors writing local data/reports, verify `AIRFLOW_UID=$(id -u)` is appended to `.env`, and that those local directories are writable.

To inspect logs use `docker compose logs -f airflow`. To stop only this stack use `docker compose down` **without `-v`**, which preserves its PostgreSQL and Airflow volumes.

## Sample report (three orders on the seeded date)

| Metric | Result |
| --- | ---: |
| Total orders | 3 |
| Total order value | ₹105,000 |
| Successful payments | 2 |
| Failed payments | 1 |
| Successful units sold | 3 |
| Realized revenue | ₹90,000 |
| Payment success rate | 66.67% |

Revenue counts **successful payment amounts only**. Failed/pending payments do not contribute to revenue.

## Tests

```bash
python -m pip install requests psycopg2-binary
python -m unittest discover -s tests -v
```

Tests cover successful/failed payments, missing records, duplicate payment records and incorrect payment amounts. GitHub Actions also checks Python syntax and the Compose configuration. These unit tests do not substitute for a running Docker integration test.

## Constraints and future improvements

- The sample Flask payment API is not a live gateway. It serves seeded payments only for its configured fixture day, typically yesterday in UTC.
- The example assumes at most one payment result per order. A real system must support partial payments, refunds, pagination, credentials, reconciliation, audit logging and alerts.
- The warehouse loader replaces a report date's rows in one database transaction so retriggering a day does not create duplicates.
- This deployment is for a single local machine; Airflow standalone and sample passwords are unsuitable for production.
- Initialization SQL runs only when the PostgreSQL volume is created. Subsequent changes require migrations or a new local test volume.

## Project Status

🚧 Educational reference implementation. Run the Docker stack and verify the full DAG locally before using it for real data.
