"""Extract, validate, transform, and load daily e-commerce sales.

Each task uses a separate DB connection; files under DATA_DIR are task handoffs.
This design is for a single-machine teaching deployment (one active DAG run).
"""
import csv
import json
import logging
import os
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path

import psycopg2
import psycopg2.extras
import requests

LOG = logging.getLogger(__name__)
DATA_DIR = Path(os.getenv("DATA_DIR", "/opt/airflow/data"))
REPORT_DIR = Path(os.getenv("REPORT_DIR", "/opt/airflow/reports"))


def _db(database):
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "postgres"),
        port=int(os.getenv("DB_PORT", "5432")),
        dbname=database,
        user=os.getenv("POSTGRES_USER", "ecommerce"),
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10,
    )


def _work_dir(report_date):
    date.fromisoformat(report_date)  # Validate before using user-supplied path.
    path = DATA_DIR / report_date
    path.mkdir(parents=True, exist_ok=True)
    return path


def _write_json(path, rows):
    path.write_text(json.dumps(rows, default=str, indent=2), encoding="utf-8")


def _read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def _extract_table(database, query, output, report_date, args=()):
    with _db(database) as connection:
        with connection.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
            cursor.execute(query, args)
            rows = [dict(row) for row in cursor.fetchall()]
    _write_json(_work_dir(report_date) / output, rows)
    LOG.info("Extracted %s rows from %s", len(rows), database)


def extract_customers(report_date):
    _extract_table("customers_db", "SELECT customer_id, customer_name, city FROM customers", "customers.json", report_date)


def extract_orders(report_date):
    _extract_table(
        "orders_db",
        "SELECT order_id, customer_id, product, unit_price, quantity, order_date FROM orders WHERE order_date = %s",
        "orders.json",
        report_date,
        (report_date,),
    )


def extract_payments(report_date):
    url = os.getenv("PAYMENT_API_URL", "http://payment-api:5000/payments")
    response = requests.get(url, params={"date": report_date}, timeout=15)
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, dict) or not isinstance(payload.get("payments"), list):
        raise ValueError("Payment API response must contain a payments list")
    api_date = payload.get("report_date")
    if api_date and api_date != report_date:
        raise ValueError(f"Payment API date {api_date} differs from report date {report_date}")
    _write_json(_work_dir(report_date) / "payments.json", payload["payments"])


def _money(value):
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError(f"Invalid amount {value!r}") from None
    if not amount.is_finite() or amount < 0 or amount.as_tuple().exponent < -2:
        raise ValueError(f"Invalid monetary amount {value!r}")
    return amount


def transform_records(customers, orders, payments):
    """Pure transformation with strict integrity checks; useful for unit tests."""
    by_customer = {}
    for customer in customers:
        key = customer["customer_id"]
        if key in by_customer:
            raise ValueError(f"Duplicate customer ID {key}")
        by_customer[key] = customer

    by_payment = {}
    for payment in payments:
        key = payment["order_id"]
        if key in by_payment:
            raise ValueError(f"Multiple payments for order {key}")
        if payment["status"] not in ("SUCCESS", "FAILED", "PENDING"):
            raise ValueError(f"Unsupported payment status for {key}")
        by_payment[key] = payment

    records = []
    seen_orders = set()
    for order in orders:
        oid = order["order_id"]
        if oid in seen_orders:
            raise ValueError(f"Duplicate order {oid}")
        seen_orders.add(oid)
        if order["customer_id"] not in by_customer:
            raise ValueError(f"Missing customer for order {oid}")
        if oid not in by_payment:
            raise ValueError(f"Missing payment for order {oid}")
        customer = by_customer[order["customer_id"]]
        payment = by_payment[oid]
        price = _money(order["unit_price"])
        quantity = int(order["quantity"])
        if quantity <= 0 or str(quantity) != str(order["quantity"]):
            raise ValueError(f"Invalid quantity for {oid}")
        order_value = price * quantity
        paid = _money(payment["amount"])
        success = payment["status"] == "SUCCESS"
        if success and paid != order_value:
            raise ValueError(f"Successful payment mismatch for {oid}")
        records.append({
            "order_id": oid,
            "customer_id": order["customer_id"],
            "customer_name": customer["customer_name"],
            "city": customer["city"],
            "product": order["product"],
            "quantity": quantity,
            "order_value": str(order_value),
            "paid_amount": str(paid),
            "payment_status": payment["status"],
            "revenue": str(paid if success else Decimal("0")),
        })
    return records


def transform(report_date):
    folder = _work_dir(report_date)
    records = transform_records(
        _read_json(folder / "customers.json"),
        _read_json(folder / "orders.json"),
        _read_json(folder / "payments.json"),
    )
    _write_json(folder / "sales.json", records)
    return len(records)


def load_warehouse(report_date):
    records = _read_json(_work_dir(report_date) / "sales.json")
    columns = (
        "report_date", "order_id", "customer_id", "customer_name", "city",
        "product", "quantity", "order_value", "paid_amount", "payment_status", "revenue",
    )
    with _db("warehouse_db") as connection:
        with connection.cursor() as cursor:
            # Delete then insert in one transaction: handles corrected source data
            # and ensures a rerun cannot duplicate rows.
            cursor.execute("DELETE FROM daily_sales WHERE report_date = %s", (report_date,))
            if records:
                rows = [tuple([report_date] + [record[col] for col in columns[1:]]) for record in records]
                psycopg2.extras.execute_values(
                    cursor,
                    f"INSERT INTO daily_sales ({', '.join(columns)}) VALUES %s",
                    rows,
                )
    LOG.info("Loaded %s sales rows for %s", len(records), report_date)


def generate_report(report_date):
    with _db("warehouse_db") as connection:
        with connection.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
            cursor.execute(
                "SELECT order_id, customer_name, city, product, quantity, order_value, "
                "payment_status, revenue FROM daily_sales WHERE report_date = %s ORDER BY order_id",
                (report_date,),
            )
            rows = [dict(row) for row in cursor.fetchall()]

    total_orders = len(rows)
    paid_orders = sum(r["payment_status"] == "SUCCESS" for r in rows)
    summary = {
        "report_date": report_date,
        "total_orders": total_orders,
        "successful_payments": paid_orders,
        "failed_payments": sum(r["payment_status"] == "FAILED" for r in rows),
        "pending_payments": sum(r["payment_status"] == "PENDING" for r in rows),
        "successful_units_sold": sum(r["quantity"] for r in rows if r["payment_status"] == "SUCCESS"),
        "total_order_value": str(sum((r["order_value"] for r in rows), Decimal("0"))),
        "revenue": str(sum((r["revenue"] for r in rows), Decimal("0"))),
        "payment_success_rate_pct": round(100 * paid_orders / total_orders, 2) if total_orders else 0,
    }
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    with (REPORT_DIR / f"daily_sales_{report_date}.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(
            stream,
            fieldnames=["order_id", "customer_name", "city", "product", "quantity", "order_value", "payment_status", "revenue"],
        )
        writer.writeheader()
        writer.writerows(rows)
    _write_json(REPORT_DIR / f"daily_sales_{report_date}_summary.json", summary)
    LOG.info("Daily report: %s", summary)
    return summary
