"""Airflow 3 DAG: customer DB + order DB + payment REST API -> daily report."""
from datetime import datetime, timedelta

from airflow.sdk import DAG, get_current_context
from airflow.providers.standard.operators.python import PythonOperator

from scripts.pipeline import (
    extract_customers, extract_orders, extract_payments,
    transform, load_warehouse, generate_report,
)


def for_run(func):
    def run():
        context = get_current_context()
        requested = (context["dag_run"].conf or {}).get("report_date")
        interval = context.get("data_interval_start")
        # Scheduled runs process the previous complete interval; for manual runs,
        # report_date can be explicitly supplied in the trigger configuration.
        report_date = requested or (
            interval.date().isoformat()
            if interval is not None
            else (datetime.utcnow().date() - timedelta(days=1)).isoformat()
        )
        return func(report_date)
    return run


with DAG(
    dag_id="ecommerce_daily_sales",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["ecommerce", "etl", "sales"],
) as dag:
    customers = PythonOperator(task_id="extract_customers", python_callable=for_run(extract_customers))
    orders = PythonOperator(task_id="extract_orders", python_callable=for_run(extract_orders))
    payments = PythonOperator(task_id="extract_payments", python_callable=for_run(extract_payments))
    clean_merge = PythonOperator(task_id="validate_transform", python_callable=for_run(transform))
    warehouse = PythonOperator(task_id="load_warehouse", python_callable=for_run(load_warehouse))
    report = PythonOperator(task_id="generate_report", python_callable=for_run(generate_report))

    [customers, orders, payments] >> clean_merge >> warehouse >> report
