"""Small deterministic mock of an external payment provider."""
import os
from datetime import date, timedelta
from flask import Flask, jsonify, request

app = Flask(__name__)

PAYMENTS = [
    {"payment_id": "P001", "order_id": "O001", "amount": 50000, "status": "SUCCESS"},
    {"payment_id": "P002", "order_id": "O002", "amount": 40000, "status": "SUCCESS"},
    {"payment_id": "P003", "order_id": "O003", "amount": 15000, "status": "FAILED"},
]


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/payments")
def get_payments():
    report_date = request.args.get("date")
    if not report_date:
        return jsonify({"error": "date parameter is required (YYYY-MM-DD)"}), 400
    try:
        date.fromisoformat(report_date)
    except ValueError:
        return jsonify({"error": "date must use YYYY-MM-DD"}), 400
    # Matches the demo's seeded orders, which are dated yesterday in UTC.
    fixture_date = os.getenv("REPORT_DATE") or (date.today() - timedelta(days=1)).isoformat()
    payments = PAYMENTS if report_date == fixture_date else []
    return jsonify({"payments": payments, "report_date": report_date})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
