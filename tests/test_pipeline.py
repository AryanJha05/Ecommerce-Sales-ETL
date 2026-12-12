import unittest
from decimal import Decimal

from scripts.pipeline import transform_records


class TransformTests(unittest.TestCase):
    def setUp(self):
        self.customers = [{"customer_id": "C101", "customer_name": "Aryan", "city": "Vadodara"}]
        self.orders = [{"order_id": "O001", "customer_id": "C101", "product": "Laptop", "unit_price": "50000", "quantity": 1}]
        self.payments = [{"order_id": "O001", "amount": "50000", "status": "SUCCESS"}]

    def test_successful_revenue(self):
        result = transform_records(self.customers, self.orders, self.payments)
        self.assertEqual(Decimal(result[0]["revenue"]), Decimal("50000"))

    def test_failed_payment_has_no_revenue(self):
        self.payments[0]["status"] = "FAILED"
        result = transform_records(self.customers, self.orders, self.payments)
        self.assertEqual(Decimal(result[0]["revenue"]), 0)

    def test_missing_customer_rejected(self):
        with self.assertRaisesRegex(ValueError, "Missing customer"):
            transform_records([], self.orders, self.payments)

    def test_missing_payment_rejected(self):
        with self.assertRaisesRegex(ValueError, "Missing payment"):
            transform_records(self.customers, self.orders, [])

    def test_duplicate_payment_rejected(self):
        with self.assertRaisesRegex(ValueError, "Multiple payments"):
            transform_records(self.customers, self.orders, self.payments * 2)

    def test_mismatched_success_amount_rejected(self):
        self.payments[0]["amount"] = "100"
        with self.assertRaisesRegex(ValueError, "mismatch"):
            transform_records(self.customers, self.orders, self.payments)


if __name__ == "__main__":
    unittest.main()
