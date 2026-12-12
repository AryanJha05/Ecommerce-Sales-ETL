-- The entrypoint executes this file once when the Postgres volume is first created.
\connect customers_db
CREATE TABLE customers (
    customer_id TEXT PRIMARY KEY,
    customer_name TEXT NOT NULL,
    city TEXT NOT NULL
);
INSERT INTO customers VALUES
('C101', 'Aryan', 'Vadodara'),
('C102', 'Rahul', 'Mumbai'),
('C103', 'Priya', 'Delhi');

\connect orders_db
CREATE TABLE orders (
    order_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL,
    product TEXT NOT NULL,
    unit_price NUMERIC(12,2) NOT NULL CHECK (unit_price >= 0),
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    order_date DATE NOT NULL
);
-- Seed the previous UTC calendar day to match the most recent daily interval.
INSERT INTO orders VALUES
('O001', 'C101', 'Laptop', 50000, 1, CURRENT_DATE - 1),
('O002', 'C102', 'Mobile', 20000, 2, CURRENT_DATE - 1),
('O003', 'C103', 'Tablet', 15000, 1, CURRENT_DATE - 1);

\connect warehouse_db
CREATE TABLE daily_sales (
    report_date DATE NOT NULL,
    order_id TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    customer_name TEXT NOT NULL,
    city TEXT NOT NULL,
    product TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    order_value NUMERIC(12,2) NOT NULL,
    paid_amount NUMERIC(12,2) NOT NULL,
    payment_status TEXT NOT NULL,
    revenue NUMERIC(12,2) NOT NULL,
    PRIMARY KEY (report_date, order_id)
);
