CREATE TABLE IF NOT EXISTS main.sales.orders (
  order_id BIGINT,
  customer_id BIGINT,
  amount DECIMAL(10,2),
  status STRING,
  order_date DATE
)
USING DELTA
PARTITIONED BY (order_date);
