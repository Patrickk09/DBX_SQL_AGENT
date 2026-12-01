MERGE INTO main.sales.orders AS t
USING main.staging.orders_stage AS s
ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET
  t.amount = s.amount,
  t.status = s.status
WHEN NOT MATCHED THEN INSERT (order_id, customer_id, amount, status, order_date)
VALUES (s.order_id, s.customer_id, s.amount, s.status, s.order_date);

INSERT INTO main.sales.orders
SELECT * FROM main.staging.orders_stage;
