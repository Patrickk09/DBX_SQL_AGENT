WITH orders AS (
  SELECT * FROM main.staging.orders_stage
)
SELECT * FROM orders;
