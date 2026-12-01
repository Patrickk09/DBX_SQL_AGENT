-- Daily orders report used by the finance dashboard.
SELECT
  o.order_id,
  o.customer_id,
  o.amount,
  o.order_date
FROM main.sales.orders AS o
WHERE o.order_date >= current_date() - INTERVAL 30 DAYS;

SELECT * FROM main.sales.orders LIMIT 10;
