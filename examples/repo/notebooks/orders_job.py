# Databricks notebook source
from pyspark.sql import functions as F

orders = spark.table("main.sales.orders")
result = (
    orders.filter(F.col("status") == "OPEN")
    .select("order_id", "amount")
    .withColumn("amount", F.col("amount") * 1.1)
)
result.write.mode("append").saveAsTable("main.sales.orders")

spark.sql("""
  SELECT customer_id, SUM(amount) AS total
  FROM main.sales.orders
  WHERE status = 'OPEN'
  GROUP BY customer_id
""")
