# Databricks notebook source
# MAGIC %md
# MAGIC # Step 2: Silver and gold by hand
# MAGIC **Concepts:** medallion architecture, deduplication, exploding arrays, joins, aggregation. This is the 22% exam section.
# MAGIC
# MAGIC This is the PySpark you already know from Glue. You do it by hand once, so that you can see in step 3 what a declarative pipeline takes off you.
# MAGIC
# MAGIC | Layer | What it holds |
# MAGIC |---|---|
# MAGIC | Bronze | Raw data exactly as it arrived |
# MAGIC | Silver | Clean, typed, deduplicated |
# MAGIC | Gold | Answers for the business |

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "coffee_dev")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------

from pyspark.sql import functions as F

bronze = spark.table("nb_bronze_orders")

silver_orders = (
    bronze
    .withColumn("order_ts", F.to_timestamp("order_ts"))
    .filter("customer_id IS NOT NULL")
    .dropDuplicates(["order_id"])
)
silver_orders.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("nb_silver_orders")

silver_items = (
    spark.table("nb_silver_orders")
    .select("order_id", "order_ts", "city", "customer_id", F.explode("items").alias("item"))
    .select("order_id", "order_ts", "city", "customer_id", "item.*")
    .filter("qty > 0")
    .withColumn("amount", F.round(F.col("qty") * F.col("unit_price"), 2))
)
silver_items.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("nb_silver_order_items")

print("bronze orders:", bronze.count())
print("silver orders:", spark.table("nb_silver_orders").count())

# COMMAND ----------

# MAGIC %md
# MAGIC **You should see** 196 silver orders for each batch loaded: 205 rows, minus 5 duplicates, minus 4 with no customer. With batches 1 and 2 that is 410 bronze and 392 silver.

# COMMAND ----------

gold = (
    spark.table("nb_silver_order_items")
    .join(F.broadcast(spark.table("nb_products")), "product_id")
    .groupBy("category")
    .agg(
        F.round(F.sum("amount"), 2).alias("revenue"),
        F.approx_count_distinct("customer_id").alias("approx_customers"),
    )
    .orderBy(F.desc("revenue"))
)
gold.show()

# COMMAND ----------

# MAGIC %md
# MAGIC There are only 50 customers, so an `approx_customers` value above 50 is not a bug. The function trades a small error for speed on large tables, and the exam asks when that trade is worth it.

# COMMAND ----------

# MAGIC %md
# MAGIC **Your turn:** write `nb_gold_daily_sales`, with one row per city and day, the number of distinct orders, and the revenue. Then compare it with `pipeline/gold.sql`.

# COMMAND ----------

# Your code here

# COMMAND ----------

# MAGIC %md
# MAGIC **Exam check 2:** What is the difference between `UNION` in SQL and `union()` in PySpark when both inputs contain the same row?
