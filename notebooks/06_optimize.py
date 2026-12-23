# Databricks notebook source
# MAGIC %md
# MAGIC # Step 6: Troubleshooting and optimization
# MAGIC **Concepts:** Liquid Clustering, join strategies, reading a query profile. This is a 10% exam section.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "coffee_dev")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6a. Liquid Clustering
# MAGIC It replaces Hive-style partitions and `ZORDER`. You can change the clustering columns later without rewriting the table by hand, which you cannot do with S3 partitions in Glue.

# COMMAND ----------

spark.sql("ALTER TABLE nb_silver_order_items CLUSTER BY (city, order_ts)")
spark.sql("OPTIMIZE nb_silver_order_items")
spark.sql("DESCRIBE DETAIL nb_silver_order_items").select("numFiles", "clusteringColumns").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC This table is tiny, so it will not get faster. The point is the syntax and knowing when to use it.
# MAGIC
# MAGIC ## 6b. Two ways to join
# MAGIC Look for `BroadcastHashJoin` in one plan and `SortMergeJoin` or `ShuffledHashJoin` in the other. Only the second kind shuffles the big table. On Databricks the names may start with `Photon`.

# COMMAND ----------

items = spark.table("nb_silver_order_items")
products = spark.table("nb_products")

items.join(products.hint("broadcast"), "product_id").explain()
items.join(products.hint("merge"), "product_id").explain()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6c. Query profile
# MAGIC Run the next cell, then open its query profile from the cell output. Find the operator that took the longest and the number of rows read.
# MAGIC
# MAGIC **What you can't practise here:** the exam asks about skew, shuffle and spill in the **Spark UI**, and serverless compute has no Spark UI. You probably know it from Glue. The same signs apply: one task much slower than the rest means skew, and "spill (disk)" above zero means a task ran out of memory.

# COMMAND ----------

items.join(products, "product_id").groupBy("category").sum("amount").show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Exam check 6:** In a stage of 200 tasks, 199 finish in 5 seconds and one takes 10 minutes. What is the problem, and what would you try first?
