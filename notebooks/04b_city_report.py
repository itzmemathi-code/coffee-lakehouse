# Databricks notebook source
# MAGIC %md
# MAGIC # Step 4b: City report task
# MAGIC The job runs this once for each city, using a **for each** task (the Map state of Step Functions).

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "coffee_dev")
dbutils.widgets.text("city", "London")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
city = dbutils.widgets.get("city")

# COMMAND ----------

spark.sql(
    f"SELECT * FROM {catalog}.{schema}.gold_daily_sales WHERE city = :city ORDER BY order_date",
    args={"city": city},
).show()
