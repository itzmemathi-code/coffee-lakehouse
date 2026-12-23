# Databricks notebook source
# MAGIC %md
# MAGIC # Step 4a: Quality check task
# MAGIC Used by the job. It passes its result to the next task as a **task value**, much like a Step Functions state passing output to a Choice state.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "coffee_dev")
dbutils.widgets.text("max_dropped_percent", "10")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
limit = float(dbutils.widgets.get("max_dropped_percent"))

# COMMAND ----------

arrived = spark.sql(f"SELECT count(DISTINCT order_id) AS n FROM {catalog}.{schema}.bronze_orders").first()["n"]
kept = spark.table(f"{catalog}.{schema}.silver_orders").count()
dropped_percent = 100 * (arrived - kept) / arrived if arrived else 100.0
passed = dropped_percent <= limit

print(f"{arrived} orders arrived, {kept} kept, {dropped_percent:.1f}% dropped, limit {limit}%")
dbutils.jobs.taskValues.set(key="passed", value=str(passed).lower())
