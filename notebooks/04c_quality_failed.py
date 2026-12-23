# Databricks notebook source
# MAGIC %md
# MAGIC # Step 4c: Quality failed task
# MAGIC The job only runs this when the check does not pass. It fails on purpose so that the run turns red and any failure notification is sent.

# COMMAND ----------

raise Exception("Too many orders were dropped. Look at the expectations on silver_orders.")
