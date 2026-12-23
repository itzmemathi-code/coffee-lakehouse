# Databricks notebook source
# MAGIC %md
# MAGIC # Step 1: Batch and streaming ingestion (bronze)
# MAGIC **Concepts:** COPY INTO, Auto Loader, schema evolution, Delta history. This is the 21% exam section.
# MAGIC
# MAGIC **AWS comparison:** both tools do the job of Glue job bookmarks: they remember which files were already loaded. COPY INTO is a SQL command you rerun. Auto Loader is a stream that keeps its memory in a checkpoint, and copes better with very large numbers of files and changing schemas.
# MAGIC
# MAGIC Tables made by hand in these notebooks start with `nb_`, so they never clash with the pipeline in step 3.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "coffee_dev")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
landing = f"/Volumes/{catalog}/{schema}/landing"
checkpoint = f"/Volumes/{catalog}/{schema}/checkpoints/nb_bronze_orders"
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1a. Batch: COPY INTO

# COMMAND ----------

for name in ("products", "customers"):
    spark.sql(f"CREATE TABLE IF NOT EXISTS nb_{name}")
    result = spark.sql(f"""
        COPY INTO nb_{name}
        FROM '{landing}/{name}'
        FILEFORMAT = CSV
        FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true')
        COPY_OPTIONS ('mergeSchema' = 'true')
    """)
    result.show()

# COMMAND ----------

# MAGIC %md
# MAGIC **You should see** 8 products and 50 customers inserted. **Run the cell above again:** it inserts 0 rows, because COPY INTO skips files it has already loaded. That is what "idempotent" means in exam questions.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1b. Streaming: Auto Loader
# MAGIC `availableNow` means "process everything that is waiting, then stop". It is a stream that you run like a batch job, and it is the trigger to use on serverless compute.

# COMMAND ----------

from pyspark.sql import functions as F


def load_orders():
    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", checkpoint)
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaHints",
                "order_ts STRING, items ARRAY<STRUCT<product_id: INT, qty: INT, unit_price: DOUBLE>>")
        .load(f"{landing}/orders")
        .withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("ingested_at", F.current_timestamp())
    )
    query = (
        stream.writeStream
        .option("checkpointLocation", checkpoint)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable("nb_bronze_orders")
    )
    query.awaitTermination()


load_orders()
print(spark.table("nb_bronze_orders").count(), "rows in nb_bronze_orders")

# COMMAND ----------

# MAGIC %md
# MAGIC **You should see** 205 rows. Run the cell again and it is still 205.
# MAGIC
# MAGIC ## 1c. Your turn: watch the schema change
# MAGIC 1. Go back to `00_setup_and_data`, set `batch` to 2 and run it.
# MAGIC 2. Run the Auto Loader cell above. **It should fail** with `UnknownFieldException`, because the new `channel` field appeared. Auto Loader has saved the new schema before stopping.
# MAGIC 3. Run it once more. It succeeds, and you have 410 rows with a `channel` column that is null for batch 1.
# MAGIC
# MAGIC In production, a job retry does that second run for you.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1d. Delta history and time travel
# MAGIC Every write made a new table version. Version 0 is the empty table being created, so it has 0 rows. Try version 1.

# COMMAND ----------

spark.sql("DESCRIBE HISTORY nb_bronze_orders").select("version", "timestamp", "operation").show()
print("Rows at version 0:", spark.sql("SELECT * FROM nb_bronze_orders VERSION AS OF 0").count())

# COMMAND ----------

# MAGIC %md
# MAGIC **Exam check 1:** Thousands of JSON files arrive every hour in cloud storage and new fields appear now and then. Do you choose COPY INTO or Auto Loader, and why?
