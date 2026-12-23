"""Step 3: the same bronze and silver layers as notebooks 01 and 02, written declaratively.

You declare what each table should contain. The pipeline works out the order, the
checkpoints, the retries and the schema changes. Run it as a pipeline, not as a notebook.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

landing = spark.conf.get("coffee.landing")


# Streaming table: each file is read once.
@dp.table(comment="Raw orders, exactly as they arrived")
def bronze_orders():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaHints",
                "order_ts STRING, items ARRAY<STRUCT<product_id: INT, qty: INT, unit_price: DOUBLE>>")
        .load(f"{landing}/orders")
        .withColumn("source_file", F.col("_metadata.file_path"))
    )


# Materialized view: the result is kept up to date from the whole source.
@dp.materialized_view(comment="Product list")
def silver_products():
    return (
        spark.read.option("header", "true")
        .schema("product_id INT, name STRING, category STRING, list_price DOUBLE")
        .csv(f"{landing}/products")
    )


# Expectations are data quality rules. This one drops bad rows and counts them.
@dp.table(comment="Clean orders, one row per order")
@dp.expect_or_drop("has_customer", "customer_id IS NOT NULL")
def silver_orders():
    return (
        spark.readStream.table("bronze_orders")
        .withColumn("order_ts", F.to_timestamp("order_ts"))
        # The watermark limits how long the stream remembers order IDs.
        .withWatermark("order_ts", "1 day")
        .dropDuplicatesWithinWatermark(["order_id"])
    )


# "expect" only warns: the row is kept and counted. "expect_or_fail" would stop the update.
@dp.table(comment="One row per product in an order")
@dp.expect_or_drop("positive_quantity", "qty > 0")
@dp.expect("sensible_price", "unit_price BETWEEN 0 AND 100")
def silver_order_items():
    return (
        spark.readStream.table("silver_orders")
        .select("order_id", "order_ts", "city", "customer_id", F.explode("items").alias("item"))
        .select("order_id", "order_ts", "city", "customer_id", "item.*")
        .withColumn("amount", F.round(F.col("qty") * F.col("unit_price"), 2))
    )
