# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Step 0: Setup and data
# MAGIC **Concept:** Unity Catalog's three levels, `catalog.schema.object`, and volumes.
# MAGIC
# MAGIC **AWS comparison:** a schema is like a Glue Data Catalog database. A volume is like an S3 prefix that is governed by the catalog instead of by bucket policies.
# MAGIC
# MAGIC This notebook plays the part of the coffee shop's till system. Each `batch` lands one week of order files. Run it now with `batch = 1`. Later steps ask you to come back and land batches 2, 3 and 4.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "coffee_dev")
dbutils.widgets.text("batch", "1")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
batch = int(dbutils.widgets.get("batch"))
landing = f"/Volumes/{catalog}/{schema}/landing"

# COMMAND ----------

# "workspace" is the usual catalog name in Free Edition. If this fails, open Catalog in the
# left sidebar, find the catalog you own, and put its name in the widget above.
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.landing")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.checkpoints")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reference data: products and customers (CSV)

# COMMAND ----------

import json
import os
import random
from datetime import datetime, timedelta

for folder in ("products", "customers", "orders"):
    os.makedirs(f"{landing}/{folder}", exist_ok=True)

PRODUCTS = [
    (1, "Espresso", "coffee", 2.5), (2, "Flat White", "coffee", 3.8),
    (3, "Filter Coffee", "coffee", 3.0), (4, "Green Tea", "tea", 2.8),
    (5, "Chai Latte", "tea", 4.0), (6, "Croissant", "food", 2.6),
    (7, "Banana Bread", "food", 3.4), (8, "Beans 250g", "retail", 9.5),
]
CITIES = ["London", "Paris", "Berlin"]

with open(f"{landing}/products/products.csv", "w") as f:
    f.write("product_id,name,category,list_price\n")
    f.writelines(f"{i},{n},{c},{p}\n" for i, n, c, p in PRODUCTS)

with open(f"{landing}/customers/customers.csv", "w") as f:
    f.write("customer_id,full_name,email,home_city\n")
    f.writelines(
        f"{i},Customer {i},customer{i}@example.com,{CITIES[i % 3]}\n" for i in range(1, 51)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## One week of orders (JSON), with deliberate mistakes
# MAGIC Every batch has 200 real orders plus:
# MAGIC - 5 orders sent twice (duplicates)
# MAGIC - 4 orders with no customer
# MAGIC - 3 order lines with a quantity of 0
# MAGIC
# MAGIC From batch 2, the till system also starts sending a new field called `channel`. Real sources change like this without telling you.

# COMMAND ----------

rng = random.Random(batch)  # the same batch number always gives the same data
week_start = datetime(2026, 12, 1) + timedelta(days=7 * (batch - 1))

orders = []
for n in range(200):
    items = []
    for product_id, _, _, price in rng.sample(PRODUCTS, rng.randint(1, 3)):
        items.append({"product_id": product_id, "qty": rng.randint(1, 3), "unit_price": price})
    order = {
        "order_id": batch * 1000 + n,
        "order_ts": (week_start + timedelta(minutes=rng.randint(0, 7 * 24 * 60 - 1))).strftime("%Y-%m-%d %H:%M:%S"),
        "city": rng.choice(CITIES),
        "customer_id": rng.randint(1, 50),
        "items": items,
    }
    if batch >= 2:
        order["channel"] = rng.choice(["app", "counter"])
    orders.append(order)

for order in orders[0:4]:
    order["customer_id"] = None
for order in orders[10:13]:
    order["items"][0]["qty"] = 0
orders += orders[20:25]

path = f"{landing}/orders/orders_batch_{batch:03d}.json"
if os.path.exists(path):
    print(f"{path} already exists, so nothing new was landed. Use the next batch number.")
else:
    with open(path, "w") as f:
        f.writelines(json.dumps(order) + "\n" for order in orders)
    print(f"Landed {len(orders)} rows in {path}")

# COMMAND ----------

# MAGIC %md
# MAGIC **You should see** 205 rows landed. Open Catalog in the sidebar and find the `landing` volume and its three folders.
# MAGIC
# MAGIC **Exam check 0:** You need to store raw PDF files so that Unity Catalog controls who reads them. Do you use a managed table, a volume, or DBFS? (Answers are in `ANSWERS.md`.)
