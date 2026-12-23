# Exam check answers

**0.** A volume. Volumes hold files of any type under Unity Catalog permissions. Managed tables hold tabular data, and DBFS is the older approach that Unity Catalog replaces.

**1.** Auto Loader. It finds new files efficiently at large scale and handles new fields through schema evolution. COPY INTO suits smaller, occasional batch loads.

**2.** In SQL, `UNION` removes duplicate rows and `UNION ALL` keeps them. PySpark's `union()` keeps duplicates, so it behaves like `UNION ALL`.

**3.** Use a streaming table when the source only grows and each row should be processed once, such as ingestion. Use a materialized view when the result must stay correct as its inputs change, such as joins and aggregates in gold.

**4.** Use **Repair run**. It reruns only the failed tasks and the tasks that depend on them.

**5.** `USE CATALOG` on the catalog and `USE SCHEMA` on the schema. `SELECT` alone is not enough.

**6.** Data skew: one partition holds far more rows than the others. First check that adaptive query execution can split the skewed partition, or broadcast the smaller table so that no shuffle is needed. Adding more workers does not help, because one task runs on one core.

**7.** Override the catalog variable under the `prod` target in `databricks.yml`. The code and the resource files stay the same.

## Step 2, your turn

```python
daily = (
    spark.table("nb_silver_order_items")
    .groupBy("city", F.to_date("order_ts").alias("order_date"))
    .agg(
        F.countDistinct("order_id").alias("orders"),
        F.round(F.sum("amount"), 2).alias("revenue"),
    )
)
daily.write.mode("overwrite").saveAsTable("nb_gold_daily_sales")
```
