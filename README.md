# Coffee lakehouse

A small Databricks project that takes coffee shop orders from raw JSON files to daily sales tables. It runs on Databricks Free Edition and covers the main topics of the Databricks Certified Data Engineer Associate exam.

```
order files (JSON)  ->  bronze_orders  ->  silver_orders  ->  silver_order_items  ->  gold_daily_sales
product file (CSV)  ->  silver_products  ---------------------------------------->  gold_product_sales
```

## Steps

Do them in order. Each notebook explains the idea, says what you should see, gives you something to try and ends with an exam-style question. The answers are in `ANSWERS.md`.

| Step | File | What you learn | Exam section | When |
|---|---|---|---|---|
| 0 | `notebooks/00_setup_and_data` | Catalog, schema, volume, serverless compute | Platform, 6% | Dec 22 |
| 1 | `notebooks/01_ingest` | Batch and streaming, COPY INTO, Auto Loader, schema changes | Ingestion, 21% | Dec 22-23 |
| 2 | `notebooks/02_transform` | Bronze, silver, gold, dedupe, joins | Transformation, 22% | Dec 24 |
| 3 | `pipeline/` | Declarative pipeline, streaming tables, materialized views, expectations | Transformation, 22% | Dec 26 |
| 4 | `resources/job.yml`, `notebooks/04*` | Job tasks, dependencies, condition, loop, retries, triggers | Jobs, 16% | Dec 27 |
| 5 | `notebooks/05_governance` | GRANT, row filters, column masks, lineage | Governance, 15% | Dec 29-30 |
| 6 | `notebooks/06_optimize` | Liquid Clustering, joins, query profile | Troubleshooting, 10% | Jan 2 |
| 7 | `databricks.yml` | Git folders, bundles, dev and prod | CI/CD, 10% | Jan 3 |

## Getting started (steps 0 to 2)

1. Sign up for or log in to [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition).
2. If this project is on GitHub: in Workspace, choose **Create > Git folder** and paste the repository URL.
   If it is not on GitHub yet: in Workspace, choose **Import** and add the files `00`, `01` and `02` from `notebooks/`. That is enough for steps 0 to 2.
3. Open `00_setup_and_data`, connect to **Serverless** and run it with `batch` set to 1.

## Step 3: the declarative pipeline

This step needs the project in a Git folder.

1. Read `pipeline/bronze_silver.py` and `pipeline/gold.sql` next to your notebook from step 2. Look for what is missing: no checkpoints, no write commands, no run order.
2. Open `databricks.yml`, click the deployments icon, choose **dev** and click **Deploy**. Step 7 explains this file.
3. Run `coffee_pipeline` from the **Bundle resources** pane and watch the graph fill in.
4. Click `silver_orders` and find its expectation results.
5. Land batch 3 with notebook 00 and run the pipeline again. The streaming tables read only the new file.

You should see these row counts:

| Batches landed | bronze_orders | silver_orders | silver_order_items | gold_daily_sales |
|---|---|---|---|---|
| 1 and 2 | 410 | 392 | 756 | 42 |
| 1 to 3 | 615 | 588 | 1,142 | 63 |
| 1 to 4 | 820 | 784 | 1,554 | 84 |

**Your turn:** change `expect_or_drop` on `silver_orders` to `expect_or_fail`, deploy, then run the pipeline with **full refresh**. Read the error, then change it back and run a full refresh again.

**Exam check 3:** When do you choose a streaming table, and when a materialized view?

## Step 4: the job

```
refresh_pipeline -> check_quality -> quality_passed? -- true  --> city_reports (one run per city)
                                                     -- false --> quality_failed
```

Compared with Step Functions: the condition task is a Choice state, the for each task is a Map state, and task values are the state's output.

1. Run `coffee_job` from the **Bundle resources** pane and open the run to see the graph.
2. **Break it on purpose.** Use **Run now with different settings** and set the parameter `max_dropped_percent` to `1`. About 2% of orders are dropped, so the run takes the other branch and fails.
3. **Try the trigger.** Open the job's file arrival trigger, use **Test connection**, and unpause it. Land batch 4 and wait for the job to start by itself. If the test says this volume is not supported, use a schedule instead. Pause it again afterwards so that it does not use up your daily quota.

**Exam check 4:** The last task of a five-task job failed because of a typo, and you have fixed it. How do you finish the run without repeating the first four tasks?

## Step 7: CI/CD

1. Read `databricks.yml`. The two targets share the same code and differ only in `schema`.
2. In the Git folder, make a branch, change one thing (for example the `sensible_price` limit), commit, push, and open a pull request on GitHub.
3. Run notebook 00 with `schema` = `coffee_prod`, then deploy the **prod** target and run its pipeline. The prod trigger is not paused, so pause it when you finish.
4. Learn the same steps as CLI commands, because the exam asks for them:

```
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run coffee_job -t dev
databricks bundle destroy -t dev
```

**Exam check 7:** The same bundle must write to a different catalog in production. What do you change?

## What Free Edition can't show you

| Exam topic | Why | What to do |
|---|---|---|
| Choosing between all-purpose, job and serverless compute | [Serverless only](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) | Learn the differences from the docs |
| Spark UI: skew, shuffle, spill | [No Spark UI on serverless](https://docs.databricks.com/aws/en/compute/serverless/limitations) | Use what you know from Glue |
| External tables | Custom storage locations are not supported | Learn managed or external from the docs |
| Lakeflow Connect for databases (CDC) | Those connectors are not supported | Know when to choose it |
| Always-on streaming in a notebook | Serverless needs `availableNow` | Know the other triggers by name |

Free Edition also runs only one pipeline of each type at a time and shuts compute down if you pass the usage quota. Your data is kept.
