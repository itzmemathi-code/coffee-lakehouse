-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Step 5: Governance with Unity Catalog
-- MAGIC **Concepts:** GRANT and REVOKE, row filters, column masks, lineage. This is the 15% exam section.
-- MAGIC
-- MAGIC **AWS comparison:** this is the work of Lake Formation, done in SQL.
-- MAGIC
-- MAGIC If your catalog is not called `workspace`, change the next cell.

-- COMMAND ----------

USE CATALOG workspace;

-- COMMAND ----------

USE SCHEMA coffee_dev;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5a. Privileges
-- MAGIC To read a table, someone needs all three: `USE CATALOG`, `USE SCHEMA` and `SELECT`. Questions about "permission denied" often turn on a missing `USE`.

-- COMMAND ----------

GRANT USE SCHEMA ON SCHEMA coffee_dev TO `account users`;

-- COMMAND ----------

GRANT SELECT ON TABLE nb_products TO `account users`;

-- COMMAND ----------

SHOW GRANTS ON TABLE nb_products;

-- COMMAND ----------

REVOKE SELECT ON TABLE nb_products FROM `account users`;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5b. Column mask
-- MAGIC You are not in a group called `coffee_managers`, so you should see masked emails, even though you own the table.

-- COMMAND ----------

CREATE OR REPLACE FUNCTION mask_email(email STRING) RETURNS STRING
RETURN CASE WHEN is_account_group_member('coffee_managers') THEN email
            ELSE concat('***@', split_part(email, '@', 2)) END;

-- COMMAND ----------

ALTER TABLE nb_customers ALTER COLUMN email SET MASK mask_email;

-- COMMAND ----------

SELECT * FROM nb_customers LIMIT 5;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5c. Row filter
-- MAGIC People outside `coffee_managers` only see London customers.

-- COMMAND ----------

CREATE OR REPLACE FUNCTION london_only(city STRING) RETURNS BOOLEAN
RETURN is_account_group_member('coffee_managers') OR city = 'London';

-- COMMAND ----------

ALTER TABLE nb_customers SET ROW FILTER london_only ON (home_city);

-- COMMAND ----------

SELECT home_city, count(*) AS customers FROM nb_customers GROUP BY home_city;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **You should see** one row: London, 16. Now remove both rules. Always remove the rule from the table before you drop its function, or the table can no longer be read.

-- COMMAND ----------

ALTER TABLE nb_customers DROP ROW FILTER;

-- COMMAND ----------

ALTER TABLE nb_customers ALTER COLUMN email DROP MASK;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5d. Lineage
-- MAGIC In Catalog, open `gold_daily_sales`, choose the Lineage tab and follow it back to `bronze_orders`. You did not write any code for that.
-- MAGIC
-- MAGIC ## 5e. Read, not run
-- MAGIC - **ABAC policies** apply one mask or filter to every table with a matching tag, instead of one table at a time:
-- MAGIC   `CREATE POLICY hide_email ON SCHEMA coffee_dev COLUMN MASK mask_email TO `account users` FOR TABLES MATCH COLUMNS has_tag_value('pii', 'email') AS e ON COLUMN e;`
-- MAGIC   It needs a governed tag, created in Catalog under Govern. Try it if your workspace lets you create one.
-- MAGIC - **DENY** is in the exam guide, but the Databricks SQL reference says it only works on the old `hive_metastore`, not on Unity Catalog tables. In Unity Catalog, access that was never granted is already refused.
-- MAGIC - **External tables** keep their files in your own cloud storage. Dropping one leaves the files; dropping a managed table removes them. Free Edition does not support your own storage locations, so learn this one from the docs.
-- MAGIC
-- MAGIC **Exam check 5:** A colleague has `SELECT` on `coffee_dev.nb_products` but gets a permission error. What are the first two privileges to check?
