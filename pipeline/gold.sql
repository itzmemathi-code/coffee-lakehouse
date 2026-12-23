-- Step 3: gold layer. A pipeline can mix Python and SQL files.

CREATE OR REFRESH MATERIALIZED VIEW gold_daily_sales
COMMENT 'Orders and revenue for each city and day'
AS
SELECT
  city,
  to_date(order_ts) AS order_date,
  count(DISTINCT order_id) AS orders,
  round(sum(amount), 2) AS revenue
FROM silver_order_items
GROUP BY city, to_date(order_ts);

CREATE OR REFRESH MATERIALIZED VIEW gold_product_sales
COMMENT 'Units and revenue for each product'
AS
SELECT
  p.category,
  p.name,
  sum(i.qty) AS units,
  round(sum(i.amount), 2) AS revenue
FROM silver_order_items AS i
INNER JOIN silver_products AS p ON i.product_id = p.product_id
GROUP BY p.category, p.name;
