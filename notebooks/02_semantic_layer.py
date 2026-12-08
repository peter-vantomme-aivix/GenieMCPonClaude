# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Semantic layer: `order_facts` view + `sales_metrics` metric view
# MAGIC
# MAGIC * `order_facts`: one row per **order item**. It flattens orders, customers, sellers, products, the category translation, shipments and reviews.
# MAGIC   Reviews are pre-aggregated per order, because Olist has duplicate reviews that would otherwise inflate rows.
# MAGIC * `sales_metrics`: a Unity Catalog **metric view** that defines revenue, orders, late delivery rate and review score once.
# MAGIC   Genie (and any BI tool) then answers "revenue" the same way every time.
# MAGIC
# MAGIC **Revenue = SUM(item price)**, excluding freight and orders with status `canceled` or `unavailable`.

# COMMAND ----------

def _param(name, default):
    try:
        dbutils.widgets.text(name, default)
        return dbutils.widgets.get(name)
    except NameError:  # running outside Databricks
        return default

CATALOG, DEMO = _param("catalog", "main"), "olist_demo"
S = f"{CATALOG}.{DEMO}"

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {S}.order_facts
COMMENT 'One row per order item with order, customer, seller, product, carrier and review attributes. Use this for sales, delivery and review analysis. Revenue = SUM(price) for non-canceled orders. Count orders with COUNT(DISTINCT order_id).'
AS
WITH review_per_order AS (
  SELECT order_id,
         AVG(review_score)                       AS review_score,
         MAX(review_comment_message IS NOT NULL) AS has_review_comment
  FROM {S}.order_reviews
  GROUP BY order_id
)
SELECT
  i.order_id,
  i.order_item_id,
  i.order_item_id = 1                                   AS is_first_item,
  o.order_status,
  o.order_purchase_timestamp                            AS purchase_ts,
  DATE(o.order_purchase_timestamp)                      AS purchase_date,
  o.order_delivered_customer_date                       AS delivered_ts,
  DATE(o.order_estimated_delivery_date)                 AS promised_date,
  CASE WHEN o.order_delivered_customer_date IS NULL THEN NULL
       ELSE DATE(o.order_delivered_customer_date) > DATE(o.order_estimated_delivery_date) END AS is_late,
  DATEDIFF(o.order_delivered_customer_date, o.order_purchase_timestamp) AS delivery_days,
  c.customer_unique_id,
  c.customer_state,
  c.customer_city,
  c.customer_zip_code_prefix,
  i.seller_id,
  s.seller_state,
  s.seller_city,
  i.product_id,
  COALESCE(t.product_category_name_english, p.product_category_name, 'unknown') AS category,
  i.price,
  i.freight_value,
  sh.carrier,
  sh.sla_breached,
  r.review_score,
  r.has_review_comment
FROM {S}.order_items i
JOIN {S}.orders o           ON o.order_id = i.order_id
JOIN {S}.customers c        ON c.customer_id = o.customer_id
LEFT JOIN {S}.sellers s     ON s.seller_id = i.seller_id
LEFT JOIN {S}.products p    ON p.product_id = i.product_id
LEFT JOIN {S}.product_category_name_translation t ON t.product_category_name = p.product_category_name
LEFT JOIN {S}.shipments sh  ON sh.order_id = i.order_id
LEFT JOIN review_per_order r ON r.order_id = i.order_id
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Metric view
# MAGIC Needs a recent runtime or serverless SQL warehouse with metric views (YAML `version` may be `0.1` or `1.1` depending on your release; check the docs if this errors).
# MAGIC Query it with `MEASURE()`:
# MAGIC ```sql
# MAGIC SELECT customer_state, MEASURE(revenue), MEASURE(late_delivery_rate)
# MAGIC FROM main.olist_demo.sales_metrics GROUP BY ALL ORDER BY 2 DESC;
# MAGIC ```

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {S}.sales_metrics
WITH METRICS
LANGUAGE YAML
COMMENT 'Governed business metrics for Olist. Revenue = item price excl. freight, excl. canceled/unavailable orders.'
AS $$
version: 0.1
source: {S}.order_facts
filter: order_status NOT IN ('canceled', 'unavailable')
dimensions:
  - name: purchase_date
    expr: purchase_date
  - name: purchase_week
    expr: DATE_TRUNC('WEEK', purchase_ts)
  - name: purchase_month
    expr: DATE_TRUNC('MONTH', purchase_ts)
  - name: purchase_quarter
    expr: DATE_TRUNC('QUARTER', purchase_ts)
  - name: customer_state
    expr: customer_state
  - name: seller_id
    expr: seller_id
  - name: seller_state
    expr: seller_state
  - name: category
    expr: category
  - name: carrier
    expr: carrier
measures:
  - name: revenue
    expr: SUM(price)
  - name: freight
    expr: SUM(freight_value)
  - name: orders
    expr: COUNT(DISTINCT order_id)
  - name: customers
    expr: COUNT(DISTINCT customer_unique_id)
  - name: avg_order_value
    expr: SUM(price) / COUNT(DISTINCT order_id)
  - name: late_delivery_rate
    expr: COUNT(DISTINCT CASE WHEN is_late THEN order_id END) / COUNT(DISTINCT CASE WHEN is_late IS NOT NULL THEN order_id END)
  - name: avg_review_score
    expr: AVG(CASE WHEN is_first_item THEN review_score END)
$$
""")

# COMMAND ----------

# MAGIC %md ## Check: three ways to ask for revenue should give one number (use case #20 / demo 1)

# COMMAND ----------

display(spark.sql(f"""
SELECT 'metric view' AS method, MEASURE(revenue) AS revenue FROM {S}.sales_metrics
UNION ALL
SELECT 'order_facts', SUM(price) FROM {S}.order_facts WHERE order_status NOT IN ('canceled','unavailable')
UNION ALL
SELECT 'WRONG: items x payments fan-out', SUM(i.price)
FROM {S}.order_items i JOIN {S}.order_payments p USING (order_id)
JOIN {S}.orders o USING (order_id) WHERE o.order_status NOT IN ('canceled','unavailable')
UNION ALL
SELECT 'WRONG: payment_value (incl. freight)', SUM(p.payment_value)
FROM {S}.order_payments p JOIN {S}.orders o USING (order_id) WHERE o.order_status NOT IN ('canceled','unavailable')
"""))
