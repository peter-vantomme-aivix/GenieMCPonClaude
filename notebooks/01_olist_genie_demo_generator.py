# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Olist Genie demo generator
# MAGIC
# MAGIC Builds the demo schema on top of raw Olist and plants three anomalies that the blog's use cases reveal.
# MAGIC
# MAGIC | Output (`olist_demo`) | What it is |
# MAGIC |---|---|
# MAGIC | `orders`, `order_items`, `order_payments`, `order_reviews`, `customers`, `sellers`, `products`, `geolocation`, `product_category_name_translation` | Olist tables, with the A4 orders added and the A5 strike delays applied |
# MAGIC | `shipments` | One row per order: fictional carrier, pickup, delivery, SLA due date, breach flag |
# MAGIC | `marketing_spend` | Weekly spend, impressions, clicks and attributed orders by state and channel |
# MAGIC
# MAGIC | Anomaly | What is planted | Revealed by |
# MAGIC |---|---|---|
# MAGIC | **A2** | MG `paid_social` spend ×3 for 12 weeks (Jan to Mar 2018). Impressions and clicks rise, attributed orders don't | #4 "Where are we spending marketing money that doesn't convert?" |
# MAGIC | **A4** | 45 orders of 3,000-5,000 BRL (big enough to rank among the top-50 customers), 1 credit-card installment, 45 brand-new customers sharing one zip prefix, 2 sellers, within 5 days | #13 "Find suspicious order patterns" / "Who are our top customers?" |
# MAGIC | **A5** | Carrier **RodoNorte** is 5-10 days late on shipments picked up 21 to 31 May 2018 (the real Brazilian truckers' strike) | #19 "Which carrier breached SLA in May 2018, and why?" |
# MAGIC
# MAGIC The answer key goes to `olist_demo_private`. **Never add that schema to the Genie space.**

# COMMAND ----------

def _param(name, default):
    try:
        dbutils.widgets.text(name, default)
        return dbutils.widgets.get(name)
    except NameError:  # running outside Databricks
        return default

CATALOG = _param("catalog", "main")
SRC = "olist_raw"               # raw Olist tables from notebook 00
DEMO = "olist_demo"             # what Genie sees
PRIVATE = "olist_demo_private"  # answer key, NOT in the Genie space
SEED = 42

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{DEMO}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{PRIVATE}")

def src(t):  return spark.table(f"{CATALOG}.{SRC}.{t}")
def demo(t): return f"{CATALOG}.{DEMO}.{t}"

def save(df, name, schema=DEMO):
    (df.write.mode("overwrite").option("overwriteSchema", True)
       .saveAsTable(f"{CATALOG}.{schema}.{name}"))
    print(f"wrote {schema}.{name}: {spark.table(f'{CATALOG}.{schema}.{name}').count():,} rows")

# COMMAND ----------

import random, uuid, datetime as dt
from pyspark.sql import functions as F, types as T

rng = random.Random(SEED)
def new_id():
    return uuid.UUID(int=rng.getrandbits(128)).hex

def h01(*cols, salt=""):
    """Deterministic pseudo-random number in [0,1) from column values."""
    return (F.pmod(F.xxhash64(F.lit(salt), *cols), F.lit(1_000_000)) / F.lit(1_000_000.0))

orders_raw    = src("orders")
items_raw     = src("order_items")
payments_raw  = src("order_payments")
customers_raw = src("customers")
products_raw  = src("products")
sellers_raw   = src("sellers")
geo_raw       = src("geolocation")

# COMMAND ----------

# MAGIC %md
# MAGIC ## A4 · Suspicious order cluster
# MAGIC One quiet SP zip prefix, 45 brand-new accounts, 2 electronics/IT sellers, 11-15 June 2018, every order 3,000-5,000 BRL (real customers rank 10 ≈ 4,400, rank 50 ≈ 2,900, so they land in a top-customers list) paid in a single credit-card installment.

# COMMAND ----------

# Fraud zip: an SP prefix that exists in geolocation but has very few real customers.
fraud_zip_row = spark.sql(f"""
  SELECT c.customer_zip_code_prefix AS zip, FIRST(c.customer_city) AS city
  FROM {CATALOG}.{SRC}.customers c
  WHERE c.customer_state = 'SP'
    AND c.customer_zip_code_prefix IN (SELECT geolocation_zip_code_prefix FROM {CATALOG}.{SRC}.geolocation)
  GROUP BY c.customer_zip_code_prefix
  HAVING COUNT(*) = 1
  ORDER BY c.customer_zip_code_prefix
  LIMIT 1
""").first()
FRAUD_ZIP, FRAUD_CITY = fraud_zip_row["zip"], fraud_zip_row["city"]

# Two sellers in electronics / IT accessories with plenty of products.
fraud_sellers = [r["seller_id"] for r in spark.sql(f"""
  SELECT i.seller_id, COUNT(DISTINCT i.product_id) n
  FROM {CATALOG}.{SRC}.order_items i
  JOIN {CATALOG}.{SRC}.products p USING (product_id)
  WHERE p.product_category_name IN ('informatica_acessorios', 'eletronicos', 'telefonia')
  GROUP BY i.seller_id HAVING n >= 20
  ORDER BY i.seller_id LIMIT 2
""").collect()]

seller_products = {
    s: [r["product_id"] for r in spark.sql(f"""
        SELECT DISTINCT product_id FROM {CATALOG}.{SRC}.order_items
        WHERE seller_id = '{s}' ORDER BY product_id LIMIT 30""").collect()]
    for s in fraud_sellers
}
print("fraud zip:", FRAUD_ZIP, FRAUD_CITY, "| sellers:", fraud_sellers)

a4_orders, a4_items, a4_payments, a4_customers = [], [], [], []
start = dt.datetime(2018, 6, 11, 9, 0)
for i in range(45):
    cust_id, cust_uid, order_id = new_id(), new_id(), new_id()
    seller = fraud_sellers[i % 2]
    product = rng.choice(seller_products[seller])
    purchase = start + dt.timedelta(days=rng.randint(0, 4), hours=rng.randint(0, 12), minutes=rng.randint(0, 59))
    price = round(rng.uniform(3000, 5000), 2)
    freight = round(rng.uniform(20, 60), 2)
    carrier_date = purchase + dt.timedelta(days=1, hours=rng.randint(1, 8))
    delivered = carrier_date + dt.timedelta(days=rng.randint(2, 5))
    a4_customers.append((cust_id, cust_uid, FRAUD_ZIP, FRAUD_CITY, "SP"))
    a4_orders.append((order_id, cust_id, "delivered", purchase, purchase + dt.timedelta(minutes=12),
                      carrier_date, delivered, dt.datetime.combine((purchase + dt.timedelta(days=15)).date(), dt.time())))
    a4_items.append((order_id, 1, product, seller, purchase + dt.timedelta(days=3), price, freight))
    a4_payments.append((order_id, 1, "credit_card", 1, round(price + freight, 2)))

a4_customers_df = spark.createDataFrame(a4_customers, customers_raw.schema)
a4_orders_df    = spark.createDataFrame(a4_orders, "order_id string, customer_id string, order_status string, order_purchase_timestamp timestamp, order_approved_at timestamp, order_delivered_carrier_date timestamp, order_delivered_customer_date timestamp, order_estimated_delivery_date timestamp")
a4_items_df     = spark.createDataFrame(a4_items, "order_id string, order_item_id int, product_id string, seller_id string, shipping_limit_date timestamp, price double, freight_value double")
a4_payments_df  = spark.createDataFrame(a4_payments, "order_id string, payment_sequential int, payment_type string, payment_installments int, payment_value double")

def union_cast(base, extra):
    return base.unionByName(extra.select([F.col(f.name).cast(f.dataType) for f in base.schema.fields]))

orders_all    = union_cast(orders_raw, a4_orders_df)
items_all     = union_cast(items_raw, a4_items_df)
payments_all  = union_cast(payments_raw, a4_payments_df)
customers_all = union_cast(customers_raw, a4_customers_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Shipments + A5 · RodoNorte during the truckers' strike
# MAGIC Four fictional carriers. SLA due date = Olist's estimated delivery date.
# MAGIC RodoNorte shipments picked up 21-31 May 2018 get 5-10 extra days, matching the real Brazilian truckers' strike (21 May to about 1 June 2018).

# COMMAND ----------

STRIKE_START, STRIKE_END = "2018-05-21", "2018-05-31"

u = h01("order_id", salt="carrier")
ships = (orders_all
  .select("order_id", "order_status",
          F.col("order_delivered_carrier_date").alias("picked_up_at"),
          F.col("order_delivered_customer_date").alias("orig_delivered_at"),
          F.to_date("order_estimated_delivery_date").alias("sla_due_date"))
  .withColumn("carrier", F.when(u < 0.35, "RodoNorte").when(u < 0.60, "ExpressoSul")
                          .when(u < 0.85, "ViaLog").otherwise("LogiPampa"))
  .withColumn("strike_hit", (F.col("carrier") == "RodoNorte")
              & F.to_date("picked_up_at").between(STRIKE_START, STRIKE_END)
              & F.col("orig_delivered_at").isNotNull())
  .withColumn("extra_days", F.when(F.col("strike_hit"), 5 + F.floor(h01("order_id", salt="strike") * 6)).otherwise(0).cast("int"))
  .withColumn("delivered_at", F.when(F.col("strike_hit"),
              F.expr("orig_delivered_at + make_interval(0, 0, 0, extra_days, 0, 0, 0)")).otherwise(F.col("orig_delivered_at")))
)

shipments = ships.select(
    F.concat(F.lit("SHP-"), F.substring("order_id", 1, 12)).alias("shipment_id"),
    "order_id", "carrier", "picked_up_at", "delivered_at", "sla_due_date",
    F.datediff("delivered_at", "picked_up_at").alias("transit_days"),
    F.when(F.col("delivered_at").isNull(), F.lit(None).cast("boolean"))
     .otherwise(F.to_date("delivered_at") > F.col("sla_due_date")).alias("sla_breached"),
)

# Keep orders consistent with shipments
orders_demo = (orders_all.join(ships.select("order_id", "strike_hit", "delivered_at"), "order_id", "left")
  .withColumn("order_delivered_customer_date",
              F.when(F.col("strike_hit"), F.col("delivered_at")).otherwise(F.col("order_delivered_customer_date")))
  .drop("strike_hit", "delivered_at"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Marketing spend + A2 · MG paid social with no lift
# MAGIC Baseline: each state-week-channel gets spend proportional to that state's real orders, with deterministic noise.
# MAGIC A2: MG `paid_social` spend, impressions ×3 and clicks ×2.5 for the 12 weeks from 8 Jan 2018. Attributed orders stay at baseline.

# COMMAND ----------

CHANNELS = [  # channel, share of orders attributed, cost per attributed order (BRL), impressions per BRL, CTR
    ("paid_search", 0.18, 22.0, 60, 0.040),
    ("paid_social", 0.12, 28.0, 220, 0.012),
    ("email",       0.08,  4.0, 30, 0.060),
    ("affiliates",  0.06, 18.0, 90, 0.020),
]
chan_df = spark.createDataFrame(CHANNELS, "channel string, share double, cpa double, imp_per_brl int, ctr double")

state_week = (orders_demo.join(customers_all, "customer_id")
  .where(F.col("order_purchase_timestamp") >= "2017-01-02")
  .groupBy(F.col("customer_state").alias("state"),
           F.date_trunc("week", "order_purchase_timestamp").cast("date").alias("week_start"))
  .agg(F.countDistinct("order_id").alias("orders")))

A2_START, A2_END = "2018-01-08", "2018-03-26"   # 12 week starts
ms = (state_week.crossJoin(chan_df)
  .withColumn("noise", 0.85 + 0.3 * h01("state", "week_start", "channel", salt="mkt"))
  .withColumn("attributed_orders", F.round(F.col("orders") * F.col("share") * F.col("noise")).cast("int"))
  .withColumn("spend_brl", F.round(F.greatest(F.col("attributed_orders"), F.lit(1)) * F.col("cpa") * (2 - F.col("noise")), 2))
  .withColumn("is_a2", (F.col("state") == "MG") & (F.col("channel") == "paid_social")
              & F.col("week_start").between(A2_START, A2_END))
  .withColumn("spend_brl", F.when(F.col("is_a2"), F.round(F.col("spend_brl") * 3, 2)).otherwise(F.col("spend_brl")))
  .withColumn("impressions", (F.col("spend_brl") * F.col("imp_per_brl")).cast("long"))
  .withColumn("clicks", F.round(F.col("impressions") * F.col("ctr") * F.when(F.col("is_a2"), 2.5 / 3).otherwise(1)).cast("long"))
)
marketing_spend = ms.select("week_start", "state", "channel", "spend_brl", "impressions", "clicks", "attributed_orders")

# COMMAND ----------

# MAGIC %md ## Write the demo schema

# COMMAND ----------

save(orders_demo, "orders")
save(items_all, "order_items")
save(payments_all, "order_payments")
save(customers_all, "customers")
save(src("order_reviews"), "order_reviews")
save(products_raw, "products")
save(sellers_raw, "sellers")
save(geo_raw, "geolocation")
save(src("product_category_name_translation"), "product_category_name_translation")
save(shipments, "shipments")
save(marketing_spend, "marketing_spend")

answer_key = spark.createDataFrame([
    ("A2", "MG paid_social spend x3, impressions x3, clicks x2.5, attributed orders flat", "state=MG, channel=paid_social", A2_START, A2_END, "#4"),
    ("A4", f"45 new customers in zip {FRAUD_ZIP}, 3000-5000 BRL, 1 installment, credit card, 2 sellers", f"zip={FRAUD_ZIP}; sellers={','.join(fraud_sellers)}", "2018-06-11", "2018-06-15", "#13"),
    ("A5", "RodoNorte +5-10 days on pickups during the Brazilian truckers' strike", "carrier=RodoNorte", STRIKE_START, STRIKE_END, "#19"),
], "anomaly string, description string, entity string, window_start string, window_end string, use_case string")
save(answer_key, "anomaly_answer_key", PRIVATE)
save(a4_orders_df.select("order_id"), "a4_order_ids", PRIVATE)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Comments and keys
# MAGIC Genie relies on table and column comments. PK/FK constraints are informational, and they tell Genie how to join.

# COMMAND ----------

TABLE_COMMENTS = {
  "orders": "One row per order (Olist, Brazil, 2016-09 to 2018-10). order_status 'canceled'/'unavailable' should be excluded from revenue. Late = delivered after order_estimated_delivery_date.",
  "order_items": "One row per item in an order. price = item revenue in BRL (excl. freight). freight_value = shipping charged. Revenue = SUM(price) for non-canceled orders.",
  "order_payments": "Payments per order; an order can have several (vouchers, split payment). Do NOT join to order_items to compute revenue: it fans out.",
  "order_reviews": "Customer reviews, score 1-5, optional free-text Portuguese comment. Some orders have more than one review.",
  "customers": "customer_id is per order; customer_unique_id identifies the actual person. Use customer_unique_id for repeat buyers, LTV and customer counts.",
  "sellers": "Marketplace sellers with location.",
  "products": "Product catalog; product_category_name is Portuguese, translate via product_category_name_translation.",
  "geolocation": "Zip prefix to lat/lng. Many rows per prefix: aggregate before joining.",
  "product_category_name_translation": "Portuguese to English category names.",
  "shipments": "One shipment per order with the carrier that delivered it. sla_breached = delivered after sla_due_date (the promised delivery date).",
  "marketing_spend": "Weekly marketing spend by customer state and channel, with impressions, clicks and orders attributed to that channel. CPA = spend_brl / attributed_orders.",
}
for t, c in TABLE_COMMENTS.items():
    spark.sql(f"COMMENT ON TABLE {demo(t)} IS '{c.replace(chr(39), chr(92) + chr(39))}'")

COLUMN_COMMENTS = {
  ("orders", "order_purchase_timestamp"): "When the customer placed the order. Use for all time-based analysis.",
  ("orders", "order_estimated_delivery_date"): "Delivery date promised to the customer.",
  ("order_items", "price"): "Item price in BRL. This is revenue.",
  ("order_payments", "payment_installments"): "Number of credit-card installments chosen by the customer.",
  ("customers", "customer_unique_id"): "Stable person identifier across orders.",
  ("customers", "customer_zip_code_prefix"): "First 5 digits of the customer zip code.",
  ("shipments", "carrier"): "Logistics carrier: RodoNorte, ExpressoSul, ViaLog or LogiPampa.",
  ("marketing_spend", "attributed_orders"): "Orders attributed to this channel in this state and week.",
}
for (t, col), c in COLUMN_COMMENTS.items():
    spark.sql(f"ALTER TABLE {demo(t)} ALTER COLUMN {col} COMMENT '{c}'")

def try_sql(stmt):
    try: spark.sql(stmt)
    except Exception as e: print("skipped:", stmt[:90], "|", str(e).splitlines()[0][:120])

PKS = {"orders": ["order_id"], "customers": ["customer_id"], "sellers": ["seller_id"],
       "products": ["product_id"], "order_items": ["order_id", "order_item_id"], "shipments": ["order_id"]}
for t, cols in PKS.items():
    for c in cols: try_sql(f"ALTER TABLE {demo(t)} ALTER COLUMN {c} SET NOT NULL")
    try_sql(f"ALTER TABLE {demo(t)} ADD CONSTRAINT pk_{t} PRIMARY KEY ({', '.join(cols)})")

FKS = [("orders", "customer_id", "customers"), ("order_items", "order_id", "orders"),
       ("order_items", "product_id", "products"), ("order_items", "seller_id", "sellers"),
       ("order_payments", "order_id", "orders"), ("order_reviews", "order_id", "orders"),
       ("shipments", "order_id", "orders")]
for t, c, ref in FKS:
    try_sql(f"ALTER TABLE {demo(t)} ADD CONSTRAINT fk_{t}_{c} FOREIGN KEY ({c}) REFERENCES {demo(ref)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sanity checks: each anomaly must be visible before you build the Genie space

# COMMAND ----------

# MAGIC %md **A2**: MG paid_social CPA should jump about 3× from Jan to Mar 2018.

# COMMAND ----------

display(spark.sql(f"""
  SELECT week_start, spend_brl, clicks, attributed_orders, ROUND(spend_brl / NULLIF(attributed_orders,0), 1) AS cpa
  FROM {demo('marketing_spend')}
  WHERE state = 'MG' AND channel = 'paid_social' AND week_start BETWEEN '2017-11-01' AND '2018-05-31'
  ORDER BY week_start"""))

# COMMAND ----------

# MAGIC %md **A4**: one zip prefix with about 45 first-time, high-value, single-installment orders.

# COMMAND ----------

display(spark.sql(f"""
  SELECT c.customer_zip_code_prefix, COUNT(DISTINCT o.order_id) AS orders,
         COUNT(DISTINCT c.customer_unique_id) AS customers, ROUND(SUM(p.payment_value)) AS paid,
         MIN(o.order_purchase_timestamp) AS first_order, MAX(o.order_purchase_timestamp) AS last_order
  FROM {demo('orders')} o
  JOIN {demo('customers')} c USING (customer_id)
  JOIN {demo('order_payments')} p USING (order_id)
  WHERE p.payment_installments = 1 AND p.payment_value >= 900
  GROUP BY 1 ORDER BY orders DESC LIMIT 10"""))

# COMMAND ----------

# MAGIC %md **A5**: RodoNorte's breach rate in the weeks of 21 and 28 May 2018 should tower over the other carriers.

# COMMAND ----------

display(spark.sql(f"""
  SELECT DATE_TRUNC('week', picked_up_at) AS week, carrier,
         COUNT(*) AS shipments, ROUND(AVG(CAST(sla_breached AS INT)) * 100, 1) AS breach_pct,
         ROUND(AVG(transit_days), 1) AS avg_transit_days
  FROM {demo('shipments')}
  WHERE picked_up_at BETWEEN '2018-04-30' AND '2018-06-24'
  GROUP BY ALL ORDER BY week, carrier"""))
