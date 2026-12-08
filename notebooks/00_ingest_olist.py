# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Ingest Olist (Kaggle CSV → Delta in Unity Catalog)
# MAGIC
# MAGIC 1. Run this notebook. If the landing volume is empty, it downloads *Brazilian E-Commerce Public Dataset by Olist* from Kaggle (public, CC BY-NC-SA 4.0).
# MAGIC    If your workspace has no internet egress, upload the 9 CSVs to `/Volumes/<catalog>/olist_raw/landing/` by hand.
# MAGIC 2. It writes one Delta table per CSV to `<catalog>.olist_raw`, without the `olist_` prefix and `_dataset` suffix.
# MAGIC
# MAGIC The review CSV has line breaks and quotes inside comments, so it is read with `multiLine` and `escape`.

# COMMAND ----------

def _param(name, default):
    try:
        dbutils.widgets.text(name, default)
        return dbutils.widgets.get(name)
    except NameError:  # running outside Databricks
        return default

CATALOG = _param("catalog", "main")
RAW_SCHEMA = "olist_raw"
LANDING = f"/Volumes/{CATALOG}/{RAW_SCHEMA}/landing"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{RAW_SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{RAW_SCHEMA}.landing")

FILES = {
    "customers": "olist_customers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "product_category_name_translation": "product_category_name_translation.csv",
}

# Zip prefixes have leading zeros: keep them as strings.
STRING_COLS = {"customer_zip_code_prefix", "seller_zip_code_prefix", "geolocation_zip_code_prefix"}

# COMMAND ----------

import os, shutil

if not all(os.path.exists(f"{LANDING}/{f}") for f in FILES.values()):
    # kagglehub downloads public datasets anonymously; set KAGGLE_USERNAME/KAGGLE_KEY if yours requires login.
    import subprocess, sys
    subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "kagglehub"])
    import kagglehub
    path = kagglehub.dataset_download("olistbr/brazilian-ecommerce")
    for f in FILES.values():
        shutil.copy(os.path.join(path, f), f"{LANDING}/{f}")
print(sorted(os.listdir(LANDING)))

# COMMAND ----------

from pyspark.sql import functions as F

for table, fname in FILES.items():
    df = (spark.read
          .option("header", True)
          .option("inferSchema", True)
          .option("multiLine", True)
          .option("escape", '"')
          .csv(f"{LANDING}/{fname}"))
    for c in df.columns:
        if c in STRING_COLS:
            df = df.withColumn(c, F.lpad(F.col(c).cast("string"), 5, "0"))
    (df.write.mode("overwrite").option("overwriteSchema", True)
       .saveAsTable(f"{CATALOG}.{RAW_SCHEMA}.{table}"))
    print(f"{table:40s} {spark.table(f'{CATALOG}.{RAW_SCHEMA}.{table}').count():>10,d} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC Expected row counts (original Kaggle release): orders ≈ 99,441 · order_items ≈ 112,650 · order_payments ≈ 103,886 ·
# MAGIC order_reviews ≈ 99,224 · customers ≈ 99,441 · sellers ≈ 3,095 · products ≈ 32,951 · geolocation ≈ 1,000,163 · translation 71.
