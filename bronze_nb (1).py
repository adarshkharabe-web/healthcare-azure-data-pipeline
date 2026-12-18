# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze layer: ADLS parquet -> Delta tables

# COMMAND ----------

# ====== SIRF YE 2 LINES BADLO ======
STORAGE_ACCOUNT = "YOUR_STORAGE_ACCOUNT_NAME"
STORAGE_KEY = "YOUR_STORAGE_ACCESS_KEY"
# ===================================

# COMMAND ----------

import json
from pyspark.sql.functions import lit, col, current_timestamp

dbutils.widgets.text("batch_id", "")
dbutils.widgets.text("batch_info", "[]")
dbutils.widgets.text("container", "landing")

batch_id = dbutils.widgets.get("batch_id")
batch_info = json.loads(dbutils.widgets.get("batch_info"))
container = dbutils.widgets.get("container")

spark.conf.set(
    f"fs.azure.account.key.{STORAGE_ACCOUNT}.dfs.core.windows.net",
    STORAGE_KEY,
)

source_root = (
    f"abfss://{container}@{STORAGE_ACCOUNT}.dfs.core.windows.net/"
    f"healthcare/sql/{batch_id}"
)

spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")

# COMMAND ----------

# Manual test ke liye: agar ADF ne batch_info nahi diya, to folders se list bana lo
if not batch_info:
    batch_info = [
        {"table_name": f.name.rstrip("/"), "copied_rows": -1, "load_mode": "FULL"}
        for f in dbutils.fs.ls(source_root)
    ]
    print("batch_info folders se banaya:", [b["table_name"] for b in batch_info])

# COMMAND ----------

for item in batch_info:
    table_name = item["table_name"]
    expected_rows = int(item["copied_rows"])
    target = f"bronze.{table_name}"

    if expected_rows == 0:
        print(f"No source rows: {table_name}")
        continue

    df = spark.read.parquet(f"{source_root}/{table_name}")

    bronze_df = df.select(
        "*",
        lit(batch_id).alias("batch_id"),
        lit(item["load_mode"]).alias("load_mode"),
        col("_metadata.file_path").alias("source"),
        current_timestamp().alias("ingestion_time"),
    )

    # Same batch dobara chale to duplicate na bane
    if spark.catalog.tableExists(target):
        spark.sql(f"DELETE FROM {target} WHERE batch_id = '{batch_id}'")

    bronze_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(target)

    actual = df.count()
    if expected_rows >= 0 and actual != expected_rows:
        print(f"WARNING {target}: expected {expected_rows}, found {actual}")
    print(f"Loaded: {target}, rows: {actual}")
