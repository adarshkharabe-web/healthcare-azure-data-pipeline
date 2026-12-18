# Databricks notebook source
# MAGIC %md
# MAGIC # Silver layer: Bronze Delta -> validated, standardised Delta tables
# MAGIC Steps per table: keep the latest version of each record, standardise values, validate, quarantine rejected records, publish valid records.

# COMMAND ----------

import json
from datetime import datetime
from pyspark.sql import functions as F, Window

OUTPUT_FORMAT = "delta"

dbutils.widgets.text("batch_id", "")
batch_id = dbutils.widgets.get("batch_id") or datetime.utcnow().strftime("manual_%Y%m%d%H%M%S")
print("Silver run for batch:", batch_id)

spark.sql("CREATE SCHEMA IF NOT EXISTS silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS quarantine")

# COMMAND ----------

# ---------- Rules ----------
def blank(c):
    return F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == "")

APPOINTMENT_STATUS = ["BOOKED", "COMPLETED", "CANCELLED", "NO_SHOW"]
ENCOUNTER_STATUS = ["OPEN", "CLOSED"]
ENCOUNTER_TYPE = ["ED", "INPATIENT", "OBSERVATION", "OUTPATIENT"]
CLAIM_STATUS = ["DRAFT", "SUBMITTED", "APPROVED", "DENIED", "PAID", "VOID"]
RX_STATUS = ["ACTIVE", "COMPLETED", "CANCELLED"]
LAB_STATUS = ["FINAL", "CORRECTED", "PRELIMINARY"]
GENDER = ["MALE", "FEMALE", "OTHER"]

# pk: business key | required: must not be null or blank | upper: code columns to standardise
# checks: (reason, condition that is True when the record is INVALID) | refs: (column, parent table, parent key)
TABLES = {
    "hospitals": dict(pk="hospital_id", upper=[],
        required=["hospital_id", "hospital_name", "city", "region", "time_zone"], checks=[], refs=[]),
    "departments": dict(pk="department_id", upper=[],
        required=["department_id", "hospital_id", "department_name", "specialty"], checks=[],
        refs=[("hospital_id", "hospitals", "hospital_id")]),
    "providers": dict(pk="provider_id", upper=[],
        required=["provider_id", "department_id", "provider_name", "specialty"], checks=[],
        refs=[("department_id", "departments", "department_id")]),
    "patients": dict(pk="patient_id", upper=["gender"],
        required=["patient_id", "patient_name", "birth_date", "gender"],
        checks=[("birth_date is in the future", F.col("birth_date") > F.current_date()),
                ("gender not allowed", ~F.col("gender").isin(GENDER))],
        refs=[]),
    "insurance_plans": dict(pk="plan_id", upper=["plan_type"],
        required=["plan_id", "payer_name", "plan_name", "plan_type"], checks=[], refs=[]),
    "appointments": dict(pk="appointment_id", upper=["status"],
        required=["appointment_id", "patient_id", "provider_id", "department_id", "scheduled_at", "booked_at", "status"],
        checks=[("status not allowed", ~F.col("status").isin(APPOINTMENT_STATUS)),
                ("seen_at is before checked_in_at", F.col("seen_at") < F.col("checked_in_at")),
                ("completed appointment has no seen_at", (F.col("status") == "COMPLETED") & F.col("seen_at").isNull())],
        refs=[("patient_id", "patients", "patient_id"), ("provider_id", "providers", "provider_id"),
              ("department_id", "departments", "department_id")]),
    "encounters": dict(pk="encounter_id", upper=["encounter_type", "status"],
        required=["encounter_id", "patient_id", "provider_id", "department_id", "encounter_type", "admitted_at", "status"],
        checks=[("encounter_type not allowed", ~F.col("encounter_type").isin(ENCOUNTER_TYPE)),
                ("status not allowed", ~F.col("status").isin(ENCOUNTER_STATUS)),
                ("discharged_at is before admitted_at", F.col("discharged_at") < F.col("admitted_at"))],
        refs=[("patient_id", "patients", "patient_id"), ("provider_id", "providers", "provider_id"),
              ("department_id", "departments", "department_id")]),
    "claims": dict(pk="claim_id", upper=["status", "currency_code"],
        required=["claim_id", "encounter_id", "plan_id", "status", "billed_amount", "paid_amount", "currency_code"],
        checks=[("status not allowed", ~F.col("status").isin(CLAIM_STATUS)),
                ("billed_amount is negative", F.col("billed_amount") < 0),
                ("paid_amount is negative", F.col("paid_amount") < 0),
                ("allowed_amount is negative", F.col("allowed_amount") < 0),
                ("adjudicated_at is before submitted_at", F.col("adjudicated_at") < F.col("submitted_at"))],
        refs=[("encounter_id", "encounters", "encounter_id"), ("plan_id", "insurance_plans", "plan_id")]),
    "prescriptions": dict(pk="prescription_id", upper=["status"],
        required=["prescription_id", "encounter_id", "provider_id", "medication_name", "quantity_ordered", "ordered_at", "status"],
        checks=[("status not allowed", ~F.col("status").isin(RX_STATUS)),
                ("quantity_ordered is zero or negative", F.col("quantity_ordered") <= 0)],
        refs=[("encounter_id", "encounters", "encounter_id"), ("provider_id", "providers", "provider_id")]),
    "lab_results": dict(pk="lab_result_id", upper=["status"],
        required=["lab_result_id", "encounter_id", "provider_id", "lab_order_number", "test_code", "test_name", "resulted_at", "status"],
        checks=[("status not allowed", ~F.col("status").isin(LAB_STATUS)),
                ("first_final_at is before collected_at", F.col("first_final_at") < F.col("collected_at"))],
        refs=[("encounter_id", "encounters", "encounter_id"), ("provider_id", "providers", "provider_id")]),
}

# COMMAND ----------

# ---------- Helper functions ----------
def latest_version(df, pk):
    """Keep the newest version of every key. Flag keys that arrived more than once in the same batch."""
    df = df.withColumn("_dup_count", F.count("*").over(Window.partitionBy(pk, "batch_id")))
    w = Window.partitionBy(pk).orderBy(F.col("ingestion_time").desc(), F.col("updated_at").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def standardise(df, upper_cols):
    """Trim text values and make code columns upper case. Valid nulls stay null."""
    for name, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(name, F.trim(F.col(name)))
    for name in upper_cols:
        df = df.withColumn(name, F.upper(F.col(name)))
    return df


def process_table(table, cfg):
    source = f"bronze.{table}"
    if not spark.catalog.tableExists(source):
        print(f"SKIP {table}: {source} not found")
        return

    df = latest_version(spark.table(source), cfg["pk"])
    df = standardise(df, cfg["upper"])
    data_cols = [c for c in df.columns if c not in ("load_mode", "source") and not c.startswith("_")]

    reasons = [(f"{c} is missing or blank", blank(c)) for c in cfg["required"]]
    reasons += cfg["checks"]
    reasons.append(("duplicate key in the same batch", F.col("_dup_count") > 1))

    for col, parent, parent_key in cfg["refs"]:
        parent_table = f"bronze.{parent}"
        if not spark.catalog.tableExists(parent_table):
            continue
        keys = (spark.table(parent_table).select(F.col(parent_key).alias("_pk")).distinct()
                .withColumn("_found", F.lit(True)))
        df = df.join(F.broadcast(keys), df[col] == keys["_pk"], "left")
        df = df.withColumn(f"_ref_{col}", F.col("_found").isNull() & F.col(col).isNotNull()).drop("_pk", "_found")
        reasons.append((f"{col} not found in {parent}", F.col(f"_ref_{col}")))

    reason_array = F.filter(F.array(*[F.when(cond, F.lit(text)) for text, cond in reasons]), lambda x: x.isNotNull())
    df = df.withColumn("_reasons", reason_array).cache()

    valid = df.filter(F.size("_reasons") == 0).select(*data_cols)
    rejected = df.filter(F.size("_reasons") > 0)

    valid.write.format(OUTPUT_FORMAT).mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"silver.{table}")

    quarantine = rejected.select(
        F.lit(table).alias("table_name"),
        F.col(cfg["pk"]).cast("string").alias("record_id"),
        F.lit(batch_id).alias("batch_id"),
        F.concat_ws("; ", "_reasons").alias("reasons"),
        F.to_json(F.struct(*data_cols)).alias("record_json"),
        F.current_timestamp().alias("quarantined_at"),
    )
    q_table = "quarantine.rejected_records"
    if spark.catalog.tableExists(q_table):
        spark.sql(f"DELETE FROM {q_table} WHERE table_name = '{table}' AND batch_id = '{batch_id}'")
    quarantine.write.format(OUTPUT_FORMAT).mode("append").saveAsTable(q_table)

    print(f"{table}: valid={valid.count()}, rejected={rejected.count()}")
    df.unpersist()

# COMMAND ----------

# Parents first, so reference checks see the parent tables
ORDER = ["hospitals", "departments", "providers", "patients", "insurance_plans",
         "appointments", "encounters", "claims", "prescriptions", "lab_results"]
for t in ORDER:
    process_table(t, TABLES[t])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the result
# MAGIC Run `SELECT table_name, COUNT(*) AS rejected FROM quarantine.rejected_records GROUP BY table_name` to see rejected records per table.
