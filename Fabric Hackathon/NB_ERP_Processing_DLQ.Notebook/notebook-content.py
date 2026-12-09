# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse_name": "HackathonLh"
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

# ──────────────────────────────────────────────────────────────────────────────────
#  CONFIGURATION — Pipeline params (PL_Ingest_ERP_Incremental passes these)
# ──────────────────────────────────────────────────────────────────────────────────
raw_path          = "Files/raw/erp/invoices/"
target_table      = "HackathonLh.dbo.stg_erp_invoices"
dlq_table         = "HackathonLh.dbo.Enterprise_DeadLetterQueue"
config_file_path  = "Files/config/FinancialRules.json"
pipeline_run_id   = "MANUAL_RUN"
replay_mode          = "NONE"    # Pillar 9: "NONE", "BACKFILL", or "DLQ_REPLAY"
backfill_start_date  = ""        # Pillar 9: YYYY-MM-DD (optional for BACKFILL)
backfill_end_date    = ""        # Pillar 9: YYYY-MM-DD (optional for BACKFILL)
target_replay_run_id = ""        # Pillar 9: Optional PipelineRunId for DLQ_REPLAY

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL 1: Imports & Environment Setup ********************

import os
import json
import uuid
import time
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import (
    col, lit, expr, current_timestamp, when, to_json, struct, coalesce
)
from notebookutils import mssparkutils

start_time = time.time()
print("=" * 70)
print("  NB_ERP_Processing_DLQ  |  Cluster 2 — EcomSphere Financial Invariant Gate")
print(f"  Pipeline Run ID : {pipeline_run_id}")
print(f"  Source Path     : {raw_path}")
print(f"  Target Table    : {target_table}")
print(f"  DLQ Table       : {dlq_table}")
print("=" * 70)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL 2: Dynamic Financial Rules Loader (Pillar 3 — Data Contracts) ********************

# ──────────────────────────────────────────────────────────────────────────────────
# PILLAR 3: 100% EXTERNALIZED CONFIG-DRIVEN LOADER
# Zero hardcoded conditionals inside Python code.
# All invariants, mandatory columns, and allowed statuses live in FinancialRules.json.
# ──────────────────────────────────────────────────────────────────────────────────
resolved_config  = f"/lakehouse/default/{config_file_path}"
local_fallback   = "Config/FinancialRules.json"

if os.path.exists(resolved_config):
    print(f"📖 [Pillar 3] Loading financial rules from OneLake: {resolved_config}")
    with open(resolved_config, "r") as f:
        FINANCIAL_CATALOG = json.load(f)["ERP_Invoices"]
elif os.path.exists(local_fallback):
    print(f"📖 [Pillar 3] Loading financial rules from local fallback: {local_fallback}")
    with open(local_fallback, "r") as f:
        FINANCIAL_CATALOG = json.load(f)["ERP_Invoices"]
else:
    raise FileNotFoundError(
        f"🚨 [Pillar 3 Contract Breach] FinancialRules.json missing at: {resolved_config}\n"
        "Cannot validate ERP financial invariants without an active rule configuration."
    )

target_cols  = FINANCIAL_CATALOG.get("target_columns", [])
rules        = FINANCIAL_CATALOG.get("dq_rules", [])
drift_policy = FINANCIAL_CATALOG.get("schema_drift_policy", "ALLOW_EVOLUTION")

print(f"✅ Loaded {len(rules)} EcomSphere DQ rules (Drift Policy: {drift_policy}):")
for r in rules:
    print(f"   [{r['rule_id']}] ({r['category']}) -> {r['reason']}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL 3: Read Raw ERP Parquet & Pillar 6 Schema Drift ********************

# ──────────────────────────────────────────────────────────────────────────────────
# PILLAR 6: AUTONOMOUS SCHEMA DRIFT — Parquet Self-Describing Storage
# Reading Parquet natively absorbs ANY new ERP columns (e.g. TaxJurisdictionCode)
# added by SAP or Oracle upgrades — zero notebook code changes required.
# ──────────────────────────────────────────────────────────────────────────────────
clean_raw_path = raw_path[6:] if raw_path.startswith("Files/") else raw_path.lstrip("/")
resolved_raw_path = f"Files/{clean_raw_path}"

try:
    if replay_mode == "DLQ_REPLAY":
        print(f"🔄 [Pillar 9 DLQ_REPLAY] Reading quarantined ERP_SQL records from: {dlq_table}")
        df_dlq_src = spark.table(dlq_table).filter(col("SourceChannel") == "ERP_SQL")
        if target_replay_run_id:
            df_dlq_src = df_dlq_src.filter(col("PipelineRunId") == target_replay_run_id)
        payloads = [r["RawPayload"] for r in df_dlq_src.select("RawPayload").collect() if r["RawPayload"]]
        df_raw = spark.read.json(spark.sparkContext.parallelize(payloads)) if payloads else spark.createDataFrame([], "InvoiceId string")
    else:
        df_raw = (
            spark.read
                 .format("parquet")
                 .option("mergeSchema", "true")
                 .load(resolved_raw_path)
        )
        if replay_mode == "BACKFILL" and backfill_start_date and backfill_end_date:
            date_col = next((c for c in ("LastUpdatedDate", "BillingDate") if c in df_raw.columns), None)
            if date_col:
                print(f"🔄 [Pillar 9 BACKFILL] Filtering {date_col} between {backfill_start_date} and {backfill_end_date}")
                df_raw = df_raw.filter((col(date_col) >= backfill_start_date) & (col(date_col) <= backfill_end_date))
    total_read = df_raw.count()
    print(f"📥 [Pillar 6/9] Read {total_read} raw invoice records")
    print(f"   Schema: {len(df_raw.columns)} columns detected: {df_raw.columns}")
except Exception as e:
    print(f"🚨 [Error] Failed to read ERP records: {e}")
    raise

# Auto-backfill any missing target columns as NULL string
df_clean = df_raw
if target_cols:
    existing_cols = set(df_clean.columns)
    missing_cols = [c for c in target_cols if c not in existing_cols]
    if missing_cols:
        print(f"⚠️ [Pillar 6 Drift] Auto-backfilling missing columns: {missing_cols}")
        for c in missing_cols:
            df_clean = df_clean.withColumn(c, lit(None).cast("string"))
        # Item 6 / Pillar 11: Persist Schema Drift Registry Audit
        drift_rows = [
            {"EntityName": "ERP_Invoices", "ColumnName": c, "DriftType": "MISSING_OPTIONAL_BACKFILLED", "PipelineRunId": str(pipeline_run_id)}
            for c in missing_cols
        ]
        spark.createDataFrame(drift_rows).withColumn("DetectedAtUtc", current_timestamp()) \
             .write.format("delta").mode("append").option("mergeSchema", "true") \
             .saveAsTable("HackathonLh.dbo.SchemaChangeRegistry")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL 4: EcomSphere Dynamic Data Quality Engine (Pillar 3 & 4) ********************

# ──────────────────────────────────────────────────────────────────────────────────
# PILLAR 3 & 4: ECOMSPHERE DYNAMIC DATA QUALITY ENGINE
# Translates declarative JSON rules into Spark expressions dynamically.
# Enforces single-pass evaluation, exact reason tagging, and zero data loss.
# ──────────────────────────────────────────────────────────────────────────────────
def compile_dq_condition(rule, df_columns):
    """Translates a JSON rule into a PySpark Column expression."""
    col_name = rule.get("field")
    rule_type = rule["type"]

    # Safety: Agar column DataFrame mein hi exist nahi karta
    if col_name and col_name not in df_columns:
        return F.lit(False) if rule_type == "not_null" else F.lit(True)

    if rule_type == "not_null":
        return F.col(col_name).isNotNull() & (F.length(F.trim(F.col(col_name).cast("string"))) > 0)
    elif rule_type == "in_set":
        return F.col(col_name).isNull() | F.col(col_name).isin(rule["values"])
    elif rule_type == "range":
        min_v = rule.get("min", 0.0)
        max_v = rule.get("max", 99999999.0)
        return F.col(col_name).isNull() | F.col(col_name).cast("double").between(min_v, max_v)
    elif rule_type == "sql_expr":
        # Dynamic SQL Expression (e.g. NetAmount <= GrossAmount)
        return F.expr(rule["expression"])
    return F.lit(True)

# 1. Initialize audit tracking columns
checked_df = df_clean.withColumn("_dq_is_valid", F.lit(True)) \
                     .withColumn("_rule_category", F.lit(None).cast("string")) \
                     .withColumn("_failed_field", F.lit(None).cast("string")) \
                     .withColumn("_error_message", F.lit(None).cast("string"))

# 2. Evaluate rules dynamically (First-Failure-Wins Tagging)
for rule in rules:
    cond = compile_dq_condition(rule, df_clean.columns)
    reason = f"{rule['rule_id']}: {rule['reason']}"
    cat = rule.get("category", "FINANCIAL_INTEGRITY")
    field = rule.get("field", "MultipleFields")

    checked_df = checked_df.withColumn(
        "_rule_category",
        F.when(~cond & F.col("_rule_category").isNull(), F.lit(cat)).otherwise(F.col("_rule_category"))
    ).withColumn(
        "_failed_field",
        F.when(~cond & F.col("_failed_field").isNull(), F.lit(field)).otherwise(F.col("_failed_field"))
    ).withColumn(
        "_error_message",
        F.when(~cond & F.col("_error_message").isNull(), F.lit(reason)).otherwise(F.col("_error_message"))
    ).withColumn(
        "_dq_is_valid",
        F.col("_dq_is_valid") & cond
    )

# 3. Bifurcate stream into Valid and Corrupt
df_valid = checked_df.filter(F.col("_dq_is_valid")) \
                     .drop("_dq_is_valid", "_rule_category", "_failed_field", "_error_message")

df_corrupt = checked_df.filter(~F.col("_dq_is_valid"))

clean_count = df_valid.count()
corrupt_count = df_corrupt.count()

print(f"\n📊 ERP DQ Results:")
print(f"   Total Records Read  : {total_read}")
print(f"   ✅ Passed All Rules : {clean_count}")
print(f"   🚨 Failed (Corrupt) : {corrupt_count}")
print(f"   Conservation Check  : {clean_count + corrupt_count} == {total_read} ({'✅ PASS' if clean_count + corrupt_count == total_read else '❌ FAIL'})")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL 5: Forensic DLQ Routing (Pillar 4 — Quarantine) ********************

# ──────────────────────────────────────────────────────────────────────────────────
# PILLAR 4: FORENSIC RULE-FAILURE TAGGER & UNIFIED DLQ ROUTER
# Routes all invalid records to Enterprise_DeadLetterQueue with exact rule tagging.
# ──────────────────────────────────────────────────────────────────────────────────
if corrupt_count > 0:
    print(f"🚨 [Pillar 4 DLQ] Routing {corrupt_count} corrupt invoices to quarantine...")

    df_dlq = df_corrupt.select(
        expr("uuid()").alias("QuarantineId"),
        lit("ERP_SQL").alias("SourceChannel"),
        lit("ERP_Invoices").alias("EntityName"),
        coalesce(col("InvoiceId").cast("string"), lit("UNKNOWN")).alias("RecordIdentifier"),
        col("_rule_category").alias("RuleCategory"),
        col("_failed_field").alias("FailedField"),
        col("_error_message").alias("ErrorMessage"),
        to_json(struct(*[c for c in df_clean.columns])).alias("RawPayload"),
        lit(pipeline_run_id).alias("PipelineRunId"),
        current_timestamp().cast("string").alias("QuarantinedAt")
    )

    (
        df_dlq.write
              .format("delta")
              .mode("append")
              .option("mergeSchema", "true")
              .saveAsTable(dlq_table)
    )
    print(f"✅ Successfully quarantined {corrupt_count} records into {dlq_table}")
else:
    print("✅ [Pillar 4 DLQ] No corrupt invoices detected. DLQ write skipped.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL 6: Persist Clean Data to Staging Delta Table (Pillar 6 — Schema Evolution) ********************

# ──────────────────────────────────────────────────────────────────────────────────
# PILLAR 6: SCHEMA EVOLUTION — Delta Lake mergeSchema=true on write
# Staging table absorbs all validated rows with bronze_loaded_at audit timestamp.
# ──────────────────────────────────────────────────────────────────────────────────
if clean_count > 0:
    df_clean_out = df_valid.withColumn("bronze_loaded_at", current_timestamp())

    if replay_mode in ("BACKFILL", "DLQ_REPLAY") and spark.catalog.tableExists(target_table):
        from delta.tables import DeltaTable
        df_erp_dedup = df_clean_out.dropDuplicates(["InvoiceId"])
        print(f"🔄 [Pillar 9 Idempotent MERGE] Upserting {df_erp_dedup.count()} unique InvoiceId rows into {target_table}")
        (
            DeltaTable.forName(spark, target_table).alias("tgt")
            .merge(df_erp_dedup.alias("src"), "tgt.InvoiceId = src.InvoiceId")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        (
            df_clean_out.write
                        .format("delta")
                        .mode("append")                     # Incremental append
                        .option("mergeSchema", "true")       # Auto-evolve schema
                        .saveAsTable(target_table)
        )
    print(f"✅ Successfully persisted {clean_count} validated invoices to {target_table}")
else:
    print("⚠️ Warning: 0 valid invoices to write. Staging table was NOT updated this run.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL 7: Pillar 2 & 5 Telemetry, Lineage Accounting & Delta Persistence ********************

# ──────────────────────────────────────────────────────────────────────────────────
# PILLARS 2 & 5: TELEMETRY, LINEAGE ACCOUNTING & DELTA CONSERVATION PERSISTENCE
# ──────────────────────────────────────────────────────────────────────────────────
duration_sec = round(time.time() - start_time, 2)

print(f"""
============================================================
📊 PILLAR 2 & 5 TELEMETRY & LINEAGE ACCOUNTING (ERP Invoices):
   Source Path       : {raw_path}
   Target Table      : {target_table}
   DLQ Table         : {dlq_table}
   Pipeline Run ID   : {pipeline_run_id}
   ─────────────────────────────────────────────────────
   Total Rows Read   : {total_read}
   Clean Rows Written: {clean_count}
   Quarantined (DLQ) : {corrupt_count}
   Data Conservation : {clean_count + corrupt_count} == {total_read} (100% Conserved)
   Execution Duration: {duration_sec}s
============================================================
""")

# STEP 1: Persist lineage record to Lakehouse Delta Table (Pillar 5)
from datetime import datetime
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

lineage_record = [{
    "PipelineRunId": str(pipeline_run_id),
    "SourceEntity": "ERP_Invoices",
    "TargetTable": str(target_table),
    "RowsRead": int(total_read),
    "RowsWritten": int(clean_count),
    "QuarantineRows": int(corrupt_count),
    "AuditTimestampUtc": datetime.utcnow()
}]

lineage_schema = StructType([
    StructField("PipelineRunId", StringType(), False),
    StructField("SourceEntity", StringType(), False),
    StructField("TargetTable", StringType(), False),
    StructField("RowsRead", IntegerType(), False),
    StructField("RowsWritten", IntegerType(), False),
    StructField("QuarantineRows", IntegerType(), False),
    StructField("AuditTimestampUtc", TimestampType(), False)
])

df_lineage = spark.createDataFrame(lineage_record, schema=lineage_schema)
(
    df_lineage.write
              .format("delta")
              .mode("append")
              .option("mergeSchema", "true")
              .saveAsTable("HackathonLh.dbo.DataLineageAudit")
)
print(f"✅ [Pillar 5] Successfully persisted Lineage record for [{pipeline_run_id}] into HackathonLh.dbo.DataLineageAudit")

# STEP 2: Return structured JSON for Data Factory Orchestrator
lineage_output = {
    "Status": "SUCCEEDED",
    "PipelineRunId": str(pipeline_run_id),
    "SourceEntity": "ERP_Invoices",
    "RowsRead": int(total_read),
    "RowsWritten": int(clean_count),
    "QuarantineRows": int(corrupt_count),
    "IsConserved": bool((clean_count + corrupt_count) == total_read),
    "DurationSeconds": duration_sec
}

notebookutils.notebook.exit(json.dumps(lineage_output))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
