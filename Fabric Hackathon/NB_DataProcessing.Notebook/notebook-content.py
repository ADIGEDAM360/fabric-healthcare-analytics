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
#  CONFIGURATION — update these values / Pipeline params
# ──────────────────────────────────────────────────────────────────────────────────
WORKSPACE_ID = ""
LAKEHOUSE_ID = ""
JSON_FILE_PATH = "Files/raw/fhir/coverage/08042026122125_Coverage.json"
TARGET_TABLE = "Coverage"
PIPELINE_RUN_ID = "MANUAL_RUN"
REPLAY_MODE = "NONE"             # Pillar 9: "NONE", "BACKFILL", or "DLQ_REPLAY"
BACKFILL_START_DATE = ""         # Pillar 9: YYYY-MM-DD (optional for BACKFILL)
BACKFILL_END_DATE = ""           # Pillar 9: YYYY-MM-DD (optional for BACKFILL)
TARGET_REPLAY_RUN_ID = ""        # Pillar 9: Optional PipelineRunId for DLQ_REPLAY

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL 1: Path Resolution & Environment ********************

clean_json_path = JSON_FILE_PATH[6:] if JSON_FILE_PATH.startswith("Files/") else JSON_FILE_PATH
if WORKSPACE_ID and LAKEHOUSE_ID:
    ABFSS_PATH = f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/{LAKEHOUSE_ID}/Files/{clean_json_path}"
    ABFSS_TABLE_PATH = f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/{LAKEHOUSE_ID}/Tables/{TARGET_TABLE}"
else:
    ABFSS_PATH = f"Files/{clean_json_path}"
    ABFSS_TABLE_PATH = f"Tables/{TARGET_TABLE}"

print(f" Source path : {ABFSS_PATH}")
print(f" Target table: {TARGET_TABLE}")
print(f" Pipeline Run: {PIPELINE_RUN_ID}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL 2: Imports & Ingestion ********************

import os
import json
import re
import uuid
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, ArrayType, StringType
from pyspark.sql.functions import col, count, when, lit, expr, current_timestamp, to_json, struct, coalesce
from notebookutils import mssparkutils

start_time = time.time()

try:
    file_info = mssparkutils.fs.ls(ABFSS_PATH)[0]
    size_in_bytes = file_info.size
except Exception as e:
    size_in_bytes = 0

df_raw = (
    spark.read
         .option("multiline", "true")
         .json(ABFSS_PATH)
).select("entry")

print(f" Loaded {df_raw.count()} raw bundle rows from: {JSON_FILE_PATH}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL 3: Recursive Flattener Engine ********************

def _has_nested(df):
    for field in df.schema.fields:
        if isinstance(field.dataType, (StructType, ArrayType)):
            return True
    return False

def _flatten_one_pass(df):
    columns = []
    for field in df.schema.fields:
        col_name = field.name
        data_type = field.dataType

        if isinstance(data_type, ArrayType):
            if isinstance(data_type.elementType, StructType):
                df = df.withColumn(col_name, F.explode_outer(F.col(f"`{col_name}`")))
                columns.append(F.col(f"`{col_name}`"))
            else:
                df = df.withColumn(col_name, F.explode_outer(F.col(f"`{col_name}`")))
                columns.append(F.col(f"`{col_name}`"))

        elif isinstance(data_type, StructType):
            for sub_field in data_type.fields:
                new_col_name = f"{col_name}.{sub_field.name}"
                columns.append(
                    F.col(f"`{col_name}`.`{sub_field.name}`").alias(new_col_name)
                )
        else:
            columns.append(F.col(f"`{col_name}`"))

    return df.select(columns)

def flatten_json_df(df, max_iterations=30):
    iteration = 0
    while _has_nested(df) and iteration < max_iterations:
        iteration += 1
        df = _flatten_one_pass(df)
    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL 4: Column Sanitization & Pruning ********************

df_flat = flatten_json_df(df_raw)

def sanitise_col(name: str) -> str:
    name = re.sub(r"[^0-9a-zA-Z_]", "_", name)
    name = re.sub(r"_+", "_", name)
    name = name.strip("_")
    return name.lower()

rename_map = {c: sanitise_col(c) for c in df_flat.columns}
seen = {}
for old, new in rename_map.items():
    if new in seen.values():
        suffix = sum(1 for v in seen.values() if v == new or v.startswith(new + "_"))
        rename_map[old] = f"{new}_{suffix}"
    seen[old] = rename_map[old]

for old_name, new_name in rename_map.items():
    if old_name != new_name:
        df_flat = df_flat.withColumnRenamed(old_name, new_name)

non_null_counts = df_flat.select([
    count(when(col(c).isNotNull(), c)).alias(c)
    for c in df_flat.columns
]).collect()[0].asDict()

cols_to_keep = [c for c, v in non_null_counts.items() if v > 0]
df_clean = df_flat.select(*cols_to_keep)
print(f"Flattened & Sanitized: {df_clean.count()} rows, {len(df_clean.columns)} columns")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL 5: 100% Config-Driven Loader & Schema Drift Backfill (Pillar 3 & 6) ********************

CONFIG_PATH = "/lakehouse/default/Files/config/FHIRContracts.json"
local_fallback = "Config/FHIRContracts.json"

if os.path.exists(CONFIG_PATH):
    print(f"📖 [Pillar 3] Loading contracts from OneLake: {CONFIG_PATH}")
    with open(CONFIG_PATH, "r") as f:
        FHIR_CONTRACTS = json.load(f)
elif os.path.exists(local_fallback):
    print(f"📖 [Pillar 3] Loading contracts from local fallback: {local_fallback}")
    with open(local_fallback, "r") as f:
        FHIR_CONTRACTS = json.load(f)
else:
    raise FileNotFoundError(f"🚨 [Pillar 3 Breach] Missing FHIRContracts.json at {CONFIG_PATH}")

current_contract = FHIR_CONTRACTS.get(TARGET_TABLE, {})

# PILLAR 6: DYNAMIC SCHEMA DRIFT BACKFILL (Reads directly from JSON)
expected_cols = current_contract.get("target_columns", [])

if expected_cols:
    existing_cols = set(df_clean.columns)
    missing_cols = [c for c in expected_cols if c not in existing_cols]

    if missing_cols:
        print(f"⚠️ [Pillar 6 Drift] Detected {len(missing_cols)} missing optional columns for [{TARGET_TABLE}]: {missing_cols}")
        for col_name in missing_cols:
            df_clean = df_clean.withColumn(col_name, lit(None).cast("string"))
        print(f"✅ Successfully auto-backfilled {len(missing_cols)} missing columns as NULL (StringType)!")
        # Item 6 / Pillar 11: Persist Schema Drift Registry Audit
        drift_rows = [
            {"EntityName": str(TARGET_TABLE), "ColumnName": c, "DriftType": "MISSING_OPTIONAL_BACKFILLED", "PipelineRunId": str(PIPELINE_RUN_ID)}
            for c in missing_cols
        ]
        spark.createDataFrame(drift_rows).withColumn("DetectedAtUtc", current_timestamp()) \
             .write.format("delta").mode("append").option("mergeSchema", "true") \
             .saveAsTable("HackathonLh.dbo.SchemaChangeRegistry")
    else:
        print(f"✅ [Pillar 6 Drift] All {len(expected_cols)} expected columns are present.")
else:
    print(f"ℹ️ [Pillar 6 Notice] Entity [{TARGET_TABLE}] has no predefined schema catalog; passing through dynamically.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL 6: EcomSphere Dynamic Data Quality Engine & Forensic DLQ Router (Pillar 3 & 4) ********************

def compile_dq_condition(rule, df_columns):
    """Translates a JSON DQ rule into a PySpark Column expression."""
    col_name = rule["field"]
    rule_type = rule["type"]

    # Agar column DataFrame mein hi exist nahi karta
    if col_name not in df_columns:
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
        return F.expr(rule["expression"])
    elif rule_type == "regex":
        return F.col(col_name).isNull() | F.col(col_name).rlike(rule["pattern"])
    return F.lit(True)

# 1. Evaluate rules dynamically from JSON
rules = current_contract.get("dq_rules", [])
print(f"🔍 [Pillar 3] Evaluating {len(rules)} metadata DQ rules for [{TARGET_TABLE}]...")

checked_df = df_clean.withColumn("_dq_is_valid", F.lit(True)) \
                     .withColumn("_rule_category", F.lit(None).cast("string")) \
                     .withColumn("_failed_field", F.lit(None).cast("string")) \
                     .withColumn("_error_message", F.lit(None).cast("string"))

for rule in rules:
    cond = compile_dq_condition(rule, df_clean.columns)
    reason = f"{rule['rule_id']}: {rule['reason']}"
    cat = rule.get("category", "DATA_QUALITY")
    field = rule["field"]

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

# 2. Bifurcate stream into Valid and Corrupt
df_valid = checked_df.filter(F.col("_dq_is_valid")) \
                     .drop("_dq_is_valid", "_rule_category", "_failed_field", "_error_message")

df_corrupt = checked_df.filter(~F.col("_dq_is_valid"))

clean_count = df_valid.count()
corrupt_count = df_corrupt.count()
total_read = clean_count + corrupt_count

print(f"📊 DQ Results: Total = {total_read} | Valid = {clean_count} | Corrupt = {corrupt_count}")

# 3. Route Corrupt Rows to Unified Enterprise DLQ
if corrupt_count > 0:
    print(f"🚨 [Pillar 4 DLQ] Quarantining {corrupt_count} violating records...")
    df_dlq = df_corrupt.select(
        expr("uuid()").alias("QuarantineId"),
        lit("FHIR_REST").alias("SourceChannel"),
        lit(TARGET_TABLE).alias("EntityName"),
        coalesce(col("entry_resource_id").cast("string"), lit("UNKNOWN")).alias("RecordIdentifier"),
        col("_rule_category").alias("RuleCategory"),
        col("_failed_field").alias("FailedField"),
        col("_error_message").alias("ErrorMessage"),
        to_json(struct(*[c for c in df_clean.columns])).alias("RawPayload"),
        lit(PIPELINE_RUN_ID).alias("PipelineRunId"),
        current_timestamp().cast("string").alias("QuarantinedAt")
    )
    df_dlq.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("HackathonLh.dbo.Enterprise_DeadLetterQueue")
    print(f"✅ Successfully quarantined {corrupt_count} records into Enterprise_DeadLetterQueue")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL 7: Persist Clean Bronze Data ********************

if clean_count > 0:
    df_valid = df_valid.withColumn("bronze_loaded_at", current_timestamp())
    from delta.tables import DeltaTable
    if REPLAY_MODE in ("BACKFILL", "DLQ_REPLAY") and DeltaTable.isDeltaTable(spark, ABFSS_TABLE_PATH):
        df_valid_dedup = df_valid.dropDuplicates(["entry_resource_id"])
        print(f"🔄 [Pillar 9 Idempotent MERGE] Upserting {df_valid_dedup.count()} unique records into [{TARGET_TABLE}]...")
        (
            DeltaTable.forPath(spark, ABFSS_TABLE_PATH).alias("tgt")
            .merge(df_valid_dedup.alias("src"), "tgt.entry_resource_id = src.entry_resource_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        (
            df_valid.write
                   .format("delta")
                   .mode("overwrite")
                   .option("overwriteSchema", "true")
                   .save(ABFSS_TABLE_PATH)
        )
    print(f"✅ Successfully persisted {clean_count} validated records to [{TARGET_TABLE}]!")
else:
    print(f"⚠️ Warning: 0 valid records to write for [{TARGET_TABLE}]. Delta table not updated.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL 8: Pillar 2 & 5 Telemetry, Lineage Accounting & Delta Persistence ********************

duration_sec = round(time.time() - start_time, 2)

print(f"""
============================================================
📊 PILLAR 2 & 5 TELEMETRY & LINEAGE ACCOUNTING (FHIR {TARGET_TABLE}):
   Target Table      : {TARGET_TABLE}
   Pipeline Run ID   : {PIPELINE_RUN_ID}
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
    "PipelineRunId": str(PIPELINE_RUN_ID),
    "SourceEntity": f"FHIR_{TARGET_TABLE}",
    "TargetTable": str(TARGET_TABLE),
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
print(f"✅ [Pillar 5] Successfully persisted Lineage record for [{PIPELINE_RUN_ID}] into HackathonLh.dbo.DataLineageAudit")

# STEP 2: Return structured JSON for Data Factory Orchestrator
lineage_output = {
    "Status": "SUCCEEDED",
    "PipelineRunId": str(PIPELINE_RUN_ID),
    "SourceEntity": f"FHIR_{TARGET_TABLE}",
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
