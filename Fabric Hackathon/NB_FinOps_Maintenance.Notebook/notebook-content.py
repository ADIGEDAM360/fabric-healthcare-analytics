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

pipeline_run_id       = "MANUAL_FINOPS"
vacuum_retain_hours   = 168     # Pillar 11: 7 days safe Delta time-travel retention
run_vacuum            = True
audit_table           = "HackathonLh.dbo.FinOpsMaintenanceAudit"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL 1: Delta OPTIMIZE, Z-ORDER & VACUUM FinOps Engine (Pillar 11) ********************

import json
import time
from datetime import datetime, timezone
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType

# Metadata-driven table optimization & Z-ORDER targets
DELTA_MAINTENANCE_TARGETS = [
    {"name": "Patient",                    "zorder": "entry_resource_id"},
    {"name": "Claim",                      "zorder": "entry_resource_id"},
    {"name": "Coverage",                   "zorder": "entry_resource_id"},
    {"name": "Organization",               "zorder": "entry_resource_id"},
    {"name": "stg_erp_invoices",           "zorder": "InvoiceId"},
    {"name": "Bronze_LabDiagnostics",      "zorder": "PatientID"},
    {"name": "Enterprise_DeadLetterQueue", "zorder": "SourceChannel, PipelineRunId"},
    {"name": "DataLineageAudit",           "zorder": "PipelineRunId"},
]

def resolve_delta_target(short_name: str):
    """Finds the registered Delta table or path-based Tables/<name> Delta folder."""
    from delta.tables import DeltaTable
    for candidate in (f"HackathonLh.dbo.{short_name}", f"HackathonLh.{short_name}", short_name):
        if spark.catalog.tableExists(candidate):
            return candidate
    rel_path = f"Tables/{short_name}"
    if DeltaTable.isDeltaTable(spark, rel_path):
        return f"delta.`{rel_path}`"
    return None

def get_delta_file_stats(table_name: str):
    """Returns (num_files, size_bytes) using DESCRIBE DETAIL."""
    detail = spark.sql(f"DESCRIBE DETAIL {table_name}").first()
    return int(detail["numFiles"]), int(detail["sizeInBytes"])

audit_rows = []
print(f"🚀 [Pillar 11 FinOps] Starting Delta OPTIMIZE / Z-ORDER / VACUUM (Retain: {vacuum_retain_hours}h)...")

for spec in DELTA_MAINTENANCE_TARGETS:
    tbl = resolve_delta_target(spec["name"])
    zorder_col = spec["zorder"]
    start_ts = time.time()

    if not tbl:
        print(f"⏭️ Skipping {spec['name']} (table not found in HackathonLh)")
        continue

    try:
        files_before, bytes_before = get_delta_file_stats(tbl)

        print(f"⚙️ OPTIMIZE {tbl} ZORDER BY ({zorder_col})...")
        spark.sql(f"OPTIMIZE {tbl} ZORDER BY ({zorder_col})")

        if run_vacuum:
            spark.sql(f"VACUUM {tbl} RETAIN {int(vacuum_retain_hours)} HOURS")

        files_after, bytes_after = get_delta_file_stats(tbl)
        dur = round(time.time() - start_ts, 2)
        size_mb_after = round(bytes_after / (1024 * 1024), 4)

        print(f"   ✅ {tbl}: Files {files_before} -> {files_after} | Size {size_mb_after} MB | {dur}s")
        audit_rows.append({
            "PipelineRunId": str(pipeline_run_id),
            "TableName": tbl,
            "ZOrderColumns": zorder_col,
            "FilesBefore": files_before,
            "FilesAfter": files_after,
            "SizeMbAfter": float(size_mb_after),
            "VacuumRetainHours": int(vacuum_retain_hours) if run_vacuum else 0,
            "DurationSeconds": float(dur),
            "Status": "SUCCEEDED",
            "MaintainedAtUtc": datetime.now(timezone.utc)
        })
    except Exception as e:
        dur = round(time.time() - start_ts, 2)
        print(f"   ⚠️ {tbl} maintenance error: {e}")
        audit_rows.append({
            "PipelineRunId": str(pipeline_run_id),
            "TableName": tbl,
            "ZOrderColumns": zorder_col,
            "FilesBefore": -1,
            "FilesAfter": -1,
            "SizeMbAfter": 0.0,
            "VacuumRetainHours": int(vacuum_retain_hours) if run_vacuum else 0,
            "DurationSeconds": float(dur),
            "Status": f"FAILED: {str(e)[:120]}",
            "MaintainedAtUtc": datetime.now(timezone.utc)
        })

if audit_rows:
    schema = StructType([
        StructField("PipelineRunId", StringType(), False),
        StructField("TableName", StringType(), False),
        StructField("ZOrderColumns", StringType(), False),
        StructField("FilesBefore", IntegerType(), False),
        StructField("FilesAfter", IntegerType(), False),
        StructField("SizeMbAfter", DoubleType(), False),
        StructField("VacuumRetainHours", IntegerType(), False),
        StructField("DurationSeconds", DoubleType(), False),
        StructField("Status", StringType(), False),
        StructField("MaintainedAtUtc", TimestampType(), False),
    ])
    df_audit = spark.createDataFrame(audit_rows, schema=schema)
    df_audit.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(audit_table)
    print(f"📊 [Pillar 11 FinOps] Saved {len(audit_rows)} maintenance telemetry rows to {audit_table}")

summary = {
    "Status": "SUCCEEDED",
    "TablesMaintained": len([r for r in audit_rows if r["Status"] == "SUCCEEDED"]),
    "TablesFailed": len([r for r in audit_rows if r["Status"] != "SUCCEEDED"]),
    "AuditTable": audit_table
}
try:
    from notebookutils import mssparkutils
    mssparkutils.notebook.exit(json.dumps(summary))
except Exception:
    pass
