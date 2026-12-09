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

raw_folder = "Files/raw/labs/diagnostics/"
target_table = "HackathonLh.dbo.Bronze_LabDiagnostics"
dlq_table = "HackathonLh.dbo.Enterprise_DeadLetterQueue"
config_file_path = "Files/config/ClinicalReferenceRanges.json"
pipeline_run_id = "MANUAL_RUN"
replay_mode = "NONE"             # Pillar 9: "NONE", "BACKFILL", or "DLQ_REPLAY"
backfill_start_date = ""         # Pillar 9: YYYY-MM-DD (optional for BACKFILL)
backfill_end_date = ""           # Pillar 9: YYYY-MM-DD (optional for BACKFILL)
target_replay_run_id = ""        # Pillar 9: Optional PipelineRunId for DLQ_REPLAY

# CELL 1: Environment Setup ********************

try:
    import pydantic
    print(f"✅ Pydantic version {pydantic.__version__} is ready!")
except ImportError:
    print("Installing pydantic via %pip...")
    get_ipython().run_line_magic('pip', 'install pydantic')
    import pydantic

# CELL 2: Dynamic Clinical Engine & Unified DLQ Router ********************

import os
import json
import uuid
import time
from datetime import datetime
from typing import Optional, Dict, Any, List, Union
from pydantic import BaseModel, ConfigDict, model_validator, field_validator
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import current_timestamp, lit

# 1. 100% EXTERNALIZED CONFIG-DRIVEN LOADER (Pillar 3 & Pillar 6)
# Reads physiological bounds directly from external OneLake JSON configuration!
resolved_config_path = f"/lakehouse/default/{config_file_path}"
local_fallback_path = "Config/ClinicalReferenceRanges.json"

if os.path.exists(resolved_config_path):
    print(f"📖 [Pillar 3] Loading dynamic clinical rules from OneLake: {resolved_config_path}")
    with open(resolved_config_path, "r") as f:
        CLINICAL_CATALOG = json.load(f)
elif os.path.exists(local_fallback_path):
    print(f"📖 [Pillar 3] Loading dynamic clinical rules from local path: {local_fallback_path}")
    with open(local_fallback_path, "r") as f:
        CLINICAL_CATALOG = json.load(f)
else:
    raise FileNotFoundError(
        f"🚨 [Pillar 3 Contract Breach] Configuration file missing at: {resolved_config_path}! "
        "Cannot validate medical invariants without active ClinicalReferenceRanges.json."
    )

print(f"✅ Loaded {len(CLINICAL_CATALOG)} clinical reference rules: {list(CLINICAL_CATALOG.keys())}")

# 2. DYNAMIC CONTRACT MODEL (Zero Hardcoded Fields)
class DynamicLabDiagnosticRecord(BaseModel):
    model_config = ConfigDict(extra="allow")
    PatientID: Union[int, str]

    @field_validator("PatientID")
    @classmethod
    def validate_patient_id(cls, v: Any) -> Union[int, str]:
        if isinstance(v, bool) or v is None:
            raise ValueError("Missing mandatory PatientID")
        if isinstance(v, int):
            return v
        s = str(v).strip()
        if not s or s.lower() in ("none", "nan", "null"):
            raise ValueError("Missing mandatory PatientID")
        return int(s) if s.isdigit() else s

    @model_validator(mode="before")
    @classmethod
    def validate_biological_bounds(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        for test_name, bounds in CLINICAL_CATALOG.items():
            if test_name in data and data[test_name] is not None:
                val = data[test_name]
                try:
                    num_val = float(val)
                    if num_val < bounds["min"] or num_val > bounds["max"]:
                        raise ValueError(
                            f"Biological Bound Exceeded for '{test_name}': "
                            f"Value {num_val} is outside human limits [{bounds['min']}, {bounds['max']}] {bounds['unit']}"
                        )
                except ValueError as err:
                    raise err
        return data

# 3. ENTERPRISE LAB PROCESSOR WITH UNIFIED DLQ (Pillars 2, 4, 9)
class EnterpriseLabProcessor:
    def __init__(
        self,
        spark: SparkSession,
        raw_path: str,
        clean_table: str,
        dlq_table: str,
        pipeline_run_id: str,
        replay_mode: str = "NONE",
        backfill_start_date: str = "",
        backfill_end_date: str = "",
        target_replay_run_id: str = ""
    ):
        self.spark = spark
        self.raw_path = raw_path
        self.clean_table = clean_table
        self.dlq_table = dlq_table
        self.pipeline_run_id = pipeline_run_id
        self.replay_mode = replay_mode
        self.backfill_start_date = backfill_start_date
        self.backfill_end_date = backfill_end_date
        self.target_replay_run_id = target_replay_run_id
        self.start_time = time.time()

    def process_and_route(self):
        from pyspark.sql.functions import col

        if self.replay_mode == "DLQ_REPLAY":
            print(f"🔄 [Pillar 9 DLQ_REPLAY] Reading quarantined LAB_CSV records from {self.dlq_table}")
            df_dlq_src = self.spark.table(self.dlq_table).filter(col("SourceChannel") == "LAB_CSV")
            if self.target_replay_run_id:
                df_dlq_src = df_dlq_src.filter(col("PipelineRunId") == self.target_replay_run_id)
            rows = [json.loads(r["RawPayload"]) for r in df_dlq_src.select("RawPayload").collect() if r["RawPayload"]]
        else:
            print(f"📥 Reading raw CSVs from OneLake landing: {self.raw_path}")
            df_raw = self.spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(self.raw_path)
            if self.replay_mode == "BACKFILL" and self.backfill_start_date and self.backfill_end_date and "ResultDate" in df_raw.columns:
                print(f"🔄 [Pillar 9 BACKFILL] Filtering ResultDate between {self.backfill_start_date} and {self.backfill_end_date}")
                df_raw = df_raw.filter((col("ResultDate") >= self.backfill_start_date) & (col("ResultDate") <= self.backfill_end_date))
            rows = [r.asDict() for r in df_raw.collect()]

        total_rows_read = len(rows)

        valid_records = []
        quarantine_records = []

        for row in rows:
            try:
                validated = DynamicLabDiagnosticRecord(**row)
                valid_records.append(validated.model_dump())
            except Exception as e:
                err_msg = str(e)
                cat = "IDENTITY_CORRUPT" if "PatientID" in err_msg else "CLINICAL_SENSOR_ANOMALY"
                quarantine_records.append({
                    "QuarantineId": str(uuid.uuid4()),
                    "SourceChannel": "LAB_CSV",
                    "EntityName": "LabDiagnostics",
                    "RecordIdentifier": str(row.get("PatientID", "UNKNOWN")),
                    "RuleCategory": cat,
                    "FailedField": "DiagnosticTest",
                    "ErrorMessage": err_msg,
                    "RawPayload": json.dumps(row),
                    "PipelineRunId": self.pipeline_run_id,
                    "QuarantinedAt": datetime.utcnow().isoformat()
                })

        if valid_records:
            df_clean = self.spark.createDataFrame(valid_records).withColumn("bronze_loaded_at", current_timestamp())
            if self.replay_mode in ("BACKFILL", "DLQ_REPLAY") and self.spark.catalog.tableExists(self.clean_table):
                from delta.tables import DeltaTable
                df_clean_dedup = df_clean.dropDuplicates(["PatientID"])
                print(f"🔄 [Pillar 9 Idempotent MERGE] Upserting {df_clean_dedup.count()} unique PatientID rows into {self.clean_table}")
                (
                    DeltaTable.forName(self.spark, self.clean_table).alias("tgt")
                    .merge(
                        df_clean_dedup.alias("src"),
                        "tgt.PatientID = src.PatientID"
                    )
                    .whenMatchedUpdateAll()
                    .whenNotMatchedInsertAll()
                    .execute()
                )
            else:
                df_clean.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(self.clean_table)
            print(f"✅ Successfully persisted {len(valid_records)} validated rows to {self.clean_table}")

        if quarantine_records:
            df_dlq = self.spark.createDataFrame(quarantine_records)
            df_dlq.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(self.dlq_table)
            print(f"🚨 Successfully quarantined {len(quarantine_records)} rows into {self.dlq_table}")

        duration_sec = round(time.time() - self.start_time, 2)
        print(f"""
        ============================================================
        📊 PILLAR 2 & 5 TELEMETRY & LINEAGE ACCOUNTING:
           Total Rows Read:          {total_rows_read}
           Clean Rows Inserted:      {len(valid_records)}
           Quarantined (DLQ) Rows:   {len(quarantine_records)}
           Execution Duration:       {duration_sec}s
           Data Conservation:        {len(valid_records) + len(quarantine_records)} == {total_rows_read} (100% Conserved)
        ============================================================
        """)

        # STEP 1: Persist lineage record to Lakehouse Delta Table (Pillar 5)
        from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

        lineage_record = [{
            "PipelineRunId": str(self.pipeline_run_id),
            "SourceEntity": "Lab_Diagnostics",
            "TargetTable": str(self.clean_table),
            "RowsRead": int(total_rows_read),
            "RowsWritten": int(len(valid_records)),
            "QuarantineRows": int(len(quarantine_records)),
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

        df_lineage = self.spark.createDataFrame(lineage_record, schema=lineage_schema)
        (
            df_lineage.write
                      .format("delta")
                      .mode("append")
                      .option("mergeSchema", "true")
                      .saveAsTable("HackathonLh.dbo.DataLineageAudit")
        )
        print(f"✅ [Pillar 5] Successfully persisted Lineage record for [{self.pipeline_run_id}] into HackathonLh.dbo.DataLineageAudit")

        # STEP 2: Return structured JSON for Data Factory Orchestrator
        lineage_output = {
            "Status": "SUCCEEDED",
            "PipelineRunId": str(self.pipeline_run_id),
            "SourceEntity": "Lab_Diagnostics",
            "RowsRead": int(total_rows_read),
            "RowsWritten": int(len(valid_records)),
            "QuarantineRows": int(len(quarantine_records)),
            "IsConserved": bool((len(valid_records) + len(quarantine_records)) == total_rows_read),
            "DurationSeconds": duration_sec
        }

        try:
            from notebookutils import mssparkutils
            mssparkutils.notebook.exit(json.dumps(lineage_output))
        except Exception:
            try:
                import notebookutils
                notebookutils.notebook.exit(json.dumps(lineage_output))
            except Exception:
                pass

# 4. EXECUTE ENGINE (Pillar 9: Idempotent Backfill / DLQ Replay aware)
if replay_mode in ("BACKFILL", "DLQ_REPLAY"):
    print(f"🔄 [Pillar 9] Running in {replay_mode} mode | Window: {backfill_start_date}..{backfill_end_date} | TargetRun: {target_replay_run_id}")

processor = EnterpriseLabProcessor(
    spark=spark,
    raw_path=raw_folder,
    clean_table=target_table,
    dlq_table=dlq_table,
    pipeline_run_id=pipeline_run_id,
    replay_mode=replay_mode,
    backfill_start_date=backfill_start_date,
    backfill_end_date=backfill_end_date,
    target_replay_run_id=target_replay_run_id
)
processor.process_and_route()
