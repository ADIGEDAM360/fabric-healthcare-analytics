# Fabric notebook source
# Pillar 9: Cold Reprocessing (Backfill) & DLQ Replay Engine

# Parameters (overridden by Fabric Pipeline / NotebookUtils)
REPLAY_MODE = "DLQ_REPLAY"       # "BACKFILL" or "DLQ_REPLAY"
SOURCE_SYSTEM = "LAB_CSV"        # "LAB_CSV" or "ERP_INVOICES"
BACKFILL_START_DATE = "2026-01-01"
BACKFILL_END_DATE = "2026-12-31"
PIPELINE_RUN_ID = "manual-replay-001"

from delta.tables import DeltaTable
from pyspark.sql import functions as F


def get_replay_config(source_system: str) -> dict:
    """Return source/target paths and business key for idempotent MERGE."""
    configs = {
        "LAB_CSV": {
            "bronze_table": "HackathonLh.dbo.Bronze_LabResults",
            "dlq_table": "HackathonLh.dbo.DLQ_LabResults",
            "silver_table": "HackathonLh.dbo.Silver_LabResults",
            "merge_key": "LabResultId",
            "date_col": "TestDate",
        },
        "ERP_INVOICES": {
            "bronze_table": "HackathonLh.dbo.Bronze_ERP_Invoices",
            "dlq_table": "HackathonLh.dbo.DLQ_ERP_Invoices",
            "silver_table": "HackathonLh.dbo.Silver_ERP_Invoices",
            "merge_key": "InvoiceId",
            "date_col": "InvoiceDate",
        },
    }
    if source_system not in configs:
        raise ValueError(f"Unsupported SOURCE_SYSTEM: {source_system}")
    return configs[source_system]


def run_idempotent_replay(spark, mode: str, source_system: str, start_date: str, end_date: str) -> int:
    """Reprocess historical Bronze partitions or fixed DLQ rows via Delta MERGE."""
    cfg = get_replay_config(source_system)

    if mode == "BACKFILL":
        source_df = (
            spark.table(cfg["bronze_table"])
            .filter((F.col(cfg["date_col"]) >= start_date) & (F.col(cfg["date_col"]) <= end_date))
        )
    elif mode == "DLQ_REPLAY":
        source_df = spark.table(cfg["dlq_table"]).filter(F.col("ReplayStatus") == "READY_FOR_REPLAY")
    else:
        raise ValueError(f"Unsupported REPLAY_MODE: {mode}")

    row_count = source_df.count()
    if row_count == 0:
        print(f"No rows to replay for {source_system} in {mode} mode.")
        return 0

    key = cfg["merge_key"]
    silver_delta = DeltaTable.forName(spark, cfg["silver_table"])
    (
        silver_delta.alias("tgt")
        .merge(source_df.alias("src"), f"tgt.{key} = src.{key}")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    print(f"Replayed {row_count} rows into {cfg['silver_table']} ({mode}).")
    return row_count


if __name__ == "__main__":
    replayed = run_idempotent_replay(spark, REPLAY_MODE, SOURCE_SYSTEM, BACKFILL_START_DATE, BACKFILL_END_DATE)
    mssparkutils.notebook.exit(f'{{"status": "SUCCEEDED", "mode": "{REPLAY_MODE}", "rows_replayed": {replayed}}}')
