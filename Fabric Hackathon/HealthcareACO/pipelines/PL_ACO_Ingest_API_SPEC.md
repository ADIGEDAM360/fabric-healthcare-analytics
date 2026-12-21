# `PL_ACO_Ingest_API` — Metadata-Driven REST API Child Pipeline

> **Status:** Verified Green in Microsoft Fabric (`US-Healthcare-ACO-Platform` ➔ `ACOLh`)  
> **Protocol:** Scheduled Batch / Micro-Batch REST Polling (`CMS NPPES API v2.1` + `HAPI FHIR R4 ExplanationOfBenefit` & `Observation`)

---

## 1. Parameters & Variables
- **Parameter:** `ParentRunId` (`String`, default blank for standalone runs)
- **Variable:** `var_LogWarning` (`String`, holds caught audit warning without failing business ingestion)

---

## 2. Activity Flow & Verified Expressions

1. **`ACT_SP_PipelineStart`** (`SqlACO` ➔ `[Log].[sp_Pipeline_Start]`)
   - `PipelineName`: `@pipeline().Pipeline`
   - `PipelineRunId`: `@pipeline().RunId`
   - `ParentPipelineRunId`: `@if(empty(pipeline().parameters.ParentRunId), null, pipeline().parameters.ParentRunId)`
   - `TriggerType`: `@pipeline().TriggerType`
   - `WorkspaceId`: `@pipeline().DataFactory`
2. **`ACT_Lookup_ApiConfig`** (`SqlACO` Query, **`First row only = false`**)
   - Flattens `Config.ApiConfig` + pivoted `Config.ApiPagination` (`MaxRequestNumber = 1`, `AbsoluteUrl`) + ordered `STRING_AGG` `Config.ApiQueryParams` via `LEFT JOIN` so zero-param endpoints like `CMS_NPPES` are preserved.
3. **`ACT_ForEach_Api`** (`Sequential = true`, Items: `@activity('ACT_Lookup_ApiConfig').output.value`)
   - **`ACT_Copy_ApiToACOLh`** (`Retry = 2`, `60s`):
     - Dynamic Connection `@item().SourceConnectionId` (`REST`, Anonymous)
     - Dynamic `RelativeUrl`: `@if(empty(item()?.QueryString), item().RelativeUrl, concat(item().RelativeUrl, if(contains(item().RelativeUrl, '?'), '&', '?'), item().QueryString))`
     - Sink (`ACOLh` Lakehouse JSON): Folder `@item().DestinationPath`, File `@concat(pipeline().RunId, '_', item().ApiName, '.', item().FileFormat)`
   - **`ACT_SP_LogActivity`** (`On success`, `[Log].[sp_LogActivityExecution]`):
     - **Pattern 1 (`?.` Safe Navigation + `coalesce`)**: `REST -> JSON` copies emit `filesWritten` & `dataRead` instead of `rowsRead`/`rowsCopied`:
       - `RowsRead`: `@coalesce(activity('ACT_Copy_ApiToACOLh').output?.rowsRead, activity('ACT_Copy_ApiToACOLh').output?.filesWritten, 1)`
       - `RowsWritten`: `@coalesce(activity('ACT_Copy_ApiToACOLh').output?.rowsCopied, activity('ACT_Copy_ApiToACOLh').output?.filesWritten, 1)`
       - `DataReadBytes`: `@coalesce(activity('ACT_Copy_ApiToACOLh').output?.dataRead, 0)`
       - `DataWrittenBytes`: `@coalesce(activity('ACT_Copy_ApiToACOLh').output?.dataWritten, activity('ACT_Copy_ApiToACOLh').output?.dataRead, 0)`
       - `ThroughputKBps`: `@coalesce(activity('ACT_Copy_ApiToACOLh').output?.throughput, 0)`
       - `DurationSeconds`: `@coalesce(activity('ACT_Copy_ApiToACOLh').output?.copyDuration, 0)`
     - Optional `DateTime` params (`ActivityStartDt`, `ActivityEndDt`) omitted / `Treat as null` to prevent `.NET DateTime.MinValue` (`0001-01-01`) `SqlDateTime` overflow (`< 1753-01-01`).
   - **`ACT_Handle_LogWarning`** (`On failure` red arrow from `ACT_SP_LogActivity` ➔ **Pattern 2 Try-Catch**):
     - Sets `var_LogWarning` = `@concat('Audit SP failed for ', item().ApiName, ': ', coalesce(activity('ACT_SP_LogActivity')?.error?.message, 'unknown log error'))` so telemetry errors never halt clean business ingestion.
4. **`ACT_SP_PipelineEnd_Success`** / **`ACT_SP_PipelineEnd_Failed`** (`SqlACO` ➔ `[Log].[sp_Pipeline_End]`)
   - `EstimatedCostUsd` set to `Treat as null` (until dynamic FinOps CU session in Pillar 11).
