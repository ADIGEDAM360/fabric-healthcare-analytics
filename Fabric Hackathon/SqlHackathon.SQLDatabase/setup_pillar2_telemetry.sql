-- ============================================================================
-- SCRIPT: setup_pillar2_telemetry.sql
-- PURPOSE: Pillar 2 - Granular Activity-Level Logging & Micro-Telemetry
-- DATABASE: SqlHackathon (Fabric SQL Database / Control Plane)
-- ============================================================================

-- Ensure Log schema exists
IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'Log')
BEGIN
    EXEC('CREATE SCHEMA [Log]');
END
GO

-- ============================================================================
-- STEP 1: CREATE [Log].[Execution_Activity] TABLE
-- Tracks fine-grained telemetry (Rows, Bytes, Duration, Throughput) per activity
-- ============================================================================
IF OBJECT_ID('[Log].[Execution_Activity]', 'U') IS NULL
BEGIN
    CREATE TABLE [Log].[Execution_Activity] (
        [ActivityLogId]     BIGINT IDENTITY(1, 1) NOT NULL,
        [PipelineRunId]     VARCHAR(100)          NOT NULL,
        [MasterRunId]       VARCHAR(100)          NULL,
        [PipelineNm]        VARCHAR(250)          NOT NULL,
        [ActivityName]      VARCHAR(200)          NOT NULL,
        [ActivityType]      VARCHAR(100)          NOT NULL,
        [ExecutionStatus]   VARCHAR(50)           NOT NULL,
        [RowsRead]          BIGINT                NULL,
        [RowsWritten]       BIGINT                NULL,
        [DataReadBytes]     BIGINT                NULL,
        [DataWrittenBytes]  BIGINT                NULL,
        [ThroughputKBps]    FLOAT                 NULL,
        [DurationSeconds]   INT                   NULL,
        [ActivityStartDt]   DATETIME2(3)          NULL,
        [ActivityEndDt]     DATETIME2(3)          NULL,
        [ErrorMessage]      VARCHAR(MAX)          NULL,
        [CreatedDate]       DATETIME2(3)          DEFAULT GETUTCDATE(),
        CONSTRAINT [PK_Execution_Activity] PRIMARY KEY CLUSTERED ([ActivityLogId] ASC)
    );

    CREATE NONCLUSTERED INDEX [IX_Execution_Activity_PipelineRunId]
        ON [Log].[Execution_Activity] ([PipelineRunId] ASC);

    CREATE NONCLUSTERED INDEX [IX_Execution_Activity_PipelineNm_Status]
        ON [Log].[Execution_Activity] ([PipelineNm] ASC, [ExecutionStatus] ASC);
END
GO

-- ============================================================================
-- STEP 2: CREATE OR ALTER PROCEDURE [Log].[sp_LogActivityExecution]
-- High-concurrency procedure using WITH (ROWLOCK) to eliminate page contention
-- ============================================================================
CREATE OR ALTER PROCEDURE [Log].[sp_LogActivityExecution]
    @PipelineRunId    VARCHAR(100),
    @MasterRunId      VARCHAR(100)  = NULL,
    @PipelineNm       VARCHAR(250),
    @ActivityName     VARCHAR(200),
    @ActivityType     VARCHAR(100),
    @ExecutionStatus  VARCHAR(50),
    @RowsRead         BIGINT        = NULL,
    @RowsWritten      BIGINT        = NULL,
    @DataReadBytes    BIGINT        = NULL,
    @DataWrittenBytes BIGINT        = NULL,
    @ThroughputKBps   FLOAT         = NULL,
    @DurationSeconds  INT           = NULL,
    @ActivityStartDt  DATETIME2(3)  = NULL,
    @ActivityEndDt    DATETIME2(3)  = NULL,
    @ErrorMessage     VARCHAR(MAX)  = NULL
AS
BEGIN
    SET NOCOUNT ON;

    -- High-concurrency append with explicit ROWLOCK hint
    INSERT INTO [Log].[Execution_Activity] WITH (ROWLOCK) (
        [PipelineRunId],
        [MasterRunId],
        [PipelineNm],
        [ActivityName],
        [ActivityType],
        [ExecutionStatus],
        [RowsRead],
        [RowsWritten],
        [DataReadBytes],
        [DataWrittenBytes],
        [ThroughputKBps],
        [DurationSeconds],
        [ActivityStartDt],
        [ActivityEndDt],
        [ErrorMessage]
    )
    VALUES (
        @PipelineRunId,
        @MasterRunId,
        @PipelineNm,
        @ActivityName,
        @ActivityType,
        @ExecutionStatus,
        @RowsRead,
        @RowsWritten,
        @DataReadBytes,
        @DataWrittenBytes,
        @ThroughputKBps,
        @DurationSeconds,
        @ActivityStartDt,
        @ActivityEndDt,
        @ErrorMessage
    );
END;
GO

-- ============================================================================
-- STEP 3: ANALYTICS & MONITORING VIEW [Log].[vw_ActivityPerformanceSummary]
-- Surfaces throughput, read-vs-write anomalies, and duration bottlenecks
-- ============================================================================
CREATE OR ALTER VIEW [Log].[vw_ActivityPerformanceSummary] AS
SELECT 
    ea.[PipelineNm],
    ea.[ActivityName],
    ea.[ActivityType],
    ea.[ExecutionStatus],
    ea.[RowsRead],
    ea.[RowsWritten],
    -- Detect silent record drop (RowsRead > RowsWritten)
    CASE 
        WHEN ea.[RowsRead] IS NOT NULL AND ea.[RowsWritten] IS NOT NULL 
             AND ea.[RowsRead] > ea.[RowsWritten] 
        THEN (ea.[RowsRead] - ea.[RowsWritten])
        ELSE 0 
    END AS [PotentialRowsDropped],
    ea.[DurationSeconds],
    -- Compute dynamic rows/sec throughput
    CASE 
        WHEN ISNULL(ea.[DurationSeconds], 0) > 0 AND ea.[RowsWritten] IS NOT NULL
        THEN ROUND(CAST(ea.[RowsWritten] AS FLOAT) / ea.[DurationSeconds], 2)
        ELSE 0 
    END AS [ComputedRowsPerSec],
    ea.[ThroughputKBps],
    ea.[PipelineRunId],
    ea.[MasterRunId],
    ea.[CreatedDate]
FROM [Log].[Execution_Activity] ea;
GO
