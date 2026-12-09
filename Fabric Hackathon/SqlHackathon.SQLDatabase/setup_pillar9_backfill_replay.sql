-- ============================================================================
-- PILLAR 9: Cold Reprocessing (Backfill) & DLQ Replay Control Plane
-- Target Database: SqlHackathon
-- ============================================================================

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'Log')
BEGIN
    EXEC('CREATE SCHEMA [Log]');
END
GO

IF OBJECT_ID('[Log].[BackfillReplayAudit]', 'U') IS NULL
BEGIN
    CREATE TABLE [Log].[BackfillReplayAudit] (
        ReplayId          INT IDENTITY(1,1) PRIMARY KEY,
        SourceSystem      VARCHAR(50)   NOT NULL,   -- 'LAB_CSV', 'ERP_INVOICES', 'FHIR_API'
        RunType           VARCHAR(20)   NOT NULL,   -- 'BACKFILL' or 'DLQ_REPLAY'
        StartDate         DATE          NULL,       -- Required for BACKFILL
        EndDate           DATE          NULL,       -- Required for BACKFILL
        TargetPipelineRunId VARCHAR(100) NULL,      -- Optional: specific failed run to replay
        Status            VARCHAR(20)   NOT NULL DEFAULT 'PENDING', -- PENDING, RUNNING, SUCCEEDED, FAILED
        RowsReprocessed   INT           NOT NULL DEFAULT 0,
        TriggeredBy       VARCHAR(100)  NOT NULL DEFAULT SUSER_SNAME(),
        TriggeredAt       DATETIME2     NOT NULL DEFAULT SYSUTCDATETIME(),
        CompletedAt       DATETIME2     NULL,
        Notes             VARCHAR(500)  NULL
    );
END
GO

CREATE OR ALTER PROCEDURE [Log].[sp_TriggerBackfillReplay]
    @SourceSystem        VARCHAR(50),
    @RunType             VARCHAR(20),          -- 'BACKFILL' or 'DLQ_REPLAY'
    @StartDate           DATE = NULL,
    @EndDate             DATE = NULL,
    @TargetPipelineRunId VARCHAR(100) = NULL,
    @Notes               VARCHAR(500) = NULL
AS
BEGIN
    SET NOCOUNT ON;

    IF @RunType NOT IN ('BACKFILL', 'DLQ_REPLAY')
    BEGIN
        THROW 50001, 'Invalid @RunType. Allowed values: BACKFILL, DLQ_REPLAY.', 1;
    END

    IF @RunType = 'BACKFILL' AND (@StartDate IS NULL OR @EndDate IS NULL OR @StartDate > @EndDate)
    BEGIN
        THROW 50002, 'BACKFILL requires valid @StartDate <= @EndDate.', 1;
    END

    INSERT INTO [Log].[BackfillReplayAudit] (
        SourceSystem, RunType, StartDate, EndDate, TargetPipelineRunId, Status, Notes
    )
    VALUES (
        @SourceSystem, @RunType, @StartDate, @EndDate, @TargetPipelineRunId, 'RUNNING', @Notes
    );

    SELECT SCOPE_IDENTITY() AS ReplayId,
           @SourceSystem    AS SourceSystem,
           @RunType         AS RunType,
           @StartDate       AS StartDate,
           @EndDate         AS EndDate,
           @TargetPipelineRunId AS TargetPipelineRunId;
END
GO
