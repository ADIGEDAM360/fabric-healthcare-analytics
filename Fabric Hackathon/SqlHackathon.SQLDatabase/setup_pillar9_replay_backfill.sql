-- ============================================================================
-- Pillar 9: Cold Reprocessing (Backfill) & DLQ Replay Engine
-- Target: SqlHackathon.SQLDatabase
-- ============================================================================

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'Config')
    EXEC('CREATE SCHEMA [Config]');
GO

IF OBJECT_ID('[Config].[ReplayQueue]', 'U') IS NULL
BEGIN
    CREATE TABLE [Config].[ReplayQueue] (
        [ReplayId]      BIGINT IDENTITY(1,1) PRIMARY KEY,
        [SourceSystem]  NVARCHAR(50)  NOT NULL, -- 'LAB_CSV', 'ERP_INVOICES', 'FHIR_API'
        [ReplayMode]    NVARCHAR(20)  NOT NULL, -- 'BACKFILL' or 'DLQ_REPLAY'
        [StartDate]     DATE          NULL,
        [EndDate]       DATE          NULL,
        [Status]        NVARCHAR(20)  NOT NULL DEFAULT 'PENDING',
        [RowsReplayed]  INT           NULL,
        [RequestedBy]   NVARCHAR(100) NOT NULL DEFAULT SYSTEM_USER,
        [CreatedAt]     DATETIME2     NOT NULL DEFAULT SYSUTCDATETIME(),
        [CompletedAt]   DATETIME2     NULL,
        CONSTRAINT CK_ReplayQueue_Mode CHECK ([ReplayMode] IN ('BACKFILL', 'DLQ_REPLAY')),
        CONSTRAINT CK_ReplayQueue_Status CHECK ([Status] IN ('PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED'))
    );
END
GO

CREATE OR ALTER PROCEDURE [Log].[sp_TriggerBackfillReplay]
    @SourceSystem NVARCHAR(50),
    @ReplayMode   NVARCHAR(20),
    @StartDate    DATE = NULL,
    @EndDate      DATE = NULL,
    @RequestedBy  NVARCHAR(100) = NULL
AS
BEGIN
    SET NOCOUNT ON;

    IF @ReplayMode = 'BACKFILL' AND (@StartDate IS NULL OR @EndDate IS NULL OR @StartDate > @EndDate)
    BEGIN
        THROW 50001, 'BACKFILL mode requires valid @StartDate <= @EndDate.', 1;
    END

    INSERT INTO [Config].[ReplayQueue] ([SourceSystem], [ReplayMode], [StartDate], [EndDate], [RequestedBy])
    VALUES (@SourceSystem, @ReplayMode, @StartDate, @EndDate, COALESCE(@RequestedBy, SYSTEM_USER));

    SELECT SCOPE_IDENTITY() AS ReplayId, @SourceSystem AS SourceSystem, @ReplayMode AS ReplayMode, 'PENDING' AS Status;
END
GO
