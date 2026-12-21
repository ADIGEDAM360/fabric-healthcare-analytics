-- ============================================================================
-- SCRIPT   : setup_aco_control_plane.sql
-- TARGET   : Microsoft Fabric SQL Database (SqlACO) in US-Healthcare-ACO-Platform
-- PURPOSE  : Deploys complete Metadata-Driven Control Plane (Pillars 1, 2, 4, 8, 9):
--              - [Config] tables & seed rows (REST_API, SQL_WATERMARK, BATCH_FILE)
--              - [Log] telemetry, DataLineageAudit, Enterprise_DeadLetterQueue
--              - [Log].[sp_EvaluateDataQualityCircuitBreaker] (Pillar 8)
--              - [Log].[sp_TriggerBackfillReplay] & complete SP (Pillar 9)
-- ============================================================================

-- ============================================================================
-- STEP 1: ENSURE CONTROL PLANE SCHEMAS
-- ============================================================================
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'Config') EXEC('CREATE SCHEMA [Config]');
GO
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'Log') EXEC('CREATE SCHEMA [Log]');
GO

-- ============================================================================
-- STEP 2: CONFIG TABLES
-- ============================================================================
IF OBJECT_ID('[Config].[SourceRegistry]', 'U') IS NULL
BEGIN
    CREATE TABLE [Config].[SourceRegistry] (
        [SourceId]            INT            IDENTITY(1, 1) NOT NULL PRIMARY KEY CLUSTERED,
        [SourceName]          VARCHAR(100)   NOT NULL,
        [SourceType]          VARCHAR(50)    NOT NULL, -- 'REST_API', 'SQL_WATERMARK', 'BATCH_FILE'
        [SourceEndpointOrSql] VARCHAR(MAX)   NOT NULL,
        [DestinationPath]     VARCHAR(255)   NOT NULL,
        [FileFormat]          VARCHAR(30)    NOT NULL, -- 'json', 'parquet', 'x12_edi', 'jsonl', 'hl7_v2'
        [WatermarkColumn]     VARCHAR(50)    NULL,
        [WatermarkValue]      VARCHAR(50)    NULL,
        [IsActive]            BIT            DEFAULT((1)) NOT NULL,
        [CreatedDate]         DATETIME2(7)   DEFAULT(GETUTCDATE()) NULL,
        [ModifiedDate]        DATETIME2(7)   DEFAULT(GETUTCDATE()) NULL
    );
END
GO

IF OBJECT_ID('[Config].[ApiConfig]', 'U') IS NULL
BEGIN
    CREATE TABLE [Config].[ApiConfig] (
        [ApiConfigId]             INT            IDENTITY(1, 1) NOT NULL PRIMARY KEY CLUSTERED,
        [ApiName]                 VARCHAR(200)   NOT NULL,
        [BaseUrl]                 VARCHAR(1000)  NOT NULL,
        [RelativeUrl]             VARCHAR(1000)  NULL,
        [HttpMethod]              VARCHAR(10)    DEFAULT('GET') NULL,
        [SourceConnectionId]      VARCHAR(200)   NOT NULL,
        [AuthType]                VARCHAR(50)    NULL,
        [DestinationConnectionId] VARCHAR(200)   NOT NULL,
        [DestinationLakehouse]    VARCHAR(200)   NOT NULL,
        [DestinationPath]         VARCHAR(1000)  NULL,
        [FileFormat]              VARCHAR(50)    DEFAULT('json') NULL,
        [IsActive]                BIT            DEFAULT((1)) NULL,
        [DestinationWorkspaceId]  VARCHAR(100)   NULL,
        [DestinationLakehouseId]  VARCHAR(100)   NULL,
        [CreatedDate]             DATETIME2(3)   DEFAULT(GETUTCDATE()) NULL,
        [ModifiedDate]            DATETIME2(3)   DEFAULT(GETUTCDATE()) NULL
    );
END
GO

IF OBJECT_ID('[Config].[ApiPagination]', 'U') IS NULL
BEGIN
    CREATE TABLE [Config].[ApiPagination] (
        [PaginationId]    INT            IDENTITY(1, 1) NOT NULL PRIMARY KEY CLUSTERED,
        [ApiConfigId]     INT            NOT NULL,
        [PaginationType]  VARCHAR(50)    NOT NULL,
        [PaginationValue] VARCHAR(1000)  NULL,
        [CreatedDate]     DATETIME2(3)   DEFAULT(GETUTCDATE()) NULL,
        CONSTRAINT [FK_ACO_ApiPagination_ApiConfig] FOREIGN KEY ([ApiConfigId])
            REFERENCES [Config].[ApiConfig]([ApiConfigId]) ON DELETE CASCADE
    );
END
GO

IF OBJECT_ID('[Config].[ApiQueryParams]', 'U') IS NULL
BEGIN
    CREATE TABLE [Config].[ApiQueryParams] (
        [QueryParamId]      INT            IDENTITY(1, 1) NOT NULL PRIMARY KEY CLUSTERED,
        [ApiConfigId]       INT            NOT NULL,
        [ParamName]         VARCHAR(200)   NOT NULL,
        [ParamValue]        VARCHAR(2000)  NULL,
        [IsDynamic]         BIT            DEFAULT((0)) NULL,
        [DynamicExpression] VARCHAR(2000)  NULL,
        [IsActive]          BIT            DEFAULT((1)) NULL,
        [SortOrder]         INT            DEFAULT((1)) NULL,
        CONSTRAINT [FK_ACO_ApiQueryParams_ApiConfig] FOREIGN KEY ([ApiConfigId])
            REFERENCES [Config].[ApiConfig]([ApiConfigId]) ON DELETE CASCADE
    );
END
GO

-- ============================================================================
-- STEP 3: LOGGING, LINEAGE, DLQ, CIRCUIT BREAKER & BACKFILL TABLES
-- ============================================================================
IF OBJECT_ID('[Log].[Execution_Pipeline]', 'U') IS NULL
BEGIN
    CREATE TABLE [Log].[Execution_Pipeline] (
        [PipelineExecutionId] BIGINT        IDENTITY(1, 1) NOT NULL PRIMARY KEY CLUSTERED,
        [PipelineName]        VARCHAR(100)  NOT NULL,
        [PipelineRunId]       VARCHAR(100)  NOT NULL,
        [ParentPipelineRunId] VARCHAR(100)  NULL,
        [TriggerType]         VARCHAR(50)   NOT NULL,
        [WorkspaceId]         VARCHAR(100)  NULL,
        [Status]              VARCHAR(30)   NOT NULL,
        [StartTimeUtc]        DATETIME2(7)  NOT NULL,
        [EndTimeUtc]          DATETIME2(7)  NULL,
        [DurationSeconds]     INT           NULL,
        [EstimatedCostUsd]    DECIMAL(8, 4) NULL,
        [ErrorMessage]        VARCHAR(MAX)  NULL
    );
    CREATE NONCLUSTERED INDEX [IX_ACO_ExecPipeline_RunId] ON [Log].[Execution_Pipeline]([PipelineRunId]);
END
GO

IF OBJECT_ID('[Log].[Execution_Activity]', 'U') IS NULL
BEGIN
    CREATE TABLE [Log].[Execution_Activity] (
        [ActivityLogId]     BIGINT        IDENTITY(1, 1) NOT NULL PRIMARY KEY CLUSTERED,
        [PipelineRunId]     VARCHAR(100)  NOT NULL,
        [MasterRunId]       VARCHAR(100)  NULL,
        [PipelineNm]        VARCHAR(250)  NOT NULL,
        [ActivityName]      VARCHAR(200)  NOT NULL,
        [ActivityType]      VARCHAR(100)  NOT NULL,
        [ExecutionStatus]   VARCHAR(50)   NOT NULL,
        [RowsRead]          BIGINT        NULL,
        [RowsWritten]       BIGINT        NULL,
        [DataReadBytes]     BIGINT        NULL,
        [DataWrittenBytes]  BIGINT        NULL,
        [ThroughputKBps]    FLOAT         NULL,
        [DurationSeconds]   INT           NULL,
        [ActivityStartDt]   DATETIME2(3)  NULL,
        [ActivityEndDt]     DATETIME2(3)  NULL,
        [ErrorMessage]      VARCHAR(MAX)  NULL,
        [CreatedDate]       DATETIME2(3)  DEFAULT(GETUTCDATE())
    );
    CREATE NONCLUSTERED INDEX [IX_ACO_ExecActivity_RunId] ON [Log].[Execution_Activity]([PipelineRunId]);
END
GO

IF OBJECT_ID('[Log].[DataLineageAudit]', 'U') IS NULL
BEGIN
    CREATE TABLE [Log].[DataLineageAudit] (
        [LineageId]         INT           IDENTITY(1, 1) NOT NULL PRIMARY KEY CLUSTERED,
        [PipelineRunId]     VARCHAR(100)  NOT NULL,
        [SourceEntity]      VARCHAR(100)  NOT NULL,
        [TargetTable]       VARCHAR(100)  NOT NULL,
        [RowsRead]          INT           NOT NULL,
        [RowsWritten]       INT           NOT NULL,
        [QuarantineRows]    INT           DEFAULT((0)) NULL,
        [AuditTimestampUtc] DATETIME2(7)  DEFAULT(GETUTCDATE()) NULL
    );
END
GO

IF OBJECT_ID('[Log].[Enterprise_DeadLetterQueue]', 'U') IS NULL
BEGIN
    CREATE TABLE [Log].[Enterprise_DeadLetterQueue] (
        [QuarantineId]     VARCHAR(64)   NOT NULL PRIMARY KEY CLUSTERED,
        [SourceChannel]    VARCHAR(50)   NOT NULL, -- 'X12_837', 'OLTP_834', 'OLTP_835', 'NCPDP_RX', 'HL7_LAB', 'FHIR_API'
        [EntityName]       VARCHAR(100)  NOT NULL,
        [RecordIdentifier] VARCHAR(200)  NULL,
        [RuleCategory]     VARCHAR(50)   NOT NULL,
        [FailedField]      VARCHAR(100)  NULL,
        [ErrorMessage]     VARCHAR(MAX)  NOT NULL,
        [RawPayload]       VARCHAR(MAX)  NOT NULL,
        [PipelineRunId]    VARCHAR(100)  NOT NULL,
        [QuarantinedAt]    DATETIME2(3)  DEFAULT(GETUTCDATE())
    );
    CREATE NONCLUSTERED INDEX [IX_ACO_DLQ_Channel_Cat] ON [Log].[Enterprise_DeadLetterQueue]([SourceChannel], [RuleCategory]);
    CREATE NONCLUSTERED INDEX [IX_ACO_DLQ_RunId] ON [Log].[Enterprise_DeadLetterQueue]([PipelineRunId]);
END
GO

IF OBJECT_ID('[Log].[CircuitBreakerAudit]', 'U') IS NULL
BEGIN
    CREATE TABLE [Log].[CircuitBreakerAudit] (
        [AuditId]              BIGINT        IDENTITY(1, 1) NOT NULL PRIMARY KEY CLUSTERED,
        [PipelineRunId]        VARCHAR(100)  NOT NULL,
        [CircuitStatus]        VARCHAR(50)   NOT NULL, -- 'PASSED', 'TRIPPED'
        [IsSafe]               BIT           NOT NULL,
        [TotalRowsRead]        BIGINT        NOT NULL,
        [TotalQuarantineRows]  BIGINT        NOT NULL,
        [DefectRatio]          FLOAT         NOT NULL,
        [MaxAllowedDlqRatio]   FLOAT         NOT NULL,
        [BreachReason]         VARCHAR(250)  NOT NULL,
        [EvaluatedAtUtc]       DATETIME2(3)  DEFAULT(GETUTCDATE())
    );
END
GO

IF OBJECT_ID('[Log].[BackfillReplayAudit]', 'U') IS NULL
BEGIN
    CREATE TABLE [Log].[BackfillReplayAudit] (
        [ReplayId]            INT           IDENTITY(1, 1) NOT NULL PRIMARY KEY CLUSTERED,
        [SourceSystem]        VARCHAR(50)   NOT NULL,
        [RunType]             VARCHAR(20)   NOT NULL, -- 'BACKFILL', 'DLQ_REPLAY'
        [StartDate]           DATE          NULL,
        [EndDate]             DATE          NULL,
        [TargetPipelineRunId] VARCHAR(100)  NULL,
        [Status]              VARCHAR(20)   NOT NULL DEFAULT('PENDING'),
        [RowsReprocessed]     INT           NOT NULL DEFAULT((0)),
        [TriggeredBy]         VARCHAR(100)  NOT NULL DEFAULT(SUSER_SNAME()),
        [TriggeredAt]         DATETIME2(3)  NOT NULL DEFAULT(SYSUTCDATETIME()),
        [CompletedAt]         DATETIME2(3)  NULL,
        [Notes]               VARCHAR(500)  NULL
    );
END
GO

-- ============================================================================
-- STEP 4: STORED PROCEDURES & GOVERNANCE VIEWS
-- ============================================================================
CREATE OR ALTER PROCEDURE [Config].[UpdateSourceWatermark]
    @SourceName        VARCHAR(100),
    @NewWatermarkValue VARCHAR(50)
AS
BEGIN
    SET NOCOUNT ON;
    IF @NewWatermarkValue IS NOT NULL AND LTRIM(RTRIM(@NewWatermarkValue)) <> ''
    BEGIN
        UPDATE [Config].[SourceRegistry]
        SET [WatermarkValue] = @NewWatermarkValue,
            [ModifiedDate]   = GETUTCDATE()
        WHERE [SourceName] = @SourceName;
    END;
END;
GO

CREATE OR ALTER PROCEDURE [Log].[sp_Pipeline_Start]
    @PipelineName        VARCHAR(100),
    @PipelineRunId       VARCHAR(100),
    @ParentPipelineRunId VARCHAR(100) = NULL,
    @TriggerType         VARCHAR(50)  = 'Manual',
    @WorkspaceId         VARCHAR(100) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    INSERT INTO [Log].[Execution_Pipeline] (
        [PipelineName], [PipelineRunId], [ParentPipelineRunId], [TriggerType], [WorkspaceId], [Status], [StartTimeUtc]
    )
    VALUES (
        @PipelineName, @PipelineRunId, @ParentPipelineRunId, @TriggerType, @WorkspaceId, 'RUNNING', GETUTCDATE()
    );
END;
GO

CREATE OR ALTER PROCEDURE [Log].[sp_Pipeline_End]
    @PipelineRunId    VARCHAR(100),
    @Status           VARCHAR(30),
    @ErrorMessage     VARCHAR(MAX) = NULL,
    @EstimatedCostUsd DECIMAL(8, 4) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @NowUtc DATETIME2(7) = GETUTCDATE();
    UPDATE [Log].[Execution_Pipeline]
    SET [EndTimeUtc]       = @NowUtc,
        [DurationSeconds]  = DATEDIFF(SECOND, [StartTimeUtc], @NowUtc),
        [Status]           = @Status,
        [ErrorMessage]     = @ErrorMessage,
        [EstimatedCostUsd] = @EstimatedCostUsd
    WHERE [PipelineRunId]  = @PipelineRunId;
END;
GO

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
    INSERT INTO [Log].[Execution_Activity] WITH (ROWLOCK) (
        [PipelineRunId], [MasterRunId], [PipelineNm], [ActivityName], [ActivityType],
        [ExecutionStatus], [RowsRead], [RowsWritten], [DataReadBytes], [DataWrittenBytes],
        [ThroughputKBps], [DurationSeconds], [ActivityStartDt], [ActivityEndDt], [ErrorMessage]
    )
    VALUES (
        @PipelineRunId, @MasterRunId, @PipelineNm, @ActivityName, @ActivityType,
        @ExecutionStatus, @RowsRead, @RowsWritten, @DataReadBytes, @DataWrittenBytes,
        @ThroughputKBps, @DurationSeconds, @ActivityStartDt, @ActivityEndDt, @ErrorMessage
    );
END;
GO

CREATE OR ALTER PROCEDURE [Log].[InsertDataLineageAudit]
    @PipelineRunId  VARCHAR(100),
    @SourceEntity   VARCHAR(100),
    @TargetTable    VARCHAR(100),
    @RowsRead       INT,
    @RowsWritten    INT,
    @QuarantineRows INT = 0
AS
BEGIN
    SET NOCOUNT ON;
    INSERT INTO [Log].[DataLineageAudit] (
        [PipelineRunId], [SourceEntity], [TargetTable], [RowsRead], [RowsWritten], [QuarantineRows]
    )
    VALUES (
        @PipelineRunId, @SourceEntity, @TargetTable, @RowsRead, @RowsWritten, @QuarantineRows
    );
END;
GO

CREATE OR ALTER PROCEDURE [Log].[sp_InsertQuarantineRecord]
    @QuarantineId     VARCHAR(64),
    @SourceChannel    VARCHAR(50),
    @EntityName       VARCHAR(100),
    @RecordIdentifier VARCHAR(200) = NULL,
    @RuleCategory     VARCHAR(50),
    @FailedField      VARCHAR(100) = NULL,
    @ErrorMessage     VARCHAR(MAX),
    @RawPayload       VARCHAR(MAX),
    @PipelineRunId    VARCHAR(100)
AS
BEGIN
    SET NOCOUNT ON;
    MERGE [Log].[Enterprise_DeadLetterQueue] AS tgt
    USING (SELECT @QuarantineId AS [QuarantineId]) AS src
    ON tgt.[QuarantineId] = src.[QuarantineId]
    WHEN NOT MATCHED THEN
        INSERT (
            [QuarantineId], [SourceChannel], [EntityName], [RecordIdentifier],
            [RuleCategory], [FailedField], [ErrorMessage], [RawPayload], [PipelineRunId], [QuarantinedAt]
        )
        VALUES (
            @QuarantineId, @SourceChannel, @EntityName, @RecordIdentifier,
            @RuleCategory, @FailedField, @ErrorMessage, @RawPayload, @PipelineRunId, GETUTCDATE()
        );
END;
GO

CREATE OR ALTER PROCEDURE [Log].[sp_EvaluateDataQualityCircuitBreaker]
    @PipelineRunId      VARCHAR(100),
    @MaxAllowedDlqRatio FLOAT = 0.05,
    @MinBatchSize       INT   = 20
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @TotalRowsRead       BIGINT = 0;
    DECLARE @TotalQuarantineRows BIGINT = 0;
    DECLARE @DefectRatio         FLOAT  = 0.0;
    DECLARE @IsSafe              BIT    = 1;
    DECLARE @CircuitStatus       VARCHAR(50)  = 'PASSED';
    DECLARE @BreachReason        VARCHAR(250) = 'NORMAL: Ingestion defect ratio within acceptable threshold';

    SELECT @TotalRowsRead = ISNULL(SUM([RowsRead]), 0)
    FROM [Log].[DataLineageAudit]
    WHERE [PipelineRunId] = @PipelineRunId;

    SELECT @TotalQuarantineRows = COUNT(*)
    FROM [Log].[Enterprise_DeadLetterQueue]
    WHERE [PipelineRunId] = @PipelineRunId;

    IF @TotalRowsRead = 0
    BEGIN
        SELECT @TotalRowsRead = ISNULL(SUM([RowsRead]), 0)
        FROM [Log].[Execution_Activity]
        WHERE [PipelineRunId] = @PipelineRunId;
    END

    IF @TotalRowsRead = 0 AND @TotalQuarantineRows > 0
        SET @TotalRowsRead = @TotalQuarantineRows;

    IF @TotalRowsRead > 0
        SET @DefectRatio = ROUND(CAST(@TotalQuarantineRows AS FLOAT) / CAST(@TotalRowsRead AS FLOAT), 4);

    IF @TotalQuarantineRows > 0 AND @DefectRatio > @MaxAllowedDlqRatio AND @TotalRowsRead >= @MinBatchSize
    BEGIN
        SET @IsSafe = 0;
        SET @CircuitStatus = 'TRIPPED';
        SET @BreachReason = CONCAT(
            'CRITICAL: Quarantined (', @TotalQuarantineRows, '/', @TotalRowsRead, ') = ',
            CAST((@DefectRatio * 100.0) AS DECIMAL(5, 2)), '%, exceeding limit ',
            CAST((@MaxAllowedDlqRatio * 100.0) AS DECIMAL(5, 2)), '%. Gold transform halted.'
        );
    END

    INSERT INTO [Log].[CircuitBreakerAudit] WITH (ROWLOCK) (
        [PipelineRunId], [CircuitStatus], [IsSafe], [TotalRowsRead],
        [TotalQuarantineRows], [DefectRatio], [MaxAllowedDlqRatio], [BreachReason]
    )
    VALUES (
        @PipelineRunId, @CircuitStatus, @IsSafe, @TotalRowsRead,
        @TotalQuarantineRows, @DefectRatio, @MaxAllowedDlqRatio, @BreachReason
    );

    SELECT
        @IsSafe              AS [IsSafe],
        @CircuitStatus       AS [CircuitStatus],
        @PipelineRunId       AS [PipelineRunId],
        @TotalRowsRead       AS [TotalRowsRead],
        @TotalQuarantineRows AS [TotalQuarantineRows],
        @DefectRatio         AS [DefectRatio],
        @MaxAllowedDlqRatio  AS [MaxAllowedDlqRatio],
        @BreachReason        AS [BreachReason],
        GETUTCDATE()         AS [EvaluatedAtUtc];
END;
GO

CREATE OR ALTER PROCEDURE [Log].[sp_TriggerBackfillReplay]
    @SourceSystem        VARCHAR(50),
    @RunType             VARCHAR(20),
    @StartDate           DATE = NULL,
    @EndDate             DATE = NULL,
    @TargetPipelineRunId VARCHAR(100) = NULL,
    @Notes               VARCHAR(500) = NULL
AS
BEGIN
    SET NOCOUNT ON;

    IF @RunType NOT IN ('BACKFILL', 'DLQ_REPLAY')
        THROW 50001, 'Invalid @RunType. Allowed: BACKFILL, DLQ_REPLAY.', 1;

    IF @RunType = 'BACKFILL' AND (@StartDate IS NULL OR @EndDate IS NULL OR @StartDate > @EndDate)
        THROW 50002, 'BACKFILL requires valid @StartDate <= @EndDate.', 1;

    INSERT INTO [Log].[BackfillReplayAudit] (
        [SourceSystem], [RunType], [StartDate], [EndDate], [TargetPipelineRunId], [Status], [Notes]
    )
    VALUES (
        @SourceSystem, @RunType, @StartDate, @EndDate, @TargetPipelineRunId, 'RUNNING', @Notes
    );

    SELECT
        SCOPE_IDENTITY()     AS [ReplayId],
        @SourceSystem        AS [SourceSystem],
        @RunType             AS [RunType],
        @StartDate           AS [StartDate],
        @EndDate             AS [EndDate],
        @TargetPipelineRunId AS [TargetPipelineRunId];
END;
GO

CREATE OR ALTER VIEW [Log].[vw_QuarantineIncidentSummary] AS
SELECT
    [SourceChannel],
    [EntityName],
    [RuleCategory],
    [FailedField],
    COUNT(*)             AS [QuarantinedCount],
    MIN([QuarantinedAt]) AS [FirstIncidentUtc],
    MAX([QuarantinedAt]) AS [LatestIncidentUtc]
FROM [Log].[Enterprise_DeadLetterQueue]
GROUP BY [SourceChannel], [EntityName], [RuleCategory], [FailedField];
GO

-- ============================================================================
-- STEP 5: SEED ACO CONTROL PLANE METADATA (API + SQL WATERMARK + BATCH FILES)
-- ============================================================================
DELETE FROM [Config].[ApiPagination];
DELETE FROM [Config].[ApiQueryParams];
DELETE FROM [Config].[ApiConfig];
DELETE FROM [Config].[SourceRegistry];
GO

-- 5A. Live REST APIs (Replace placeholder Connection/Workspace/Lakehouse IDs in Stage 3)
INSERT INTO [Config].[ApiConfig] (
    [ApiName], [BaseUrl], [RelativeUrl], [HttpMethod],
    [SourceConnectionId], [AuthType], [DestinationConnectionId],
    [DestinationLakehouse], [DestinationPath], [FileFormat], [IsActive]
)
VALUES
(
    'CMS_NPPES_NPI_Registry_Live',
    'https://npiregistry.cms.hhs.gov',
    '/api/?version=2.1&state=MA&limit=100',
    'GET',
    '<CONN_NPPES_REST>',
    'Anonymous',
    '<CONN_ACOLH>',
    'ACOLh',
    'Files/landing/api/nppes_providers/',
    'json',
    1
),
(
    'HAPI_FHIR_EOB_Live',
    'https://hapi.fhir.org',
    '/baseR4/ExplanationOfBenefit',
    'GET',
    '<CONN_HAPIFHIR_REST>',
    'Anonymous',
    '<CONN_ACOLH>',
    'ACOLh',
    'Files/landing/api/fhir_eob/',
    'json',
    1
),
(
    'HAPI_FHIR_Observation_Live',
    'https://hapi.fhir.org',
    '/baseR4/Observation',
    'GET',
    '<CONN_HAPIFHIR_REST>',
    'Anonymous',
    '<CONN_ACOLH>',
    'ACOLh',
    'Files/landing/api/fhir_labs/',
    'json',
    1
);
GO

DECLARE @EobApiId INT = (SELECT [ApiConfigId] FROM [Config].[ApiConfig] WHERE [ApiName] = 'HAPI_FHIR_EOB_Live');
DECLARE @ObsApiId INT = (SELECT [ApiConfigId] FROM [Config].[ApiConfig] WHERE [ApiName] = 'HAPI_FHIR_Observation_Live');

INSERT INTO [Config].[ApiQueryParams] ([ApiConfigId], [ParamName], [ParamValue], [IsActive], [SortOrder])
VALUES
(@EobApiId, '_count', '50', 1, 1),
(@EobApiId, '_format', 'json', 1, 2),
(@ObsApiId, 'category', 'laboratory', 1, 1),
(@ObsApiId, '_count', '50', 1, 2),
(@ObsApiId, '_format', 'json', 1, 3);
GO

INSERT INTO [Config].[ApiPagination] ([ApiConfigId], [PaginationType], [PaginationValue])
SELECT [ApiConfigId], 'MaxRequestNumber', '1' FROM [Config].[ApiConfig]
UNION ALL
SELECT [ApiConfigId], 'AbsoluteUrl', '$.link[?(@.relation == ''next'')].url' FROM [Config].[ApiConfig];
GO

-- 5B. Unified Multi-Protocol SourceRegistry (drives PL_ACO_Master_Enterprise & Child Pipelines)
INSERT INTO [Config].[SourceRegistry] (
    [SourceName], [SourceType], [SourceEndpointOrSql], [DestinationPath],
    [FileFormat], [WatermarkColumn], [WatermarkValue], [IsActive]
)
VALUES
('CMS_NPPES_Live', 'REST_API', 'https://npiregistry.cms.hhs.gov/api/?version=2.1&state=MA&limit=100', 'Files/landing/api/nppes_providers/nppes_ma.json', 'json', NULL, NULL, 1),
('HAPI_FHIR_EOB_Live', 'REST_API', 'https://hapi.fhir.org/baseR4/ExplanationOfBenefit?_count=50&_format=json', 'Files/landing/api/fhir_eob/fhir_eob_bundle.json', 'json', NULL, NULL, 1),
('HAPI_FHIR_Obs_Live', 'REST_API', 'https://hapi.fhir.org/baseR4/Observation?category=laboratory&_count=50&_format=json', 'Files/landing/api/fhir_labs/fhir_obs_bundle.json', 'json', NULL, NULL, 1),
('OLTP_834_Enrollment', 'SQL_WATERMARK', 'SELECT * FROM [OLTP].[MemberEnrollment_834] WHERE modified_at > ''{watermark}''', 'Files/landing/oltp/edi_834/', 'parquet', 'modified_at', '1900-01-01T00:00:00', 1),
('OLTP_278_PriorAuth', 'SQL_WATERMARK', 'SELECT * FROM [OLTP].[PriorAuth_278] WHERE modified_at > ''{watermark}''', 'Files/landing/oltp/edi_278/', 'parquet', 'modified_at', '1900-01-01T00:00:00', 1),
('OLTP_835_Adjustments', 'SQL_WATERMARK', 'SELECT * FROM [OLTP].[ClaimAdjustment_835] WHERE modified_at > ''{watermark}''', 'Files/landing/oltp/edi_835/', 'parquet', 'modified_at', '1900-01-01T00:00:00', 1),
('X12_837_Claims', 'BATCH_FILE', 'Files/landing/x12/raw_claims_837_batch.edi', 'Tables/Bronze_X12_837_Raw', 'x12_edi', NULL, NULL, 1),
('NCPDP_Pharmacy', 'BATCH_FILE', 'Files/landing/pharmacy/pharmacy_ncpdp_claims.jsonl', 'Tables/Bronze_NCPDP_Rx_Raw', 'jsonl', NULL, NULL, 1),
('HL7_Labs', 'BATCH_FILE', 'Files/landing/labs/labs_oru_r01.hl7', 'Tables/Bronze_HL7_Labs_Raw', 'hl7_v2', NULL, NULL, 1);
GO
