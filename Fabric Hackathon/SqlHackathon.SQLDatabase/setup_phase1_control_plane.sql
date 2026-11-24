-- ============================================================================
-- SCRIPT: Phase 1 - Metadata-Driven Control Plane Deployment
-- TARGET: Microsoft Fabric SQL Database / Data Warehouse (SqlHackathon)
-- PURPOSE: Sets up Config and Log schemas, metadata tables, logging tables, 
--          stored procedures, and seed configuration for FHIR endpoints.
-- ============================================================================

-- ============================================================================
-- STEP 1: CREATE SCHEMAS
-- ============================================================================
IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'Config')
BEGIN
    EXEC('CREATE SCHEMA [Config]');
END
GO

IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'Log')
BEGIN
    EXEC('CREATE SCHEMA [Log]');
END
GO

-- ============================================================================
-- STEP 2: CREATE CONFIG TABLES
-- ============================================================================

-- 1. Table: Config.ApiConfig
IF OBJECT_ID('[Config].[ApiConfig]', 'U') IS NULL
BEGIN
    CREATE TABLE [Config].[ApiConfig] (
        [ApiConfigId]             INT            IDENTITY (1, 1) NOT NULL,
        [ApiName]                 VARCHAR (200)  NOT NULL,
        [BaseUrl]                 VARCHAR (1000) NOT NULL,
        [RelativeUrl]             VARCHAR (1000) NULL,
        [HttpMethod]              VARCHAR (10)   DEFAULT ('GET') NULL,
        [SourceConnectionId]      VARCHAR (200)  NOT NULL,
        [AuthType]                VARCHAR (50)   NULL,
        [AuthHeader]              VARCHAR (500)  NULL,
        [AuthValue]               VARCHAR (2000) NULL,
        [Headers]                 VARCHAR (MAX)  NULL,
        [RequestBody]             VARCHAR (MAX)  NULL,
        [DestinationConnectionId] VARCHAR (200)  NOT NULL,
        [DestinationLakehouse]    VARCHAR (200)  NOT NULL,
        [DestinationPath]         VARCHAR (1000) NULL,
        [FileFormat]              VARCHAR (50)   DEFAULT ('json') NULL,
        [IsActive]                BIT            DEFAULT ((1)) NULL,
        [CreatedDate]             DATETIME       DEFAULT (getdate()) NULL,
        [CreatedBy]               VARCHAR (250)  DEFAULT (suser_sname()) NULL,
        [ModifiedDate]            DATETIME       DEFAULT (getdate()) NULL,
        [ModifiedBy]              VARCHAR (250)  DEFAULT (suser_sname()) NULL,
        [DestinationWorkspaceId]  VARCHAR (100)  NULL,
        [DestinationLakehouseId]  VARCHAR (100)  NULL,
        CONSTRAINT [PK_ApiConfig] PRIMARY KEY CLUSTERED ([ApiConfigId] ASC)
    );
END
GO

-- 2. Table: Config.ApiPagination
IF OBJECT_ID('[Config].[ApiPagination]', 'U') IS NULL
BEGIN
    CREATE TABLE [Config].[ApiPagination] (
        [PaginationId]    INT            IDENTITY (1, 1) NOT NULL,
        [ApiConfigId]     INT            NOT NULL,
        [PaginationType]  VARCHAR (50)   NOT NULL,
        [PaginationValue] VARCHAR (1000) NULL,
        [CreatedDate]     DATETIME       DEFAULT (getdate()) NULL,
        [CreatedBy]       VARCHAR (250)  DEFAULT (suser_sname()) NULL,
        [ModifiedDate]    DATETIME       DEFAULT (getdate()) NULL,
        [ModifiedBy]      VARCHAR (250)  DEFAULT (suser_sname()) NULL,
        CONSTRAINT [PK_ApiPagination] PRIMARY KEY CLUSTERED ([PaginationId] ASC),
        CONSTRAINT [FK_ApiPagination_ApiConfig] FOREIGN KEY ([ApiConfigId]) 
            REFERENCES [Config].[ApiConfig] ([ApiConfigId]) ON DELETE CASCADE
    );
END
GO

-- 3. Table: Config.ApiQueryParams
IF OBJECT_ID('[Config].[ApiQueryParams]', 'U') IS NULL
BEGIN
    CREATE TABLE [Config].[ApiQueryParams] (
        [QueryParamId]      INT            IDENTITY (1, 1) NOT NULL,
        [ApiConfigId]       INT            NOT NULL,
        [ParamName]         VARCHAR (200)  NOT NULL,
        [ParamValue]        VARCHAR (2000) NULL,
        [IsDynamic]         BIT            DEFAULT ((0)) NULL,
        [DynamicExpression] VARCHAR (2000) NULL,
        [IsActive]          BIT            DEFAULT ((1)) NULL,
        [SortOrder]         INT            DEFAULT ((1)) NULL,
        [CreatedDate]       DATETIME       DEFAULT (getdate()) NULL,
        [CreatedBy]         VARCHAR (250)  DEFAULT (suser_sname()) NULL,
        [ModifiedDate]      DATETIME       DEFAULT (getdate()) NULL,
        [ModifiedBy]        VARCHAR (250)  DEFAULT (suser_sname()) NULL,
        CONSTRAINT [PK_ApiQueryParams] PRIMARY KEY CLUSTERED ([QueryParamId] ASC),
        CONSTRAINT [FK_ApiQueryParams_ApiConfig] FOREIGN KEY ([ApiConfigId]) 
            REFERENCES [Config].[ApiConfig] ([ApiConfigId]) ON DELETE CASCADE
    );
END
GO

-- ============================================================================
-- STEP 3: CREATE LOGGING AUDIT TABLES (Unified Enterprise Observability)
-- ============================================================================

-- 1. Table: Log.Execution_Pipeline (Master & Child Level Execution Telemetry)
IF OBJECT_ID('[Log].[Execution_Pipeline]', 'U') IS NULL
BEGIN
    CREATE TABLE [Log].[Execution_Pipeline] (
        [PipelineExecutionId] BIGINT IDENTITY(1, 1) NOT NULL PRIMARY KEY CLUSTERED,
        [PipelineName]        VARCHAR(100)          NOT NULL,
        [PipelineRunId]       VARCHAR(100)          NOT NULL,
        [ParentPipelineRunId] VARCHAR(100)          NULL,
        [TriggerType]         VARCHAR(50)           NOT NULL,
        [WorkspaceId]         VARCHAR(100)          NULL,
        [Status]              VARCHAR(30)           NOT NULL,
        [StartTimeUtc]        DATETIME2(7)          NOT NULL,
        [EndTimeUtc]          DATETIME2(7)          NULL,
        [DurationSeconds]     INT                   NULL,
        [EstimatedCostUsd]    DECIMAL(8, 4)         NULL,
        [ErrorMessage]        VARCHAR(MAX)          NULL
    );

    CREATE NONCLUSTERED INDEX [IX_Execution_Pipeline_RunId] 
        ON [Log].[Execution_Pipeline] ([PipelineRunId]);
END
GO

-- 2. Table: Log.Execution_Activity (Micro-Level Ingestion & Activity Telemetry)
IF OBJECT_ID('[Log].[Execution_Activity]', 'U') IS NULL
BEGIN
    CREATE TABLE [Log].[Execution_Activity] (
        [ActivityLogId]     BIGINT IDENTITY(1, 1) NOT NULL PRIMARY KEY CLUSTERED,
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
        [CreatedDate]       DATETIME2(3)          DEFAULT GETUTCDATE()
    );

    CREATE NONCLUSTERED INDEX [IX_Execution_Activity_PipelineRunId] 
        ON [Log].[Execution_Activity] ([PipelineRunId]);
END
GO

-- ============================================================================
-- STEP 4: CREATE AUDIT & TELEMETRY STORED PROCEDURES
-- ============================================================================

-- 1. Procedure: Log.sp_Pipeline_Start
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
        PipelineName, PipelineRunId, ParentPipelineRunId, TriggerType, WorkspaceId, Status, StartTimeUtc
    )
    VALUES (
        @PipelineName, @PipelineRunId, @ParentPipelineRunId, @TriggerType, @WorkspaceId, 'RUNNING', GETUTCDATE()
    );
END;
GO

-- 2. Procedure: Log.sp_Pipeline_End
CREATE OR ALTER PROCEDURE [Log].[sp_Pipeline_End]
    @PipelineRunId       VARCHAR(100),
    @Status              VARCHAR(30), -- 'SUCCEEDED' or 'FAILED'
    @ErrorMessage        VARCHAR(MAX) = NULL,
    @EstimatedCostUsd    DECIMAL(8,4) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE [Log].[Execution_Pipeline]
    SET EndTimeUtc       = GETUTCDATE(),
        DurationSeconds  = DATEDIFF(SECOND, StartTimeUtc, GETUTCDATE()),
        Status           = @Status,
        ErrorMessage     = @ErrorMessage,
        EstimatedCostUsd = @EstimatedCostUsd
    WHERE PipelineRunId  = @PipelineRunId;
END;
GO

-- 3. Procedure: Log.sp_LogActivityExecution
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

-- ============================================================================
-- STEP 5: SEED CORE FHIR CONFIGURATION DATA
-- ============================================================================

-- Clear existing sample records if re-running
DELETE FROM [Config].[ApiPagination];
DELETE FROM [Config].[ApiQueryParams];
DELETE FROM [Config].[ApiConfig];

-- Seed: Patient Endpoint
INSERT INTO [Config].[ApiConfig] (
    [ApiName], [BaseUrl], [RelativeUrl], [HttpMethod],
    [SourceConnectionId], [DestinationConnectionId],
    [DestinationLakehouse], [DestinationPath], [FileFormat], [IsActive],
    [DestinationWorkspaceId], [DestinationLakehouseId]
) VALUES (
    'FHIR Patient Resource',
    'https://hapi.fhir.org/baseR4/',
    'Patient',
    'GET',
    'bb02827c-eac2-417e-b83f-62a75c5259b3',
    'bb02827c-eac2-417e-b83f-62a75c5259b3',
    'HackathonLh',
    'Files/raw/fhir/patient/',
    'json',
    1,
    'd2776184-f5ee-462d-8cf2-0da38898f998',
    '2539d5aa-c349-8d61-4771-f39b7df0e8d0'
);

-- Seed: Claim Endpoint
INSERT INTO [Config].[ApiConfig] (
    [ApiName], [BaseUrl], [RelativeUrl], [HttpMethod],
    [SourceConnectionId], [DestinationConnectionId],
    [DestinationLakehouse], [DestinationPath], [FileFormat], [IsActive],
    [DestinationWorkspaceId], [DestinationLakehouseId]
) VALUES (
    'FHIR Claim Resource',
    'https://hapi.fhir.org/baseR4/',
    'Claim',
    'GET',
    'bb02827c-eac2-417e-b83f-62a75c5259b3',
    'bb02827c-eac2-417e-b83f-62a75c5259b3',
    'HackathonLh',
    'Files/raw/fhir/claim/',
    'json',
    1,
    'd2776184-f5ee-462d-8cf2-0da38898f998',
    '2539d5aa-c349-8d61-4771-f39b7df0e8d0'
);

-- Seed: Coverage Endpoint
INSERT INTO [Config].[ApiConfig] (
    [ApiName], [BaseUrl], [RelativeUrl], [HttpMethod],
    [SourceConnectionId], [DestinationConnectionId],
    [DestinationLakehouse], [DestinationPath], [FileFormat], [IsActive],
    [DestinationWorkspaceId], [DestinationLakehouseId]
) VALUES (
    'FHIR Coverage Resource',
    'https://hapi.fhir.org/baseR4/',
    'Coverage',
    'GET',
    'bb02827c-eac2-417e-b83f-62a75c5259b3',
    'bb02827c-eac2-417e-b83f-62a75c5259b3',
    'HackathonLh',
    'Files/raw/fhir/coverage/',
    'json',
    1,
    'd2776184-f5ee-462d-8cf2-0da38898f998',
    '2539d5aa-c349-8d61-4771-f39b7df0e8d0'
);

-- Seed: Organization Endpoint
INSERT INTO [Config].[ApiConfig] (
    [ApiName], [BaseUrl], [RelativeUrl], [HttpMethod],
    [SourceConnectionId], [DestinationConnectionId],
    [DestinationLakehouse], [DestinationPath], [FileFormat], [IsActive],
    [DestinationWorkspaceId], [DestinationLakehouseId]
) VALUES (
    'FHIR Organization Resource',
    'https://hapi.fhir.org/baseR4/',
    'Organization',
    'GET',
    'bb02827c-eac2-417e-b83f-62a75c5259b3',
    'bb02827c-eac2-417e-b83f-62a75c5259b3',
    'HackathonLh',
    'Files/raw/fhir/organization/',
    'json',
    1,
    'd2776184-f5ee-462d-8cf2-0da38898f998',
    '2539d5aa-c349-8d61-4771-f39b7df0e8d0'
);

-- Seed Pagination Rules (AbsoluteUrl for standard FHIR next links + 10 requests max guardrail)
INSERT INTO [Config].[ApiPagination] ([ApiConfigId], [PaginationType], [PaginationValue])
SELECT ApiConfigId, 'AbsoluteUrl', '$.link[?(@.relation == ''next'')].url'
FROM [Config].[ApiConfig];

INSERT INTO [Config].[ApiPagination] ([ApiConfigId], [PaginationType], [PaginationValue])
SELECT ApiConfigId, 'MaxRequestNumber', '10'
FROM [Config].[ApiConfig];

-- Seed Query Parameters (Requesting 50 records per page for Patient and Claim)
INSERT INTO [Config].[ApiQueryParams] ([ApiConfigId], [ParamName], [ParamValue], [IsDynamic], [IsActive], [SortOrder])
SELECT ApiConfigId, '_count', '50', 0, 1, 1
FROM [Config].[ApiConfig]
WHERE RelativeUrl IN ('Patient', 'Claim');
GO

-- ============================================================================
-- VERIFICATION QUERY
-- ============================================================================
SELECT 
    ac.ApiConfigId,
    ac.ApiName,
    ac.BaseUrl,
    ac.RelativeUrl,
    ac.DestinationPath,
    ap.AbsoluteUrl,
    ap.MaxRequestNumber
FROM Config.ApiConfig ac
LEFT JOIN (
    SELECT
        ApiConfigId,
        MAX(CASE WHEN PaginationType = 'AbsoluteUrl' THEN PaginationValue END) AS AbsoluteUrl,
        MAX(CASE WHEN PaginationType = 'MaxRequestNumber' THEN PaginationValue END) AS MaxRequestNumber
    FROM Config.ApiPagination
    WHERE PaginationType IN ('AbsoluteUrl', 'MaxRequestNumber')
    GROUP BY ApiConfigId
) ap ON ac.ApiConfigId = ap.ApiConfigId;
GO
