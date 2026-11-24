-- ============================================================================
-- SCRIPT: setup_unified_dlq.sql
-- PURPOSE: Pillar 4 - Deploy Unified Enterprise Dead-Letter Queue (DLQ)
-- DATABASE: SqlHackathon (Control Plane) & HackathonWH (Warehouse View)
-- ============================================================================

-- Ensure Log schema exists
IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'Log')
BEGIN
    EXEC('CREATE SCHEMA [Log]');
END
GO

-- ============================================================================
-- 1. Create Control Plane DLQ Table in SQL Database: [Log].[Enterprise_DeadLetterQueue]
-- ============================================================================
IF OBJECT_ID('[Log].[Enterprise_DeadLetterQueue]', 'U') IS NULL
BEGIN
    CREATE TABLE [Log].[Enterprise_DeadLetterQueue] (
        [QuarantineId]     VARCHAR(64)   NOT NULL,
        [SourceChannel]    VARCHAR(50)   NOT NULL, -- 'FHIR_REST', 'ERP_SQL', 'LAB_CSV', 'ICU_STREAM'
        [EntityName]       VARCHAR(100)  NOT NULL, -- 'Patient', 'Claim', 'Invoices', 'Diagnostics'
        [RecordIdentifier] VARCHAR(200)  NULL,     -- PatientID, InvoiceId, etc.
        [RuleCategory]     VARCHAR(50)   NOT NULL, -- 'STRUCTURAL', 'FINANCIAL', 'CLINICAL_SENSOR'
        [FailedField]      VARCHAR(100)  NULL,     -- 'PlasmaGlucose', 'GrossAmount', etc.
        [ErrorMessage]     VARCHAR(MAX)  NOT NULL, -- Detailed failure diagnostic
        [RawPayload]       VARCHAR(MAX)  NOT NULL, -- Forensic raw JSON / CSV payload
        [PipelineRunId]    VARCHAR(100)  NOT NULL, -- Correlating execution run GUID
        [QuarantinedAt]    DATETIME2(3)  DEFAULT GETUTCDATE(),
        CONSTRAINT [PK_Enterprise_DeadLetterQueue] PRIMARY KEY CLUSTERED ([QuarantineId] ASC)
    );

    CREATE NONCLUSTERED INDEX [IX_Enterprise_DLQ_Channel_Category]
        ON [Log].[Enterprise_DeadLetterQueue] ([SourceChannel] ASC, [RuleCategory] ASC);

    CREATE NONCLUSTERED INDEX [IX_Enterprise_DLQ_RunId]
        ON [Log].[Enterprise_DeadLetterQueue] ([PipelineRunId] ASC);
END
GO

-- ============================================================================
-- 2. Stored Procedure: [Log].[sp_InsertQuarantineRecord]
-- Reusable procedure to log quarantined rows from PySpark or Fabric activities
-- ============================================================================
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

    INSERT INTO [Log].[Enterprise_DeadLetterQueue] WITH (ROWLOCK) (
        [QuarantineId],
        [SourceChannel],
        [EntityName],
        [RecordIdentifier],
        [RuleCategory],
        [FailedField],
        [ErrorMessage],
        [RawPayload],
        [PipelineRunId],
        [QuarantinedAt]
    )
    VALUES (
        @QuarantineId,
        @SourceChannel,
        @EntityName,
        @RecordIdentifier,
        @RuleCategory,
        @FailedField,
        @ErrorMessage,
        @RawPayload,
        @PipelineRunId,
        GETUTCDATE()
    );
END;
GO

-- ============================================================================
-- 3. Audit & Reporting View: [Log].[vw_QuarantineIncidentSummary]
-- Surfaces incident rates across channels for Clinical and Finance audits
-- ============================================================================
CREATE OR ALTER VIEW [Log].[vw_QuarantineIncidentSummary] AS
SELECT 
    [SourceChannel],
    [EntityName],
    [RuleCategory],
    [FailedField],
    COUNT(*) AS [QuarantinedCount],
    MIN([QuarantinedAt]) AS [FirstIncidentUtc],
    MAX([QuarantinedAt]) AS [LatestIncidentUtc]
FROM [Log].[Enterprise_DeadLetterQueue]
GROUP BY [SourceChannel], [EntityName], [RuleCategory], [FailedField];
GO
