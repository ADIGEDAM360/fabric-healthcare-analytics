-- ============================================================================
-- SCRIPT    : setup_pillar8_circuit_breaker.sql
-- PURPOSE   : Pillar 8 - Deploy Data Quality Circuit Breaker Stored Procedure
-- DATABASE  : SqlHackathon (Fabric SQL Database / Control Plane)
-- CREATED   : 2026-11-27
-- ============================================================================

-- Ensure Log schema exists
IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'Log')
BEGIN
    EXEC('CREATE SCHEMA [Log]');
END
GO

-- ============================================================================
-- 1. Create or Update Audit Log for Circuit Breaker Decisions
-- ============================================================================
IF OBJECT_ID('[Log].[CircuitBreakerAudit]', 'U') IS NULL
BEGIN
    CREATE TABLE [Log].[CircuitBreakerAudit] (
        [AuditId]              BIGINT IDENTITY(1, 1) NOT NULL,
        [PipelineRunId]        VARCHAR(100)          NOT NULL,
        [CircuitStatus]        VARCHAR(50)           NOT NULL, -- 'PASSED', 'TRIPPED'
        [IsSafe]               BIT                   NOT NULL, -- 1 = Proceed to dbt, 0 = Halt
        [TotalRowsRead]        BIGINT                NOT NULL,
        [TotalQuarantineRows]  BIGINT                NOT NULL,
        [DefectRatio]          FLOAT                 NOT NULL,
        [MaxAllowedDlqRatio]   FLOAT                 NOT NULL,
        [BreachReason]         VARCHAR(250)          NOT NULL,
        [EvaluatedAtUtc]       DATETIME2(3)          DEFAULT GETUTCDATE(),
        CONSTRAINT [PK_CircuitBreakerAudit] PRIMARY KEY CLUSTERED ([AuditId] ASC)
    );

    CREATE NONCLUSTERED INDEX [IX_CircuitBreakerAudit_RunId]
        ON [Log].[CircuitBreakerAudit] ([PipelineRunId] ASC);
END
GO

-- ============================================================================
-- 2. Stored Procedure: [Log].[sp_EvaluateDataQualityCircuitBreaker]
-- Evaluates quarantine failure rates across all ingestion channels.
-- Returns a single-row resultset for Fabric Data Pipeline Lookup Activity.
-- ============================================================================
CREATE OR ALTER PROCEDURE [Log].[sp_EvaluateDataQualityCircuitBreaker]
    @PipelineRunId       VARCHAR(100),
    @MaxAllowedDlqRatio  FLOAT = 0.05,  -- 5% Default Threshold
    @MinBatchSize        INT   = 20     -- Guard against small test run false-positives
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @TotalRowsRead        BIGINT = 0;
    DECLARE @TotalQuarantineRows  BIGINT = 0;
    DECLARE @DefectRatio          FLOAT  = 0.0;
    DECLARE @IsSafe               BIT    = 1;
    DECLARE @CircuitStatus        VARCHAR(50)  = 'PASSED';
    DECLARE @BreachReason         VARCHAR(250) = 'NORMAL: Ingestion defect ratio within acceptable limits';

    -- STEP 1: Query lineage audit for total rows read in this execution run
    SELECT 
        @TotalRowsRead = ISNULL(SUM(RowsRead), 0)
    FROM [Log].[DataLineageAudit]
    WHERE [PipelineRunId] = @PipelineRunId;

    -- STEP 2: Query unified DLQ for quarantined corrupt records in this execution run
    SELECT 
        @TotalQuarantineRows = COUNT(*)
    FROM [Log].[Enterprise_DeadLetterQueue]
    WHERE [PipelineRunId] = @PipelineRunId;

    -- Fallback: If DataLineageAudit wasn't populated yet, estimate total from Activity Logs or DLQ
    IF @TotalRowsRead = 0
    BEGIN
        SELECT 
            @TotalRowsRead = ISNULL(SUM(RowsRead), 0)
        FROM [Log].[Execution_Activity]
        WHERE [PipelineRunId] = @PipelineRunId;
    END

    -- If still 0 and DLQ has records, treat total as DLQ count (100% failure mode)
    IF @TotalRowsRead = 0 AND @TotalQuarantineRows > 0
    BEGIN
        SET @TotalRowsRead = @TotalQuarantineRows;
    END

    -- STEP 3: Calculate the batch defect ratio
    IF @TotalRowsRead > 0
    BEGIN
        SET @DefectRatio = ROUND(CAST(@TotalQuarantineRows AS FLOAT) / CAST(@TotalRowsRead AS FLOAT), 4);
    END
    ELSE
    BEGIN
        SET @DefectRatio = 0.0;
    END

    -- STEP 4: Evaluate Circuit Breaker Threshold
    -- Trips ONLY IF:
    -- 1. There are actual quarantined rows
    -- 2. The defect ratio exceeds the allowable limit (e.g., > 5.0%)
    -- 3. The total batch volume is greater than or equal to @MinBatchSize
    IF @TotalQuarantineRows > 0 
       AND @DefectRatio > @MaxAllowedDlqRatio 
       AND @TotalRowsRead >= @MinBatchSize
    BEGIN
        SET @IsSafe = 0;
        SET @CircuitStatus = 'TRIPPED';
        SET @BreachReason = CONCAT(
            'CRITICAL: Quarantined records (', @TotalQuarantineRows, '/', @TotalRowsRead, 
            ') yielded a defect ratio of ', CAST((@DefectRatio * 100.0) AS DECIMAL(5, 2)), 
            '%, exceeding the maximum threshold of ', CAST((@MaxAllowedDlqRatio * 100.0) AS DECIMAL(5, 2)), 
            '%. Transformation halted to protect Gold marts.'
        );
    END

    -- STEP 5: Log decision to audit table
    INSERT INTO [Log].[CircuitBreakerAudit] WITH (ROWLOCK) (
        [PipelineRunId],
        [CircuitStatus],
        [IsSafe],
        [TotalRowsRead],
        [TotalQuarantineRows],
        [DefectRatio],
        [MaxAllowedDlqRatio],
        [BreachReason]
    )
    VALUES (
        @PipelineRunId,
        @CircuitStatus,
        @IsSafe,
        @TotalRowsRead,
        @TotalQuarantineRows,
        @DefectRatio,
        @MaxAllowedDlqRatio,
        @BreachReason
    );

    -- STEP 6: Return resultset for Pipeline Lookup Activity consumption
    SELECT 
        @IsSafe               AS [IsSafe],
        @CircuitStatus        AS [CircuitStatus],
        @PipelineRunId        AS [PipelineRunId],
        @TotalRowsRead        AS [TotalRowsRead],
        @TotalQuarantineRows  AS [TotalQuarantineRows],
        @DefectRatio          AS [DefectRatio],
        @MaxAllowedDlqRatio   AS [MaxAllowedDlqRatio],
        @BreachReason         AS [BreachReason],
        GETUTCDATE()          AS [EvaluatedAtUtc];
END;
GO
