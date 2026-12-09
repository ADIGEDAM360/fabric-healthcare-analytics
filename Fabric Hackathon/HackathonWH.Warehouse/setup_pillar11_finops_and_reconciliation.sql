-- ============================================================================
-- PILLAR 11: Data Retention Policies, HIPAA Lifecycle & Post-Gold Reconciliation Gate
-- Target Warehouse: HackathonWH
-- Items Covered:
--   Item 5: [Governance].[RetentionPolicies] (Lakehouse/WH/Eventhouse retention rules)
--   Item 7: [Gold].[sp_AssertServingReconciliation] + [Governance].[ServingReconciliationAudit]
-- ============================================================================

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'Governance')
    EXEC('CREATE SCHEMA [Governance]');
GO

-- ============================================================================
-- PART A: DATA RETENTION & LIFECYCLE POLICY MATRIX (Item 5)
-- ============================================================================
IF OBJECT_ID('[Governance].[RetentionPolicies]', 'U') IS NOT NULL
    DROP TABLE [Governance].[RetentionPolicies];
GO
CREATE TABLE [Governance].[RetentionPolicies] (
    PolicyId        INT          NOT NULL,
    StorageLayer    VARCHAR(40)  NOT NULL,
    TargetDataset   VARCHAR(120) NOT NULL,
    RetentionDays   INT          NOT NULL,
    EnforcementMode VARCHAR(80)  NOT NULL,
    RegulatoryBasis VARCHAR(120) NOT NULL
);
INSERT INTO [Governance].[RetentionPolicies] VALUES
(1, 'HackathonLh (Bronze Delta)',     'Patient, Claim, Coverage, Organization', 180,  'Delta VACUUM RETAIN 168 HOURS (7-day time travel)', 'Operational Reprocessing Window'),
(2, 'HackathonLh (Staging Delta)',    'stg_erp_invoices, Bronze_LabDiagnostics', 180,  'Delta VACUUM RETAIN 168 HOURS + OPTIMIZE ZORDER', 'Pipeline Recovery & Cost Control'),
(3, 'HackathonLh (Quarantine DLQ)',   'Enterprise_DeadLetterQueue',              90,   'Rolling Quarantine Triage Cleanup',                 'DLQ Operational Hygiene'),
(4, 'HackathonLh & SqlHackathon',     'DataLineageAudit, BackfillReplayAudit',   2555, 'Immutable Audit Retention (7 Years)',               'HIPAA 45 CFR 164.316(b)(2) Audit'),
(5, 'Eventhouse (Real-Time KQL)',     'CriticalPatientAlerts',                   365,  'KQL Hot/Warm Retention Policy',                     'Clinical ICU Telemetry History'),
(6, 'HackathonWH (Gold Analytics)',   'Patient360, FinancialReconciliation',     2555, 'Managed Warehouse Tables + Governed Views',         'HIPAA & Financial Audit Compliance');
GO

-- Register Retention control into HipaaComplianceMap (if Pillar 10 already deployed)
IF OBJECT_ID('[Governance].[HipaaComplianceMap]', 'U') IS NOT NULL
BEGIN
    DELETE FROM [Governance].[HipaaComplianceMap] WHERE ControlId = 'HIPAA-164.316-RET';
    INSERT INTO [Governance].[HipaaComplianceMap] VALUES
    ('HIPAA-164.316-RET', 'Retention & FinOps Lifecycle', 'Governance.RetentionPolicies & NB_FinOps_Maintenance', 'ACTIVE');
END
GO

-- ============================================================================
-- PART B: POST-GOLD SERVING RECONCILIATION AUDIT & ASSERTION GATE (Item 7)
-- Validates Silver -> Gold row-count & financial amount parity after dbt runs.
-- ============================================================================
IF OBJECT_ID('[Governance].[ServingReconciliationAudit]', 'U') IS NULL
BEGIN
    CREATE TABLE [Governance].[ServingReconciliationAudit] (
        ReconTimestampUtc   DATETIME2(3)   NOT NULL,
        SilverActivePatients INT           NOT NULL,
        GoldPatient360Rows   INT           NOT NULL,
        SilverClaimsAmount   DECIMAL(18,2) NOT NULL,
        GoldClaimedAmount    DECIMAL(18,2) NOT NULL,
        FinancialVariance    DECIMAL(18,2) NOT NULL,
        ReconStatus          VARCHAR(20)   NOT NULL,
        FailureReason        VARCHAR(400)  NULL
    );
END
GO

CREATE OR ALTER PROCEDURE [Gold].[sp_AssertServingReconciliation]
    @Tolerance DECIMAL(18,2) = 0.01
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @SilverPatients INT = 0;
    DECLARE @GoldPatients   INT = 0;
    DECLARE @SilverClaimAmt DECIMAL(18,2) = 0.00;
    DECLARE @GoldClaimAmt   DECIMAL(18,2) = 0.00;
    DECLARE @Variance       DECIMAL(18,2) = 0.00;
    DECLARE @Status         VARCHAR(20)   = 'PASS';
    DECLARE @Reason         VARCHAR(400)  = NULL;

    -- 1. Patient Count Parity: Silver.Patient (is_current = 1) vs Gold.Patient360
    SELECT @SilverPatients = COALESCE(COUNT(*), 0)
    FROM [Silver].[Patient]
    WHERE is_current = 1;

    SELECT @GoldPatients = COALESCE(COUNT(*), 0)
    FROM [Gold].[Patient360];

    -- 2. Financial Claim Amount Parity: Silver.Claim vs Gold.FinancialReconciliation
    SELECT @SilverClaimAmt = COALESCE(CAST(SUM(total_amount) AS DECIMAL(18,2)), 0.00)
    FROM [Silver].[Claim];

    SELECT @GoldClaimAmt = COALESCE(CAST(SUM(claimed_total) AS DECIMAL(18,2)), 0.00)
    FROM [Gold].[FinancialReconciliation]
    WHERE audit_reconciliation_status IN ('MATCHED', 'MISSING_IN_ERP');

    SET @Variance = ABS(@SilverClaimAmt - @GoldClaimAmt);

    IF @SilverPatients <> @GoldPatients
    BEGIN
        SET @Status = 'FAIL';
        SET @Reason = CONCAT('Patient parity mismatch: Silver=', @SilverPatients, ' vs Gold.Patient360=', @GoldPatients);
    END
    ELSE IF @Variance > @Tolerance
    BEGIN
        SET @Status = 'FAIL';
        SET @Reason = CONCAT('Financial claim variance ', @Variance, ' exceeds tolerance ', @Tolerance);
    END

    INSERT INTO [Governance].[ServingReconciliationAudit] (
        ReconTimestampUtc, SilverActivePatients, GoldPatient360Rows,
        SilverClaimsAmount, GoldClaimedAmount, FinancialVariance,
        ReconStatus, FailureReason
    )
    VALUES (
        SYSUTCDATETIME(), @SilverPatients, @GoldPatients,
        @SilverClaimAmt, @GoldClaimAmt, @Variance,
        @Status, @Reason
    );

    SELECT
        @Status         AS ReconStatus,
        @SilverPatients AS SilverActivePatients,
        @GoldPatients   AS GoldPatient360Rows,
        @SilverClaimAmt AS SilverClaimsAmount,
        @GoldClaimAmt   AS GoldClaimedAmount,
        @Variance       AS FinancialVariance,
        @Reason         AS FailureReason;

    IF @Status = 'FAIL'
    BEGIN
        THROW 51001, @Reason, 1;
    END
END
GO

-- Execute initial verification
SELECT * FROM [Governance].[RetentionPolicies] ORDER BY PolicyId;
EXEC [Gold].[sp_AssertServingReconciliation];
GO
