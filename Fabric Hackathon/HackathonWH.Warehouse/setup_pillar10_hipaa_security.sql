-- ============================================================================
-- PILLAR 10: 100% Dynamic Metadata-Driven RBAC, RLS & HIPAA Governance
-- Target Warehouse: HackathonWH
-- Zero Boilerplate: Reads Roles, Mask Patterns, PII Columns & Target Tables
-- directly from [Governance].* metadata tables to generate Governed Views!
-- ============================================================================

-- 1. Create Security & Governance Schemas
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'Security')
    EXEC('CREATE SCHEMA [Security]');
GO
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'Governance')
    EXEC('CREATE SCHEMA [Governance]');
GO

-- Ensure no SchemaBound Security Policy blocks dbt rebuilds
IF EXISTS (SELECT 1 FROM sys.security_policies WHERE name = 'StateFilterPolicy' AND schema_id = SCHEMA_ID('Security'))
    DROP SECURITY POLICY [Security].[StateFilterPolicy];
GO

-- ============================================================================
-- PART A: METADATA TABLES (Roles, Mask Patterns, Target Tables, State RLS)
-- ============================================================================

-- 1. State RLS Mapping Table (Zero-trust: only listed users/admins see rows)
IF OBJECT_ID('[Security].[UserStateAccess]', 'U') IS NULL
BEGIN
    CREATE TABLE [Security].[UserStateAccess] (
        UserPrincipalName VARCHAR(255) NOT NULL,
        AllowedState      VARCHAR(100) NOT NULL
    );
END
GO

-- Register current deploying Workspace Admin with 'ALL' access (Fabric DW Admin returns IS_ROLEMEMBER('db_owner') = 0)
IF NOT EXISTS (SELECT 1 FROM [Security].[UserStateAccess] WHERE UserPrincipalName = USER_NAME())
BEGIN
    INSERT INTO [Security].[UserStateAccess] (UserPrincipalName, AllowedState)
    VALUES (USER_NAME(), 'ALL');
END
GO

-- 2. Dynamic Role Masking Policy (Add new roles here tomorrow -> 0 code changes!)
IF OBJECT_ID('[Governance].[RoleMaskingPolicy]', 'U') IS NOT NULL
    DROP TABLE [Governance].[RoleMaskingPolicy];
GO
CREATE TABLE [Governance].[RoleMaskingPolicy] (
    RoleId          INT          NOT NULL,
    RoleName        VARCHAR(60)  NOT NULL,
    PriorityOrder   INT          NOT NULL, -- Lower number checked first in CASE
    MaskTier        VARCHAR(20)  NOT NULL, -- 'UNMASKED', 'PARTIAL', 'FULL_MASK'
    BypassStateRLS  BIT          NOT NULL, -- 1 = All states, 0 = Filtered by UserStateAccess
    IsActive        BIT          NOT NULL
);
INSERT INTO [Governance].[RoleMaskingPolicy] VALUES
(1, 'Role_Clinician_Unmasked',   1, 'UNMASKED',  1, 1),
(2, 'Role_CareCoord_PartialPII', 2, 'PARTIAL',   0, 1),
(3, 'Role_BI_Deidentified',      3, 'FULL_MASK', 0, 1);
GO

-- 3. Masking Pattern Catalog (Reusable masking SQL formulas per PII Category)
IF OBJECT_ID('[Governance].[MaskPatternCatalog]', 'U') IS NOT NULL
    DROP TABLE [Governance].[MaskPatternCatalog];
GO
CREATE TABLE [Governance].[MaskPatternCatalog] (
    MaskCategory  VARCHAR(30)  NOT NULL,
    PartialExpr   VARCHAR(300) NOT NULL, -- Use {col} placeholder
    FullMaskExpr  VARCHAR(300) NOT NULL
);
INSERT INTO [Governance].[MaskPatternCatalog] VALUES
('NAME',      'CONCAT(LEFT(COALESCE(CAST({col} AS VARCHAR(255)), ''''), 1), ''****'')',                                '''***MASKED***'''),
('DOB',       'CONCAT(LEFT(COALESCE(CAST({col} AS VARCHAR(255)), ''''), 4), ''-XX-XX'')',                              '''XXXX-XX-XX'''),
('ADDRESS',   '''***MASKED***''',                                                                                      '''***MASKED***'''),
('ZIP',       'CONCAT(LEFT(COALESCE(CAST({col} AS VARCHAR(255)), ''''), 2), ''XXX'')',                                 '''XXXXX'''),
('CONTACT',   'CONCAT(LEFT(COALESCE(CAST({col} AS VARCHAR(255)), ''''), 2), ''***'', RIGHT(COALESCE(CAST({col} AS VARCHAR(255)), ''''), 4))', '''***MASKED***'''),
('MEMBER_ID', 'CONCAT(''XXXXXX'', RIGHT(COALESCE(CAST({col} AS VARCHAR(255)), ''''), 2))',                             '''***MASKED***''');
GO

-- 4. Governed Target Table Registry (Add new Gold/Silver tables here -> auto view!)
IF OBJECT_ID('[Governance].[GovernedTableRegistry]', 'U') IS NOT NULL
    DROP TABLE [Governance].[GovernedTableRegistry];
GO
CREATE TABLE [Governance].[GovernedTableRegistry] (
    GovernedId       INT          NOT NULL,
    SourceSchema     VARCHAR(50)  NOT NULL,
    SourceTable      VARCHAR(100) NOT NULL,
    GovernedViewName VARCHAR(100) NOT NULL,
    RlsFilterColumn  VARCHAR(100) NULL, -- e.g. 'address_state' (NULL = no RLS filter)
    IsActive         BIT          NOT NULL
);
INSERT INTO [Governance].[GovernedTableRegistry] VALUES
(1, 'Gold', 'Patient360',              'vw_Patient360_Governed',   'address_state', 1),
(2, 'Gold', 'ClinicalRiskAndCareGaps', 'vw_ClinicalRisk_Governed', 'address_state', 1);
GO

-- 5. PII Classification Catalog (Links columns to MaskCategory)
IF OBJECT_ID('[Governance].[PiiClassificationCatalog]', 'U') IS NOT NULL
    DROP TABLE [Governance].[PiiClassificationCatalog];
GO
CREATE TABLE [Governance].[PiiClassificationCatalog] (
    SchemaName      VARCHAR(50)  NOT NULL,
    TableName       VARCHAR(100) NOT NULL,
    ColumnName      VARCHAR(100) NOT NULL,
    SensitivityTag  VARCHAR(50)  NOT NULL, -- DIRECT_PII, QUASI_IDENTIFIER
    HipaaIdentifier VARCHAR(100) NOT NULL,
    MaskCategory    VARCHAR(30)  NOT NULL  -- Joins to MaskPatternCatalog
);
INSERT INTO [Governance].[PiiClassificationCatalog] VALUES
('Gold', 'Patient360',              'full_name',            'DIRECT_PII',       'HIPAA Name',           'NAME'),
('Gold', 'Patient360',              'name_family',          'DIRECT_PII',       'HIPAA Family Name',    'NAME'),
('Gold', 'Patient360',              'name_given',           'DIRECT_PII',       'HIPAA Given Name',     'NAME'),
('Gold', 'Patient360',              'birth_date',           'QUASI_IDENTIFIER', 'HIPAA Date of Birth',  'DOB'),
('Gold', 'Patient360',              'address_line',         'DIRECT_PII',       'HIPAA Street Address', 'ADDRESS'),
('Gold', 'Patient360',              'address_postalcode',   'QUASI_IDENTIFIER', 'HIPAA ZIP Code',       'ZIP'),
('Gold', 'Patient360',              'phone_or_email',       'DIRECT_PII',       'HIPAA Phone & Email',  'CONTACT'),
('Gold', 'Patient360',              'subscriber_member_id', 'DIRECT_PII',       'HIPAA Beneficiary ID', 'MEMBER_ID'),
('Gold', 'ClinicalRiskAndCareGaps', 'patient_name',         'DIRECT_PII',       'HIPAA Name',           'NAME'),
('Gold', 'ClinicalRiskAndCareGaps', 'phone_or_email',       'DIRECT_PII',       'HIPAA Phone & Email',  'CONTACT');
GO

-- 6. Role Access Matrix & HIPAA Compliance Mapping
IF OBJECT_ID('[Governance].[RoleAccessMatrix]', 'U') IS NOT NULL
    DROP TABLE [Governance].[RoleAccessMatrix];
GO
CREATE TABLE [Governance].[RoleAccessMatrix] (
    RoleName        VARCHAR(60)  NOT NULL,
    MedallionLayer  VARCHAR(30)  NOT NULL,
    TargetObjects   VARCHAR(200) NOT NULL,
    AccessLevel     VARCHAR(50)  NOT NULL,
    BusinessPurpose VARCHAR(250) NOT NULL
);
INSERT INTO [Governance].[RoleAccessMatrix] VALUES
('db_owner / DataEngineer',    'Bronze / Silver / Gold', 'All Lakehouse & Warehouse Tables',        'READ_WRITE_UNMASKED', 'Ingestion, dbt transforms, DLQ triage & FinOps'),
('Role_Clinician_Unmasked',    'Gold (Governed Views)',  'GovernedTableRegistry Active Views',      'READ_UNMASKED',       'Direct clinical care & patient outreach'),
('Role_CareCoord_PartialPII',  'Gold (Governed Views)',  'GovernedTableRegistry Active Views',      'READ_PARTIAL_MASKED', 'State-scoped care-gap follow-up (RLS + partial PII)'),
('Role_BI_Deidentified',       'Gold (Governed Views)',  'GovernedTableRegistry Active Views',      'READ_DEIDENTIFIED',   'Executive Power BI & GenAI Data Agent analytics');
GO

IF OBJECT_ID('[Governance].[HipaaComplianceMap]', 'U') IS NOT NULL
    DROP TABLE [Governance].[HipaaComplianceMap];
GO
CREATE TABLE [Governance].[HipaaComplianceMap] (
    ControlId         VARCHAR(30)  NOT NULL,
    RegulationArea    VARCHAR(100) NOT NULL,
    FabricObject      VARCHAR(200) NOT NULL,
    EnforcementStatus VARCHAR(30)  NOT NULL
);
INSERT INTO [Governance].[HipaaComplianceMap] VALUES
('HIPAA-164.514-DEID', 'Safe Harbor PHI Masking',       'Governance.sp_GenerateGovernedViews -> Gold.vw_*', 'ACTIVE'),
('HIPAA-164.312-AC',   'Dynamic RBAC & State RLS',      'Governance.RoleMaskingPolicy + UserStateAccess',   'ACTIVE'),
('HIPAA-164.312-AU',   'Audit & Data Lineage Tracking', 'HackathonLh.dbo.DataLineageAudit & SqlHackathon',  'ACTIVE'),
('HIPAA-164.312-DI',   'Data Integrity & Quarantine',   'Enterprise_DeadLetterQueue & Pillar 8 Breaker',    'ACTIVE'),
('HIPAA-164.308-RP',   'Replay & Recovery Readiness',   'SqlHackathon.Log.sp_TriggerBackfillReplay',        'ACTIVE');
GO

-- ============================================================================
-- PART B: DYNAMIC VIEW & PERMISSION GENERATOR STORED PROCEDURE
-- Reads Roles + MaskPatterns + PiiCatalog + GovernedTableRegistry at runtime!
-- ============================================================================
CREATE OR ALTER PROCEDURE [Governance].[sp_GenerateGovernedViews]
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @UnmaskedCheck VARCHAR(MAX);
    DECLARE @PartialCheck  VARCHAR(MAX);
    DECLARE @RlsBypassCheck VARCHAR(MAX);
    DECLARE @CreateRoleSql VARCHAR(MAX);

    -- 1. Build dynamic role predicates from RoleMaskingPolicy
    SELECT @UnmaskedCheck = COALESCE(
        STRING_AGG(CAST('IS_ROLEMEMBER(''' + RoleName + ''') = 1' AS VARCHAR(MAX)), ' OR '),
        '1 = 0'
    )
    FROM [Governance].[RoleMaskingPolicy]
    WHERE IsActive = 1 AND MaskTier = 'UNMASKED';

    SET @UnmaskedCheck = @UnmaskedCheck +
        ' OR EXISTS (SELECT 1 FROM [Security].[UserStateAccess] adm WHERE adm.UserPrincipalName = USER_NAME() AND adm.AllowedState = ''ALL'')';

    SELECT @PartialCheck = STRING_AGG(CAST('IS_ROLEMEMBER(''' + RoleName + ''') = 1' AS VARCHAR(MAX)), ' OR ')
    FROM [Governance].[RoleMaskingPolicy]
    WHERE IsActive = 1 AND MaskTier = 'PARTIAL';

    SELECT @RlsBypassCheck = COALESCE(
        STRING_AGG(CAST('IS_ROLEMEMBER(''' + RoleName + ''') = 1' AS VARCHAR(MAX)), ' OR '),
        '1 = 0'
    )
    FROM [Governance].[RoleMaskingPolicy]
    WHERE IsActive = 1 AND BypassStateRLS = 1;

    -- 2. Auto-create any missing DB roles safely via TRY/CATCH (avoids sys.database_principals join)
    DECLARE @RoleIdx INT = 1, @MaxRoleIdx INT = 0, @RoleNameLoop VARCHAR(60), @RoleSql VARCHAR(200);
    SELECT @MaxRoleIdx = COALESCE(MAX(RoleId), 0) FROM [Governance].[RoleMaskingPolicy] WHERE IsActive = 1;

    WHILE @RoleIdx <= @MaxRoleIdx
    BEGIN
        SET @RoleNameLoop = NULL;
        SELECT @RoleNameLoop = RoleName FROM [Governance].[RoleMaskingPolicy] WHERE IsActive = 1 AND RoleId = @RoleIdx;
        IF @RoleNameLoop IS NOT NULL
        BEGIN
            BEGIN TRY
                SET @RoleSql = 'CREATE ROLE ' + QUOTENAME(@RoleNameLoop) + ';';
                EXEC(@RoleSql);
            END TRY
            BEGIN CATCH
                -- Role already exists; ignore
            END CATCH
        END
        SET @RoleIdx = @RoleIdx + 1;
    END

    -- 3. Generate Governed Views & DENY/GRANT permissions per active table
    DECLARE @CurrId INT = 1, @MaxId INT = 0;
    DECLARE @SrcSchema VARCHAR(50), @SrcTable VARCHAR(100), @ViewName VARCHAR(100), @RlsCol VARCHAR(100);
    DECLARE @RawCols VARCHAR(MAX), @ColList VARCHAR(MAX), @ViewSql VARCHAR(MAX), @PermSql VARCHAR(MAX);

    SELECT @MaxId = COALESCE(MAX(GovernedId), 0)
    FROM [Governance].[GovernedTableRegistry]
    WHERE IsActive = 1;

    WHILE @CurrId <= @MaxId
    BEGIN
        SET @SrcTable = NULL;
        SELECT
            @SrcSchema = SourceSchema,
            @SrcTable  = SourceTable,
            @ViewName  = GovernedViewName,
            @RlsCol    = RlsFilterColumn
        FROM [Governance].[GovernedTableRegistry]
        WHERE IsActive = 1 AND GovernedId = @CurrId;

        IF @SrcTable IS NOT NULL
        BEGIN
            -- Step 3a: Read column names alone from INFORMATION_SCHEMA (control node -> scalar string)
            SET @RawCols = NULL;
            SELECT @RawCols = STRING_AGG(CAST(COLUMN_NAME AS VARCHAR(MAX)), ',') WITHIN GROUP (ORDER BY ORDINAL_POSITION)
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = @SrcSchema
              AND TABLE_NAME   = @SrcTable;

            -- Step 3b: Join STRING_SPLIT(@RawCols) with Governance tables (pure distributed query)
            SET @ColList = NULL;
            IF @RawCols IS NOT NULL
            BEGIN
                SELECT @ColList = STRING_AGG(
                    CAST(
                        CASE
                            WHEN p.ColumnName IS NULL THEN 't.' + QUOTENAME(TRIM(s.value))
                            ELSE
                                'CASE WHEN IS_ROLEMEMBER(''db_owner'') = 1 OR ' + @UnmaskedCheck +
                                ' THEN CAST(t.' + QUOTENAME(TRIM(s.value)) + ' AS VARCHAR(255))' +
                                CASE
                                    WHEN @PartialCheck IS NOT NULL THEN
                                        ' WHEN ' + @PartialCheck + ' THEN ' + REPLACE(mp.PartialExpr, '{col}', 't.' + QUOTENAME(TRIM(s.value)))
                                    ELSE ''
                                END +
                                ' ELSE ' + REPLACE(mp.FullMaskExpr, '{col}', 't.' + QUOTENAME(TRIM(s.value))) +
                                ' END AS ' + QUOTENAME(TRIM(s.value))
                        END
                    AS VARCHAR(MAX)),
                    ', '
                )
                FROM STRING_SPLIT(@RawCols, ',') s
                LEFT JOIN [Governance].[PiiClassificationCatalog] p
                    ON  p.SchemaName = @SrcSchema
                    AND p.TableName  = @SrcTable
                    AND p.ColumnName = TRIM(s.value)
                LEFT JOIN [Governance].[MaskPatternCatalog] mp
                    ON  mp.MaskCategory = p.MaskCategory;
            END

            IF @ColList IS NOT NULL
            BEGIN
                SET @ViewSql =
                    'CREATE OR ALTER VIEW ' + QUOTENAME(@SrcSchema) + '.' + QUOTENAME(@ViewName) + ' AS ' +
                    'SELECT ' + @ColList + ' FROM ' + QUOTENAME(@SrcSchema) + '.' + QUOTENAME(@SrcTable) + ' t';

                IF @RlsCol IS NOT NULL
                BEGIN
                    SET @ViewSql = @ViewSql +
                        ' WHERE IS_ROLEMEMBER(''db_owner'') = 1 OR ' + @RlsBypassCheck +
                        ' OR EXISTS (SELECT 1 FROM [Security].[UserStateAccess] u ' +
                        'WHERE u.UserPrincipalName = USER_NAME() AND (u.AllowedState = t.' + QUOTENAME(@RlsCol) + ' OR u.AllowedState = ''ALL''))';
                END

                EXEC(@ViewSql);

                -- Apply DENY base + GRANT view in one set-based batch
                SET @PermSql = NULL;
                SELECT @PermSql = STRING_AGG(
                    CAST(
                        CASE WHEN MaskTier <> 'UNMASKED'
                            THEN 'DENY SELECT ON ' + QUOTENAME(@SrcSchema) + '.' + QUOTENAME(@SrcTable) + ' TO ' + QUOTENAME(RoleName) + '; '
                            ELSE ''
                        END +
                        'GRANT SELECT ON ' + QUOTENAME(@SrcSchema) + '.' + QUOTENAME(@ViewName) + ' TO ' + QUOTENAME(RoleName) + ';'
                    AS VARCHAR(MAX)),
                    ' '
                )
                FROM [Governance].[RoleMaskingPolicy]
                WHERE IsActive = 1;

                IF @PermSql IS NOT NULL
                    EXEC(@PermSql);
            END
        END

        SET @CurrId = @CurrId + 1;
    END
END
GO

-- ============================================================================
-- PART C: UNIFIED GOVERNANCE SUMMARY VIEW & INITIAL EXECUTION
-- ============================================================================
CREATE OR ALTER VIEW [Governance].[vw_GovernanceSummary]
AS
SELECT 'Active_RBAC_Roles'        AS MetricName, COUNT(*) AS MetricValue FROM [Governance].[RoleMaskingPolicy] WHERE IsActive = 1
UNION ALL
SELECT 'Governed_Target_Tables'   AS MetricName, COUNT(*) AS MetricValue FROM [Governance].[GovernedTableRegistry] WHERE IsActive = 1
UNION ALL
SELECT 'Classified_PII_Columns'   AS MetricName, COUNT(*) AS MetricValue FROM [Governance].[PiiClassificationCatalog]
UNION ALL
SELECT 'Active_HIPAA_Controls'    AS MetricName, COUNT(*) AS MetricValue FROM [Governance].[HipaaComplianceMap] WHERE EnforcementStatus = 'ACTIVE'
UNION ALL
SELECT 'State_RLS_Assignments'    AS MetricName, COUNT(*) AS MetricValue FROM [Security].[UserStateAccess];
GO

-- Execute the metadata generator now to build all Governed Views & permissions
EXEC [Governance].[sp_GenerateGovernedViews];
GO

-- Verify Governance Summary
SELECT * FROM [Governance].[vw_GovernanceSummary];
GO
