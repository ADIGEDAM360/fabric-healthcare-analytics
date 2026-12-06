-- Consolidated Silver Contract Shield Views for HackathonWH (Pillar 6)
-- Run once in HackathonWH Query Editor before running DBT_FHIR

-- =============================================================================
-- FILE    : dim_patient.sql
-- LAYER   : Silver (Governed Contract Shield View)
-- SOURCE  : HackathonLh.dbo.Patient
-- TARGET  : Silver.dim_patient (Consumed by dbt model Silver/Patient.sql)
-- =============================================================================

CREATE OR ALTER VIEW Silver.dim_patient AS
WITH base AS (
    SELECT
        entry_resource_id                                      AS patient_id,
        entry_resource_name_family                             AS name_family,
        entry_resource_name_given                              AS name_given,
        CONCAT(ISNULL(entry_resource_name_given,''), ' ', ISNULL(entry_resource_name_family,'')) AS full_name,
        entry_resource_gender                                  AS gender,
        entry_resource_birthdate                               AS birth_date,
        entry_resource_address_use                             AS address_use,
        entry_resource_address_line                            AS address_line,
        entry_resource_address_city                            AS address_city,
        entry_resource_address_state                           AS address_state,
        entry_resource_address_postalcode                      AS address_postalcode,
        CAST(NULL AS VARCHAR(50))                              AS address_country,
        entry_resource_address_text                            AS address_text,
        entry_resource_telecom_system                          AS telecom_system,
        entry_resource_telecom_use                             AS telecom_use,
        entry_resource_telecom_value                           AS telecom_value,
        CAST(entry_resource_telecom_value AS VARCHAR(100))     AS telecom_phone,
        CAST(NULL AS VARCHAR(100))                             AS telecom_email,
        CAST('U' AS VARCHAR(50))                               AS marital_status_code,
        CAST('Unmarried/Unknown' AS VARCHAR(100))              AS marital_status_display,
        CAST(entry_resource_meta_lastupdated AS DATE)          AS effective_start_date,
        CAST(
            LEAD(entry_resource_meta_lastupdated) OVER (
                PARTITION BY entry_resource_id
                ORDER BY entry_resource_meta_lastupdated
            ) AS DATE
        )                                                      AS effective_end_date_raw,
        entry_resource_meta_lastupdated                        AS meta_lastupdated,
        ISNULL(entry_resource_meta_source, 'HAPI FHIR')        AS meta_source,
        ISNULL(entry_resource_meta_versionid, '1')             AS meta_versionid,
        ISNULL(entry_resource_resourcetype, 'Patient')         AS resource_type,
        ISNULL(entry_search_mode, 'match')                     AS search_mode,
        ISNULL(entry_fullurl, 'https://hapi.fhir.org/baseR4/Patient/' + entry_resource_id) AS full_url,
        ROW_NUMBER() OVER (
            PARTITION BY entry_resource_id
            ORDER BY entry_resource_meta_lastupdated DESC
        )                                                      AS version_rank
    FROM HackathonLh.dbo.Patient
    WHERE entry_resource_id IS NOT NULL
)
SELECT
    CONVERT(
        VARCHAR(64),
        HASHBYTES('SHA2_256',
            ISNULL(patient_id, '') + '|' + ISNULL(CONVERT(VARCHAR(30), meta_lastupdated, 126), '')
        ), 2
    )                                                          AS patient_sk,
    patient_id,
    name_family,
    name_given,
    full_name,
    gender,
    birth_date,
    address_use,
    address_line,
    address_city,
    address_state,
    address_postalcode,
    address_country,
    address_text,
    telecom_system,
    telecom_use,
    telecom_value,
    telecom_phone,
    telecom_email,
    marital_status_code,
    marital_status_display,
    effective_start_date,
    DATEADD(DAY, -1, effective_end_date_raw)                   AS effective_end_date,
    CASE WHEN effective_end_date_raw IS NULL THEN 1 ELSE 0 END AS is_current,
    version_rank,
    meta_lastupdated,
    meta_source,
    meta_versionid,
    resource_type,
    search_mode,
    full_url,
    GETUTCDATE()                                               AS Silver_loaded_at,
    GETUTCDATE()                                               AS silver_loaded_at
FROM base;
GO

-- =============================================================================
-- FILE    : dim_coverage.sql
-- LAYER   : Silver (Governed Contract Shield View)
-- SOURCE  : HackathonLh.dbo.Coverage
-- TARGET  : Silver.dim_coverage (Consumed by dbt model Silver/Coverage.sql)
-- =============================================================================

CREATE OR ALTER VIEW Silver.dim_coverage AS
WITH base AS (
    SELECT
        entry_resource_id                                      AS coverage_id,
        REPLACE(entry_resource_beneficiary_reference, 'Patient/', '') AS patient_id,
        entry_resource_beneficiary_display                     AS beneficiary_display,
        REPLACE(entry_resource_subscriber_reference, 'Patient/', '') AS subscriber_id,
        entry_resource_subscriber_display                      AS subscriber_display,
        entry_resource_subscriberid                            AS subscriber_member_id,
        REPLACE(entry_resource_payor_reference, 'Organization/', '') AS payor_org_id,
        entry_resource_payor_display                           AS payor_display,
        CAST('urn:fhir:payor' AS VARCHAR(128))                 AS payor_identifier_system,
        REPLACE(entry_resource_payor_reference, 'Organization/', '') AS payor_identifier_value,
        entry_resource_status                                  AS coverage_status,
        CAST(1 AS INT)                                         AS coverage_order,
        CAST('In-Network' AS VARCHAR(64))                      AS network,
        entry_resource_type_coding_code                        AS type_code,
        entry_resource_type_coding_display                     AS type_display,
        CAST('urn:fhir:coverage-type' AS VARCHAR(128))         AS type_system,
        entry_resource_type_coding_display                     AS type_text,
        CAST('group' AS VARCHAR(64))                           AS class_type_code,
        CAST('Group Plan' AS VARCHAR(128))                     AS class_type_display,
        entry_resource_class_value                             AS class_value,
        entry_resource_class_name                              AS class_name,
        entry_resource_relationship_coding_code                AS relationship_code,
        CAST('Self' AS VARCHAR(64))                            AS relationship_display,
        entry_resource_period_start                            AS period_start,
        entry_resource_period_end                              AS period_end,
        CAST('urn:fhir:coverage' AS VARCHAR(128))              AS identifier_system,
        entry_resource_id                                      AS identifier_value,
        CAST('MB' AS VARCHAR(64))                              AS identifier_type_code,
        CAST('Member ID' AS VARCHAR(128))                      AS identifier_type_text,
        CAST(entry_resource_meta_lastupdated AS DATE)          AS effective_start_date,
        CAST(
            LEAD(entry_resource_meta_lastupdated) OVER (
                PARTITION BY entry_resource_id
                ORDER BY entry_resource_meta_lastupdated
            ) AS DATE
        )                                                      AS effective_end_date_raw,
        entry_resource_meta_lastupdated                        AS meta_lastupdated,
        CAST('HAPI FHIR' AS VARCHAR(50))                       AS meta_source,
        CAST('1' AS VARCHAR(50))                               AS meta_versionid,
        CAST('https://hl7.org/fhir/R4/coverage.html' AS VARCHAR(128)) AS meta_profile,
        CAST('Coverage' AS VARCHAR(50))                        AS resource_type,
        CAST('match' AS VARCHAR(50))                           AS search_mode,
        CAST('https://hapi.fhir.org/baseR4/Coverage/' + entry_resource_id AS VARCHAR(256)) AS full_url,
        ROW_NUMBER() OVER (
            PARTITION BY entry_resource_id
            ORDER BY entry_resource_meta_lastupdated DESC
        )                                                      AS version_rank
    FROM HackathonLh.dbo.Coverage
    WHERE entry_resource_id IS NOT NULL
)
SELECT
    CONVERT(
        VARCHAR(64),
        HASHBYTES('SHA2_256',
            ISNULL(coverage_id, '') + '|' + ISNULL(CONVERT(VARCHAR(30), meta_lastupdated, 126), '')
        ), 2
    )                                                          AS coverage_sk,
    coverage_id,
    patient_id,
    beneficiary_display,
    subscriber_id,
    subscriber_display,
    subscriber_member_id,
    payor_org_id,
    payor_display,
    payor_identifier_system,
    payor_identifier_value,
    coverage_status,
    coverage_order,
    network,
    type_code,
    type_display,
    type_system,
    type_text,
    class_type_code,
    class_type_display,
    class_value,
    class_name,
    relationship_code,
    relationship_display,
    period_start,
    period_end,
    identifier_system,
    identifier_value,
    identifier_type_code,
    identifier_type_text,
    effective_start_date,
    DATEADD(DAY, -1, effective_end_date_raw)                   AS effective_end_date,
    CASE WHEN effective_end_date_raw IS NULL THEN 1 ELSE 0 END AS is_current,
    version_rank,
    meta_lastupdated,
    meta_source,
    meta_versionid,
    meta_profile,
    resource_type,
    search_mode,
    full_url,
    GETUTCDATE()                                               AS Silver_loaded_at,
    GETUTCDATE()                                               AS silver_loaded_at
FROM base;
GO

-- =============================================================================
-- FILE    : dim_organization.sql
-- LAYER   : Silver (Governed Contract Shield View)
-- SOURCE  : HackathonLh.dbo.Organization
-- TARGET  : Silver.dim_organization (Consumed by dbt model Silver/Organization.sql)
-- =============================================================================

CREATE OR ALTER VIEW Silver.dim_organization AS
WITH base AS (
    SELECT
        entry_resource_id                                      AS org_id,
        entry_resource_name                                    AS org_name,
        entry_resource_alias                                   AS org_alias,
        entry_resource_active                                  AS is_active,
        entry_resource_active                                  AS org_active,
        entry_resource_language                                AS language,
        entry_resource_type_coding_code                        AS type_code,
        entry_resource_type_coding_display                     AS type_display,
        entry_resource_type_coding_system                      AS type_system,
        entry_resource_type_text                               AS type_text,
        entry_resource_address_use                             AS address_use,
        entry_resource_address_type                            AS address_type,
        entry_resource_address_text                            AS address_text,
        entry_resource_address_line                            AS address_line,
        entry_resource_address_city                            AS address_city,
        entry_resource_address_district                        AS address_district,
        entry_resource_address_state                           AS address_state,
        entry_resource_address_postalcode                      AS address_postalcode,
        entry_resource_address_country                         AS address_country,
        entry_resource_telecom_system                          AS telecom_system,
        entry_resource_telecom_use                             AS telecom_use,
        entry_resource_telecom_value                           AS telecom_value,
        CAST(entry_resource_telecom_value AS VARCHAR(100))     AS telecom_phone,
        entry_resource_telecom_rank                            AS telecom_rank,
        CAST(NULL AS VARCHAR(100))                             AS parent_org_id,
        CAST(NULL AS VARCHAR(200))                             AS parent_org_display,
        CAST(entry_resource_meta_lastupdated AS DATE)          AS effective_start_date,
        CAST(
            LEAD(entry_resource_meta_lastupdated) OVER (
                PARTITION BY entry_resource_id
                ORDER BY entry_resource_meta_lastupdated
            ) AS DATE
        )                                                      AS effective_end_date_raw,
        entry_resource_meta_lastupdated                        AS meta_lastupdated,
        CAST('HAPI FHIR' AS VARCHAR(50))                       AS meta_source,
        ISNULL(entry_resource_meta_versionid, '1')             AS meta_versionid,
        CAST('Organization' AS VARCHAR(50))                    AS resource_type,
        CAST('match' AS VARCHAR(50))                           AS search_mode,
        CAST('https://hapi.fhir.org/baseR4/Organization/' + entry_resource_id AS VARCHAR(256)) AS full_url,
        ROW_NUMBER() OVER (
            PARTITION BY entry_resource_id
            ORDER BY entry_resource_meta_lastupdated DESC
        )                                                      AS version_rank
    FROM HackathonLh.dbo.Organization
    WHERE entry_resource_id IS NOT NULL
)
SELECT
    CONVERT(
        VARCHAR(64),
        HASHBYTES('SHA2_256',
            ISNULL(org_id, '') + '|' + ISNULL(CONVERT(VARCHAR(30), meta_lastupdated, 126), '')
        ), 2
    )                                                          AS org_sk,
    org_id,
    org_name,
    org_alias,
    is_active,
    org_active,
    language,
    type_code,
    type_display,
    type_system,
    type_text,
    address_use,
    address_type,
    address_text,
    address_line,
    address_city,
    address_district,
    address_state,
    address_postalcode,
    address_country,
    telecom_system,
    telecom_use,
    telecom_value,
    telecom_phone,
    telecom_rank,
    parent_org_id,
    parent_org_display,
    effective_start_date,
    DATEADD(DAY, -1, effective_end_date_raw)                   AS effective_end_date,
    CASE WHEN effective_end_date_raw IS NULL THEN 1 ELSE 0 END AS is_current,
    version_rank,
    meta_lastupdated,
    meta_source,
    meta_versionid,
    resource_type,
    search_mode,
    full_url,
    GETUTCDATE()                                               AS Silver_loaded_at,
    GETUTCDATE()                                               AS silver_loaded_at
FROM base;
GO

-- =============================================================================
-- FILE    : fact_claim.sql
-- LAYER   : Silver (Governed Contract Shield View)
-- SOURCE  : HackathonLh.dbo.Claim
-- TARGET  : Silver.fact_claim (Consumed by dbt model Silver/Claim.sql)
-- =============================================================================

CREATE OR ALTER VIEW Silver.fact_claim AS
WITH base AS (
    SELECT
        entry_resource_id                                      AS claim_id,
        REPLACE(entry_resource_patient_reference, 'Patient/', '') AS patient_id,
        REPLACE(entry_resource_provider_reference, 'Practitioner/', '') AS provider_id,
        entry_resource_provider_display                        AS provider_display,
        CAST('urn:fhir:provider' AS VARCHAR(128))              AS provider_identifier_system,
        REPLACE(entry_resource_provider_reference, 'Practitioner/', '') AS provider_identifier_value,
        REPLACE(entry_resource_insurer_reference, 'Organization/', '') AS insurer_org_id,
        entry_resource_insurer_display                         AS insurer_display,
        REPLACE(entry_resource_facility_reference, 'Location/', '') AS facility_id,
        CAST('Main Hospital Campus' AS VARCHAR(128))           AS facility_display,
        REPLACE(entry_resource_insurance_coverage_reference, 'Coverage/', '') AS coverage_id,
        CAST('Primary Health Coverage' AS VARCHAR(128))        AS coverage_display,
        CAST(1 AS BIT)                                         AS insurance_focal,
        CAST(1 AS INT)                                         AS insurance_sequence,
        CAST('urn:fhir:insurance' AS VARCHAR(128))             AS insurance_identifier_system,
        REPLACE(entry_resource_insurance_coverage_reference, 'Coverage/', '') AS insurance_identifier_value,
        CAST(NULL AS VARCHAR(128))                             AS prescription_reference,
        entry_resource_status                                  AS claim_status,
        entry_resource_use                                     AS claim_use,
        CAST('institutional' AS VARCHAR(64))                   AS type_code,
        CAST('Institutional' AS VARCHAR(128))                  AS type_display,
        CAST('Hospital Inpatient/Outpatient' AS VARCHAR(128))  AS type_text,
        CAST('normal' AS VARCHAR(64))                          AS subtype_code,
        CAST('Normal Claim' AS VARCHAR(128))                   AS subtype_text,
        CAST('normal' AS VARCHAR(64))                          AS priority_code,
        CAST('Normal' AS VARCHAR(128))                         AS priority_display,
        CAST('provider' AS VARCHAR(64))                        AS payee_type_code,
        entry_resource_created                                 AS claim_created_date,
        entry_resource_billableperiod_start                    AS billable_period_start,
        entry_resource_billableperiod_end                      AS billable_period_end,
        entry_resource_total_value                             AS total_amount,
        entry_resource_total_currency                          AS total_currency,
        CAST('urn:fhir:claim' AS VARCHAR(128))                 AS identifier_system,
        entry_resource_id                                      AS identifier_value,
        entry_resource_meta_lastupdated                        AS meta_lastupdated,
        CAST('HAPI FHIR' AS VARCHAR(50))                       AS meta_source,
        CAST('1' AS VARCHAR(50))                               AS meta_versionid,
        CAST('Claim' AS VARCHAR(50))                           AS resource_type,
        CAST('match' AS VARCHAR(50))                           AS search_mode,
        CAST('https://hapi.fhir.org/baseR4/Claim/' + entry_resource_id AS VARCHAR(256)) AS full_url,
        ROW_NUMBER() OVER (
            PARTITION BY entry_resource_id
            ORDER BY entry_resource_meta_lastupdated DESC
        )                                                      AS version_rank
    FROM HackathonLh.dbo.Claim
    WHERE entry_resource_id IS NOT NULL
)
SELECT
    CONVERT(
        VARCHAR(64),
        HASHBYTES('SHA2_256',
            ISNULL(claim_id, '') + '|' + ISNULL(CONVERT(VARCHAR(30), meta_lastupdated, 126), '')
        ), 2
    )                                                          AS claim_sk,
    claim_id,
    patient_id,
    provider_id,
    provider_display,
    provider_identifier_system,
    provider_identifier_value,
    insurer_org_id,
    insurer_display,
    facility_id,
    facility_display,
    coverage_id,
    coverage_display,
    insurance_focal,
    insurance_sequence,
    insurance_identifier_system,
    insurance_identifier_value,
    prescription_reference,
    claim_status,
    claim_use,
    type_code,
    type_display,
    type_text,
    subtype_code,
    subtype_text,
    priority_code,
    priority_display,
    payee_type_code,
    claim_created_date,
    billable_period_start,
    billable_period_end,
    total_amount,
    total_currency,
    identifier_system,
    identifier_value,
    CASE WHEN version_rank = 1 THEN 1 ELSE 0 END              AS is_latest,
    version_rank,
    meta_lastupdated,
    meta_source,
    meta_versionid,
    resource_type,
    search_mode,
    full_url,
    GETUTCDATE()                                               AS Silver_loaded_at,
    GETUTCDATE()                                               AS silver_loaded_at
FROM base;
GO

-- --------------------------------------------------------------------------
-- 3.  CLAIM DIAGNOSIS  –  helper view (normalised diagnosis codes per claim)
-- --------------------------------------------------------------------------
CREATE OR ALTER VIEW Silver.fact_claim_diagnosis AS
SELECT
    entry_resource_id                                              AS claim_id,
    entry_resource_diagnosis_sequence                              AS diagnosis_sequence,
    entry_resource_diagnosis_diagnosiscodeableconcept_coding_code  AS diagnosis_code,
    entry_resource_diagnosis_diagnosiscodeableconcept_coding_display AS diagnosis_display,
    entry_resource_diagnosis_diagnosiscodeableconcept_coding_system AS diagnosis_system,
    entry_resource_diagnosis_type_coding_code                      AS diagnosis_type_code,
    entry_resource_diagnosis_type_coding_system                    AS diagnosis_type_system,
    CAST(NULL AS VARCHAR(128))                                     AS condition_id,
    entry_resource_meta_lastupdated                                AS meta_lastupdated
FROM HackathonLh.dbo.Claim
WHERE entry_resource_id               IS NOT NULL
  AND entry_resource_diagnosis_sequence IS NOT NULL;

GO

-- --------------------------------------------------------------------------
-- 2.  CLAIM LINE ITEMS  –  Snapshot Fact (child grain)
-- --------------------------------------------------------------------------
CREATE OR ALTER VIEW Silver.fact_claim_item AS
SELECT
    -- ── Surrogate key ─────────────────────────────────────────────────────
    CONVERT(
        VARCHAR(64),
        HASHBYTES('SHA2_256',
            ISNULL(entry_resource_id,'') + '|' +
            CAST(ISNULL(entry_resource_item_sequence, 0) AS VARCHAR) + '|' +
            ISNULL(entry_resource_meta_lastupdated,'')
        ), 2
    )                                                          AS claim_item_sk,

    -- ── FK to claim header ────────────────────────────────────────────────
    entry_resource_id                                          AS claim_id,
    entry_resource_item_sequence                               AS item_sequence,

    -- ── Sequences linking back to care-team / diagnosis / procedure ───────
    CAST(NULL AS INT)                                          AS care_team_sequence,
    entry_resource_item_diagnosissequence                      AS diagnosis_sequence,
    CAST(NULL AS INT)                                          AS procedure_sequence,
    CAST(NULL AS INT)                                          AS information_sequence,

    -- ── Product / Service coding ──────────────────────────────────────────
    entry_resource_item_productorservice_coding_code           AS product_service_code,
    entry_resource_item_productorservice_coding_display        AS product_service_display,
    entry_resource_item_productorservice_coding_system         AS product_service_system,
    entry_resource_item_productorservice_text                  AS product_service_text,

    -- ── Category & Revenue codes ──────────────────────────────────────────
    CAST(NULL AS VARCHAR(64))                                  AS category_code,
    CAST(NULL AS VARCHAR(128))                                 AS category_display,
    CAST(NULL AS VARCHAR(64))                                  AS revenue_code,
    CAST(NULL AS VARCHAR(128))                                 AS revenue_code_system,

    -- ── Modifier ──────────────────────────────────────────────────────────
    CAST(NULL AS VARCHAR(64))                                  AS modifier_code,
    CAST(NULL AS VARCHAR(128))                                 AS modifier_system,

    -- ── Service location ──────────────────────────────────────────────────
    CAST(NULL AS VARCHAR(64))                                  AS location_code,
    CAST(NULL AS VARCHAR(128))                                 AS location_display,
    CAST(NULL AS VARCHAR(128))                                 AS location_ref_display,
    CAST(NULL AS VARCHAR(128))                                 AS location_ref_identifier,

    -- ── Linked encounter ──────────────────────────────────────────────────
    CAST(NULL AS VARCHAR(128))                                 AS encounter_id,

    -- ── Service dates ─────────────────────────────────────────────────────
    entry_resource_item_serviceddate                           AS serviced_date,
    CAST(NULL AS VARCHAR(64))                                  AS serviced_period_start,
    CAST(NULL AS VARCHAR(64))                                  AS serviced_period_end,

    -- ── Financial Measures ────────────────────────────────────────────────
    entry_resource_item_quantity_value                         AS quantity,
    entry_resource_item_quantity_unit                          AS quantity_unit,
    entry_resource_item_unitprice_value                        AS unit_price,
    entry_resource_item_unitprice_currency                     AS unit_price_currency,
    entry_resource_item_net_value                              AS net_amount,
    entry_resource_item_net_currency                           AS net_currency,

    -- ── Metadata ──────────────────────────────────────────────────────────
    entry_resource_meta_lastupdated                            AS meta_lastupdated,
    GETUTCDATE()                                               AS Silver_loaded_at
FROM HackathonLh.dbo.Claim
WHERE entry_resource_id         IS NOT NULL
  AND entry_resource_item_sequence IS NOT NULL;

GO

-- --------------------------------------------------------------------------
-- 4.  CLAIM PROCEDURE  –  helper view (normalised procedures per claim)
-- --------------------------------------------------------------------------
CREATE OR ALTER VIEW Silver.fact_claim_procedure AS
SELECT
    entry_resource_id                                                    AS claim_id,
    CAST(NULL AS INT)                                                    AS procedure_sequence,
    CAST(NULL AS VARCHAR(64))                                            AS procedure_code,
    CAST(NULL AS VARCHAR(256))                                           AS procedure_display,
    CAST(NULL AS VARCHAR(256))                                           AS procedure_system,
    CAST(NULL AS VARCHAR(128))                                           AS procedure_ref_id,
    CAST(NULL AS VARCHAR(64))                                            AS procedure_date,
    entry_resource_meta_lastupdated                                      AS meta_lastupdated
FROM HackathonLh.dbo.Claim
WHERE 1 = 0;

GO

-- --------------------------------------------------------------------------
-- 5.  CLAIM CARE TEAM  –  helper view (providers per claim)
-- --------------------------------------------------------------------------
CREATE OR ALTER VIEW Silver.fact_claim_care_team AS
SELECT
    entry_resource_id                                          AS claim_id,
    CAST(NULL AS INT)                                          AS care_team_sequence,
    CAST(NULL AS VARCHAR(128))                                 AS provider_id,
    CAST(NULL AS VARCHAR(256))                                 AS provider_display,
    CAST(NULL AS VARCHAR(128))                                 AS provider_identifier,
    CAST(NULL AS VARCHAR(64))                                  AS role_code,
    CAST(NULL AS VARCHAR(128))                                 AS role_display,
    entry_resource_meta_lastupdated                            AS meta_lastupdated
FROM HackathonLh.dbo.Claim
WHERE 1 = 0;

GO

-- =============================================================================
-- FILE    : stg_erp_invoices.sql
-- LAYER   : Silver (Governed Contract Shield View)
-- TABLE   : HackathonLh.dbo.stg_erp_invoices  (Bronze ERP Landing)
-- TARGET  : Silver.stg_erp_invoices  (Read by dbt model Silver/ErpInvoices.sql)
--
-- PURPOSE
--   This view implements the "Two-Tier Schema Evolution Shield" (Pillar 6).
--   • Tier 1 (Lakehouse): stg_erp_invoices absorbs ALL new ERP columns via
--     Delta mergeSchema=true in PL_Ingest_ERP_Incremental / NB_ERP_Processing_DLQ.
--   • Tier 2 (Warehouse): Exposes contractually approved business columns
--     matching the dbt model Silver.ErpInvoices specification:
--     [InvoiceId], [PatientId], [ClaimId], [GrossAmount], [NetAmount],
--     [InvoiceStatus], [CreatedDate], [ModifiedDate], [silver_loaded_at]
-- =============================================================================

CREATE OR ALTER VIEW Silver.stg_erp_invoices AS
SELECT
    -- ── Primary & Foreign Keys (PascalCase for dbt model compatibility) ──
    InvoiceId,
    PatientId,
    COALESCE(ClaimId, NULL)                             AS ClaimId,

    -- ── Financial Measures ────────────────────────────────────────────────
    GrossAmount,
    NetAmount,
    (GrossAmount - NetAmount)                           AS DiscountAmount,

    -- ── Lifecycle & Status ────────────────────────────────────────────────
    InvoiceStatus,

    -- ── Audit Timestamps ──────────────────────────────────────────────────
    CreatedDate,
    ModifiedDate,
    GETUTCDATE()                                        AS silver_loaded_at,

    -- ── Lowercase Aliases (for backward compatibility with legacy views) ───
    InvoiceId                                           AS invoice_id,
    PatientId                                           AS patient_id,
    GrossAmount                                         AS gross_amount,
    NetAmount                                           AS net_amount,
    (GrossAmount - NetAmount)                           AS discount_amount,
    InvoiceStatus                                       AS invoice_status

FROM HackathonLh.dbo.stg_erp_invoices
WHERE InvoiceId IS NOT NULL
  AND PatientId IS NOT NULL;
GO

