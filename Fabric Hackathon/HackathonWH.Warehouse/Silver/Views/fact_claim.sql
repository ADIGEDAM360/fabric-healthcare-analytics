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
