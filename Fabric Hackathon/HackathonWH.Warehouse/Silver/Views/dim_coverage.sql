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
