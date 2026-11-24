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
