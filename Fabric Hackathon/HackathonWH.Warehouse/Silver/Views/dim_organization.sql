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
