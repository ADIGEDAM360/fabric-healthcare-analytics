{{
    config(
        materialized = 'incremental',
        unique_key   = 'org_sk',
        schema       = 'Silver'
    )
}}

WITH base_data AS (
    SELECT  
        [org_sk],
        [org_id],
        [org_name],
        [org_alias],
        [is_active],
        [type_display],
        [address_city],
        [address_state],
        [address_postalcode],
        [telecom_value],
        [parent_org_id],
        [parent_org_display],
        {{ to_datetime2('effective_start_date') }} AS [effective_start_date],
        {{ to_datetime2('effective_end_date') }}   AS [effective_end_date],
        [is_current],
        {{ to_datetime2('meta_lastupdated') }}     AS [meta_lastupdated],
        {{ to_datetime2('GETUTCDATE()') }}         AS [Silver_loaded_at],

        ROW_NUMBER() OVER (
            PARTITION BY [org_sk]
            ORDER BY [meta_lastupdated] DESC
        ) AS dedup_rank

    FROM {{ source('Silver', 'dim_organization') }}
    WHERE org_id IS NOT NULL AND org_sk IS NOT NULL

    {% if is_incremental() %}
        AND [meta_lastupdated] > (SELECT ISNULL(MAX([meta_lastupdated]), '1900-01-01') FROM {{ this }})
    {% endif %}
)

SELECT
    [org_sk],
    [org_id],
    [org_name],
    [org_alias],
    [is_active],
    [type_display],
    [address_city],
    [address_state],
    [address_postalcode],
    [telecom_value],
    [parent_org_id],
    [parent_org_display],
    [effective_start_date],
    [effective_end_date],
    [is_current],
    [meta_lastupdated],
    [Silver_loaded_at]
FROM base_data
WHERE dedup_rank = 1
