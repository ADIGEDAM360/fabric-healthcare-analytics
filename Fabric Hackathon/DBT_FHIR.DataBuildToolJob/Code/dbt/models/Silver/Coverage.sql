{{
    config(
        materialized = 'incremental',
        unique_key   = 'coverage_sk',
        schema       = 'Silver'
    )
}}

WITH base_data AS (
    SELECT  
        [coverage_sk],
        [coverage_id],
        [patient_id],
        [beneficiary_display],
        [subscriber_id],
        [subscriber_display],
        [subscriber_member_id],
        [payor_org_id],
        [payor_display],
        [coverage_status],
        [coverage_order],
        [network],
        [type_display],
        [class_name],
        [relationship_display],
        [period_start],
        [period_end],
        {{ to_datetime2('effective_start_date') }} AS [effective_start_date],
        {{ to_datetime2('effective_end_date') }}   AS [effective_end_date],
        [is_current],
        {{ to_datetime2('meta_lastupdated') }}     AS [meta_lastupdated],
        {{ to_datetime2('GETUTCDATE()') }}         AS [Silver_loaded_at],

        ROW_NUMBER() OVER (
            PARTITION BY [coverage_sk]
            ORDER BY [meta_lastupdated] DESC
        ) AS dedup_rank

    FROM {{ source('Silver', 'dim_coverage') }}
    WHERE coverage_id IS NOT NULL AND coverage_sk IS NOT NULL

    {% if is_incremental() %}
        AND [meta_lastupdated] > (SELECT ISNULL(MAX([meta_lastupdated]), '1900-01-01') FROM {{ this }})
    {% endif %}
)

SELECT
    [coverage_sk],
    [coverage_id],
    [patient_id],
    [beneficiary_display],
    [subscriber_id],
    [subscriber_display],
    [subscriber_member_id],
    [payor_org_id],
    [payor_display],
    [coverage_status],
    [coverage_order],
    [network],
    [type_display],
    [class_name],
    [relationship_display],
    [period_start],
    [period_end],
    [effective_start_date],
    [effective_end_date],
    [is_current],
    [meta_lastupdated],
    [Silver_loaded_at]
FROM base_data
WHERE dedup_rank = 1
