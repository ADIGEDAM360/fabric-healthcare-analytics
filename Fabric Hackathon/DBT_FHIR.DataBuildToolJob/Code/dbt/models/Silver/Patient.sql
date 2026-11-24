{{
    config(
        materialized = 'incremental',
        unique_key   = 'patient_sk',
        schema       = 'Silver'
    )
}}

WITH base_data AS (
    SELECT  
        [patient_sk],
        [patient_id],
        [name_family],
        [name_given],
        [full_name],
        [gender],
        [birth_date],
        [address_line],
        [address_city],
        [address_state],
        [address_postalcode],
        [telecom_system],
        [telecom_value],
        {{ to_datetime2('effective_start_date') }} AS [effective_start_date],
        {{ to_datetime2('effective_end_date') }}   AS [effective_end_date],
        [is_current],
        {{ to_datetime2('meta_lastupdated') }}     AS [meta_lastupdated],
        {{ to_datetime2('GETUTCDATE()') }}         AS [Silver_loaded_at],

        ROW_NUMBER() OVER (
            PARTITION BY [patient_sk]
            ORDER BY [meta_lastupdated] DESC
        ) AS dedup_rank

    FROM {{ source('Silver', 'dim_patient') }}
    WHERE patient_id IS NOT NULL AND patient_sk IS NOT NULL

    {% if is_incremental() %}
        AND [meta_lastupdated] > (SELECT ISNULL(MAX([meta_lastupdated]), '1900-01-01') FROM {{ this }})
    {% endif %}
)

SELECT
    [patient_sk],
    [patient_id],
    [name_family],
    [name_given],
    [full_name],
    [gender],
    [birth_date],
    [address_line],
    [address_city],
    [address_state],
    [address_postalcode],
    [telecom_system],
    [telecom_value],
    [effective_start_date],
    [effective_end_date],
    [is_current],
    [meta_lastupdated],
    [Silver_loaded_at]
FROM base_data
WHERE dedup_rank = 1
