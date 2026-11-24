{{
    config(
        materialized = 'table',
        schema       = 'Silver'
    )
}}

SELECT 
    [claim_item_sk],
    [claim_id],
    [item_sequence],
    [care_team_sequence],
    [diagnosis_sequence],
    [procedure_sequence],
    [information_sequence],
    [product_service_code],
    [product_service_display],
    [product_service_system],
    [product_service_text],
    [quantity],
    [unit_price],
    [unit_price_currency],
    [net_amount],
    [net_currency],

    {{ to_datetime2('meta_lastupdated') }} AS [meta_lastupdated],
    {{ to_datetime2('GETUTCDATE()') }}     AS [silver_loaded_at]

FROM {{ source('Silver', 'fact_claim_item') }}
WHERE claim_item_sk IS NOT NULL
