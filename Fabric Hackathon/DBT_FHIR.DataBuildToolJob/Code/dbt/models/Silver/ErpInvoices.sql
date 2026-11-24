{{
    config(
        materialized = 'incremental',
        unique_key   = 'InvoiceId',
        schema       = 'Silver'
    )
}}

WITH base_data AS (
    SELECT
        [InvoiceId],
        [PatientId],
        [ClaimId],
        [GrossAmount],
        [NetAmount],
        [InvoiceStatus],
        [CreatedDate],
        [ModifiedDate],
        {{ to_datetime2('GETUTCDATE()') }} AS [silver_loaded_at],

        ROW_NUMBER() OVER (
            PARTITION BY [InvoiceId]
            ORDER BY [ModifiedDate] DESC, [CreatedDate] DESC
        ) AS dedup_rank
    FROM {{ source('Silver', 'stg_erp_invoices') }}
    WHERE InvoiceId IS NOT NULL

    {% if is_incremental() %}
        AND [ModifiedDate] > (SELECT ISNULL(MAX([ModifiedDate]), '1900-01-01') FROM {{ this }})
    {% endif %}
)

SELECT
    [InvoiceId],
    [PatientId],
    [ClaimId],
    [GrossAmount],
    [NetAmount],
    [InvoiceStatus],
    [CreatedDate],
    [ModifiedDate],
    [silver_loaded_at]
FROM base_data
WHERE dedup_rank = 1
