{{
    config(
        materialized = 'table',
        schema       = 'Gold'
    )
}}

WITH claims AS (
    SELECT
        claim_id,
        patient_id,
        insurer_org_id,
        total_amount AS claimed_amount,
        claim_status
    FROM {{ ref('Claim') }}
),

invoices AS (
    SELECT
        InvoiceId,
        PatientId,
        ClaimId,
        GrossAmount AS invoiced_gross,
        NetAmount   AS invoiced_net,
        InvoiceStatus
    FROM {{ ref('ErpInvoices') }}
)

SELECT
    COALESCE(c.claim_id, i.ClaimId)                         AS claim_id,
    COALESCE(c.patient_id, i.PatientId)                     AS patient_id,
    c.insurer_org_id,
    c.claim_status,
    i.InvoiceStatus                                         AS invoice_status,
    
    -- Financial Comparison
    ISNULL(c.claimed_amount, 0)                             AS claimed_total,
    ISNULL(i.invoiced_gross, 0)                             AS invoiced_gross_total,
    ISNULL(i.invoiced_net, 0)                               AS invoiced_net_total,
    
    -- Variance & Discrepancy
    (ISNULL(c.claimed_amount, 0) - ISNULL(i.invoiced_gross, 0)) AS billing_variance,
    
    CASE 
        WHEN c.claim_id IS NOT NULL AND i.ClaimId IS NOT NULL THEN 'MATCHED'
        WHEN c.claim_id IS NOT NULL AND i.ClaimId IS NULL     THEN 'MISSING_IN_ERP'
        ELSE 'UNCLAIMED_INVOICE'
    END                                                     AS audit_reconciliation_status,
    
    {{ to_datetime2('GETUTCDATE()') }}                      AS gold_loaded_at

FROM claims c
FULL OUTER JOIN invoices i ON c.claim_id = i.ClaimId
