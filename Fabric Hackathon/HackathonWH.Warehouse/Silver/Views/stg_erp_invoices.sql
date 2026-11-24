-- =============================================================================
-- FILE    : stg_erp_invoices.sql
-- LAYER   : Silver (Governed Contract Shield View)
-- TABLE   : HackathonLh.dbo.stg_erp_invoices  (Bronze ERP Landing)
-- TARGET  : Silver.stg_erp_invoices  (Read by dbt model Silver/ErpInvoices.sql)
--
-- PURPOSE
--   This view implements the "Two-Tier Schema Evolution Shield" (Pillar 6).
--   • Tier 1 (Lakehouse): stg_erp_invoices absorbs ALL new ERP columns via
--     Delta mergeSchema=true in PL_Ingest_ERP_Incremental / NB_ERP_Processing_DLQ.
--   • Tier 2 (Warehouse): Exposes contractually approved business columns
--     matching the dbt model Silver.ErpInvoices specification:
--     [InvoiceId], [PatientId], [ClaimId], [GrossAmount], [NetAmount],
--     [InvoiceStatus], [CreatedDate], [ModifiedDate], [silver_loaded_at]
-- =============================================================================

CREATE OR ALTER VIEW Silver.stg_erp_invoices AS
SELECT
    -- ── Primary & Foreign Keys (PascalCase for dbt model compatibility) ──
    InvoiceId,
    PatientId,
    COALESCE(ClaimId, NULL)                             AS ClaimId,

    -- ── Financial Measures ────────────────────────────────────────────────
    GrossAmount,
    NetAmount,
    (GrossAmount - NetAmount)                           AS DiscountAmount,

    -- ── Lifecycle & Status ────────────────────────────────────────────────
    InvoiceStatus,

    -- ── Audit Timestamps ──────────────────────────────────────────────────
    CreatedDate,
    ModifiedDate,
    GETUTCDATE()                                        AS silver_loaded_at,

    -- ── Lowercase Aliases (for backward compatibility with legacy views) ───
    InvoiceId                                           AS invoice_id,
    PatientId                                           AS patient_id,
    GrossAmount                                         AS gross_amount,
    NetAmount                                           AS net_amount,
    (GrossAmount - NetAmount)                           AS discount_amount,
    InvoiceStatus                                       AS invoice_status

FROM HackathonLh.dbo.stg_erp_invoices
WHERE InvoiceId IS NOT NULL
  AND PatientId IS NOT NULL;
GO
