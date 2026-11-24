-- =============================================================================
-- FILE    : fact_invoice.sql
-- LAYER   : Silver (Warehouse Analytical Fact View)
-- SOURCE  : HackathonLh.dbo.stg_erp_invoices (Source 2: Legacy ERP SQL Database)
-- TARGET  : Silver.fact_invoice
-- PATTERN : Snapshot Fact (Financial settlement of a Claim)
-- CONSUMER: dbt model Silver/Invoice.sql -> Gold/InvoiceReconciliation.sql
-- =============================================================================

CREATE OR ALTER VIEW Silver.fact_invoice AS
WITH base_erp AS (
    SELECT
        CAST(InvoiceId AS VARCHAR(64))                         AS invoice_id,
        CAST(PatientId AS VARCHAR(64))                         AS patient_id,
        CAST(PatientId AS VARCHAR(128))                        AS patient_display,
        CAST('Patient / Insurer' AS VARCHAR(128))              AS recipient_display,
        CAST(PatientId AS VARCHAR(64))                         AS recipient_identifier,
        CAST('Patient' AS VARCHAR(64))                         AS recipient_type,
        CAST('Hospital Billing ERP' AS VARCHAR(128))           AS issuer_display,
        CAST('urn:erp:hospital' AS VARCHAR(128))               AS issuer_identifier_system,
        CAST('ORG-001' AS VARCHAR(64))                         AS issuer_identifier_value,
        CAST('Organization' AS VARCHAR(64))                    AS issuer_type,
        CAST(ClaimId AS VARCHAR(64))                           AS source_claim_id,
        CAST(InvoiceStatus AS VARCHAR(64))                     AS invoice_status,
        CreatedDate                                            AS invoice_date,
        CAST('urn:erp:invoice' AS VARCHAR(128))                AS identifier_system,
        CAST(InvoiceId AS VARCHAR(64))                         AS identifier_value,
        CAST('INV' AS VARCHAR(64))                             AS identifier_type_code,
        CAST('ERP Invoice' AS VARCHAR(128))                    AS identifier_type_display,
        CAST(GrossAmount AS DECIMAL(18,2))                     AS total_gross_amount,
        CAST('USD' AS VARCHAR(10))                             AS total_gross_currency,
        CAST(NetAmount AS DECIMAL(18,2))                       AS total_net_amount,
        CAST('USD' AS VARCHAR(10))                             AS total_net_currency,
        CAST('Ingested from SqlHackathon.ERP.Invoices' AS VARCHAR(256)) AS note_text,
        CreatedDate                                            AS note_time,
        ModifiedDate                                           AS meta_lastupdated,
        CAST('SqlHackathon.ERP.Invoices' AS VARCHAR(64))       AS meta_source,
        CAST('1' AS VARCHAR(32))                               AS meta_versionid,
        CAST('Invoice' AS VARCHAR(64))                         AS resource_type,
        CAST('match' AS VARCHAR(32))                           AS search_mode,
        CAST('sqlhackathon://ERP/Invoices/' + CAST(InvoiceId AS VARCHAR(64)) AS VARCHAR(256)) AS full_url,
        ROW_NUMBER() OVER (
            PARTITION BY InvoiceId
            ORDER BY ModifiedDate DESC
        )                                                      AS version_rank
    FROM HackathonLh.dbo.stg_erp_invoices
    WHERE InvoiceId IS NOT NULL
)
SELECT
    CONVERT(
        VARCHAR(64),
        HASHBYTES('SHA2_256',
            ISNULL(invoice_id, '') + '|' + ISNULL(CONVERT(VARCHAR(30), meta_lastupdated, 126), '')
        ), 2
    )                                                          AS invoice_sk,
    invoice_id,
    patient_id,
    patient_display,
    recipient_display,
    recipient_identifier,
    recipient_type,
    issuer_display,
    issuer_identifier_system,
    issuer_identifier_value,
    issuer_type,
    source_claim_id,
    invoice_status,
    invoice_date,
    identifier_system,
    identifier_value,
    identifier_type_code,
    identifier_type_display,
    total_gross_amount,
    total_gross_currency,
    total_net_amount,
    total_net_currency,
    note_text,
    note_time,
    CASE WHEN version_rank = 1 THEN 1 ELSE 0 END              AS is_latest,
    version_rank,
    meta_lastupdated,
    meta_source,
    meta_versionid,
    resource_type,
    search_mode,
    full_url,
    GETUTCDATE()                                               AS Silver_loaded_at
FROM base_erp;
GO
