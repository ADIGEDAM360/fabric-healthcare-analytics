-- =============================================================================
-- FILE    : fact_invoice_line_item.sql
-- LAYER   : Silver (Warehouse Analytical Child Fact View)
-- SOURCE  : HackathonLh.dbo.stg_erp_invoices (Source 2: Legacy ERP SQL Database)
-- TARGET  : Silver.fact_invoice_line_item
-- PATTERN : Line-Item Price Component Split (Base Charge + Contract Discount)
-- CONSUMER: dbt model Silver/InvoiceLineItem.sql -> Gold/InvoiceReconciliation.sql
-- =============================================================================

CREATE OR ALTER VIEW Silver.fact_invoice_line_item AS
WITH line_items_expanded AS (
    -- 1. Base Charge Line Item (Sequence 1: Gross Amount)
    SELECT
        CAST(InvoiceId AS VARCHAR(64))                         AS invoice_id,
        1                                                      AS line_item_sequence,
        CAST(COALESCE(ClaimId, 'CLM-' + CAST(InvoiceId AS VARCHAR(64))) + '-ITEM-01' AS VARCHAR(64)) AS charge_item_id,
        CAST('HOSPITAL_SERVICE' AS VARCHAR(64))                AS charge_item_code,
        CAST('urn:erp:services' AS VARCHAR(128))               AS charge_item_system,
        CAST('base' AS VARCHAR(32))                            AS price_component_type,
        CAST('BASE_CHARGE' AS VARCHAR(64))                     AS price_component_code,
        CAST('urn:erp:pricing' AS VARCHAR(128))                AS price_component_system,
        CAST(GrossAmount AS DECIMAL(18,2))                     AS price_component_amount,
        CAST('USD' AS VARCHAR(10))                             AS price_component_currency,
        CAST('billing' AS VARCHAR(64))                         AS participant_role_code,
        CAST('Billing Department' AS VARCHAR(128))             AS participant_role_display,
        CAST('Hospital Billing ERP' AS VARCHAR(128))           AS participant_actor_display,
        CAST('ORG-001' AS VARCHAR(64))                         AS participant_actor_id,
        CAST('Organization' AS VARCHAR(64))                    AS participant_actor_type,
        ModifiedDate                                           AS meta_lastupdated
    FROM HackathonLh.dbo.stg_erp_invoices
    WHERE InvoiceId IS NOT NULL

    UNION ALL

    -- 2. Discount Line Item (Sequence 2: Gross - Net, only when discount exists)
    SELECT
        CAST(InvoiceId AS VARCHAR(64))                         AS invoice_id,
        2                                                      AS line_item_sequence,
        CAST(COALESCE(ClaimId, 'CLM-' + CAST(InvoiceId AS VARCHAR(64))) + '-ITEM-01' AS VARCHAR(64)) AS charge_item_id,
        CAST('CONTRACT_DISCOUNT' AS VARCHAR(64))               AS charge_item_code,
        CAST('urn:erp:discounts' AS VARCHAR(128))              AS charge_item_system,
        CAST('discount' AS VARCHAR(32))                        AS price_component_type,
        CAST('DISCOUNT' AS VARCHAR(64))                        AS price_component_code,
        CAST('urn:erp:pricing' AS VARCHAR(128))                AS price_component_system,
        CAST((GrossAmount - NetAmount) AS DECIMAL(18,2))       AS price_component_amount,
        CAST('USD' AS VARCHAR(10))                             AS price_component_currency,
        CAST('billing' AS VARCHAR(64))                         AS participant_role_code,
        CAST('Billing Department' AS VARCHAR(128))             AS participant_role_display,
        CAST('Hospital Billing ERP' AS VARCHAR(128))           AS participant_actor_display,
        CAST('ORG-001' AS VARCHAR(64))                         AS participant_actor_id,
        CAST('Organization' AS VARCHAR(64))                    AS participant_actor_type,
        ModifiedDate                                           AS meta_lastupdated
    FROM HackathonLh.dbo.stg_erp_invoices
    WHERE InvoiceId IS NOT NULL
      AND (GrossAmount - NetAmount) > 0
)
SELECT
    CONVERT(
        VARCHAR(64),
        HASHBYTES('SHA2_256',
            ISNULL(invoice_id, '') + '|' +
            CAST(ISNULL(line_item_sequence, 0) AS VARCHAR) + '|' +
            ISNULL(CONVERT(VARCHAR(30), meta_lastupdated, 126), '')
        ), 2
    )                                                          AS invoice_line_sk,
    invoice_id,
    line_item_sequence,
    charge_item_id,
    charge_item_code,
    charge_item_system,
    price_component_type,
    price_component_code,
    price_component_system,
    price_component_amount,
    price_component_currency,
    participant_role_code,
    participant_role_display,
    participant_actor_display,
    participant_actor_id,
    participant_actor_type,
    meta_lastupdated,
    GETUTCDATE()                                               AS Silver_loaded_at
FROM line_items_expanded;
GO
