-- --------------------------------------------------------------------------
-- 2.  CLAIM LINE ITEMS  –  Snapshot Fact (child grain)
-- --------------------------------------------------------------------------
CREATE OR ALTER VIEW Silver.fact_claim_item AS
SELECT
    -- ── Surrogate key ─────────────────────────────────────────────────────
    CONVERT(
        VARCHAR(64),
        HASHBYTES('SHA2_256',
            ISNULL(entry_resource_id,'') + '|' +
            CAST(ISNULL(entry_resource_item_sequence, 0) AS VARCHAR) + '|' +
            ISNULL(entry_resource_meta_lastupdated,'')
        ), 2
    )                                                          AS claim_item_sk,

    -- ── FK to claim header ────────────────────────────────────────────────
    entry_resource_id                                          AS claim_id,
    entry_resource_item_sequence                               AS item_sequence,

    -- ── Sequences linking back to care-team / diagnosis / procedure ───────
    CAST(NULL AS INT)                                          AS care_team_sequence,
    entry_resource_item_diagnosissequence                      AS diagnosis_sequence,
    CAST(NULL AS INT)                                          AS procedure_sequence,
    CAST(NULL AS INT)                                          AS information_sequence,

    -- ── Product / Service coding ──────────────────────────────────────────
    entry_resource_item_productorservice_coding_code           AS product_service_code,
    entry_resource_item_productorservice_coding_display        AS product_service_display,
    entry_resource_item_productorservice_coding_system         AS product_service_system,
    entry_resource_item_productorservice_text                  AS product_service_text,

    -- ── Category & Revenue codes ──────────────────────────────────────────
    CAST(NULL AS VARCHAR(64))                                  AS category_code,
    CAST(NULL AS VARCHAR(128))                                 AS category_display,
    CAST(NULL AS VARCHAR(64))                                  AS revenue_code,
    CAST(NULL AS VARCHAR(128))                                 AS revenue_code_system,

    -- ── Modifier ──────────────────────────────────────────────────────────
    CAST(NULL AS VARCHAR(64))                                  AS modifier_code,
    CAST(NULL AS VARCHAR(128))                                 AS modifier_system,

    -- ── Service location ──────────────────────────────────────────────────
    CAST(NULL AS VARCHAR(64))                                  AS location_code,
    CAST(NULL AS VARCHAR(128))                                 AS location_display,
    CAST(NULL AS VARCHAR(128))                                 AS location_ref_display,
    CAST(NULL AS VARCHAR(128))                                 AS location_ref_identifier,

    -- ── Linked encounter ──────────────────────────────────────────────────
    CAST(NULL AS VARCHAR(128))                                 AS encounter_id,

    -- ── Service dates ─────────────────────────────────────────────────────
    entry_resource_item_serviceddate                           AS serviced_date,
    CAST(NULL AS VARCHAR(64))                                  AS serviced_period_start,
    CAST(NULL AS VARCHAR(64))                                  AS serviced_period_end,

    -- ── Financial Measures ────────────────────────────────────────────────
    entry_resource_item_quantity_value                         AS quantity,
    entry_resource_item_quantity_unit                          AS quantity_unit,
    entry_resource_item_unitprice_value                        AS unit_price,
    entry_resource_item_unitprice_currency                     AS unit_price_currency,
    entry_resource_item_net_value                              AS net_amount,
    entry_resource_item_net_currency                           AS net_currency,

    -- ── Metadata ──────────────────────────────────────────────────────────
    entry_resource_meta_lastupdated                            AS meta_lastupdated,
    GETUTCDATE()                                               AS Silver_loaded_at
FROM HackathonLh.dbo.Claim
WHERE entry_resource_id         IS NOT NULL
  AND entry_resource_item_sequence IS NOT NULL;

GO