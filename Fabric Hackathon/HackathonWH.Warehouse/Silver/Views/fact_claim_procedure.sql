-- --------------------------------------------------------------------------
-- 4.  CLAIM PROCEDURE  –  helper view (normalised procedures per claim)
-- --------------------------------------------------------------------------
CREATE OR ALTER VIEW Silver.fact_claim_procedure AS
SELECT
    entry_resource_id                                                    AS claim_id,
    CAST(NULL AS INT)                                                    AS procedure_sequence,
    CAST(NULL AS VARCHAR(64))                                            AS procedure_code,
    CAST(NULL AS VARCHAR(256))                                           AS procedure_display,
    CAST(NULL AS VARCHAR(256))                                           AS procedure_system,
    CAST(NULL AS VARCHAR(128))                                           AS procedure_ref_id,
    CAST(NULL AS VARCHAR(64))                                            AS procedure_date,
    entry_resource_meta_lastupdated                                      AS meta_lastupdated
FROM HackathonLh.dbo.Claim
WHERE 1 = 0;

GO