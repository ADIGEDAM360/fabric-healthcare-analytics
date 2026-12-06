-- --------------------------------------------------------------------------
-- 5.  CLAIM CARE TEAM  –  helper view (providers per claim)
-- --------------------------------------------------------------------------
CREATE OR ALTER VIEW Silver.fact_claim_care_team AS
SELECT
    entry_resource_id                                          AS claim_id,
    CAST(NULL AS INT)                                          AS care_team_sequence,
    CAST(NULL AS VARCHAR(128))                                 AS provider_id,
    CAST(NULL AS VARCHAR(256))                                 AS provider_display,
    CAST(NULL AS VARCHAR(128))                                 AS provider_identifier,
    CAST(NULL AS VARCHAR(64))                                  AS role_code,
    CAST(NULL AS VARCHAR(128))                                 AS role_display,
    entry_resource_meta_lastupdated                            AS meta_lastupdated
FROM HackathonLh.dbo.Claim
WHERE 1 = 0;

GO