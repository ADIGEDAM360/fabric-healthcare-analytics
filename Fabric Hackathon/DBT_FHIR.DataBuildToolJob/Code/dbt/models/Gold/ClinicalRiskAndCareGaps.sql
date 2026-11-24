{{
    config(
        materialized = 'table',
        schema       = 'Gold'
    )
}}

/*
  Gold.ClinicalRiskAndCareGaps
  ────────────────────────────────────────────────────────────
  Cross-domain mart correlating Clinical Biomarkers with 
  FHIR Claim Diagnoses to detect chronic patient care gaps.
*/

WITH patients AS (
    SELECT 
        patient_id,
        full_name,
        gender,
        birth_date,
        address_city,
        address_state,
        telecom_value AS phone_or_email
    FROM {{ ref('Patient') }}
    WHERE is_current = 1
),

chronic_diagnoses AS (
    SELECT 
        cd.claim_id,
        c.patient_id,
        cd.diagnosis_code,
        cd.diagnosis_display,
        c.claim_created_date,
        CASE 
            WHEN cd.diagnosis_code LIKE 'E11%' OR cd.diagnosis_display LIKE '%Diabetes%' THEN 'DIABETES'
            WHEN cd.diagnosis_code LIKE 'I10%' OR cd.diagnosis_display LIKE '%Hypertension%' THEN 'HYPERTENSION'
            ELSE 'OTHER_CHRONIC'
        END AS chronic_condition_group
    FROM {{ ref('ClaimDiagnosis') }} cd
    INNER JOIN {{ ref('Claim') }} c ON cd.claim_id = c.claim_id
),

patient_claim_summary AS (
    SELECT 
        patient_id,
        COUNT(DISTINCT claim_id)              AS total_claims_count,
        MAX(CAST(claim_created_date AS DATE)) AS latest_clinical_encounter_date
    FROM {{ ref('Claim') }}
    GROUP BY patient_id
)

SELECT 
    p.patient_id,
    p.full_name                                            AS patient_name,
    p.gender,
    DATEDIFF(YEAR, CAST(p.birth_date AS DATE), GETUTCDATE()) AS age,
    p.address_city,
    p.address_state,
    p.phone_or_email,
    
    -- Chronic Condition History
    ISNULL(cd.chronic_condition_group, 'NO_RECORDED_CHRONIC') AS condition_category,
    cd.diagnosis_code,
    cd.diagnosis_display,
    
    -- Follow-up & Care-Gap Detection
    pcs.latest_clinical_encounter_date,
    DATEDIFF(DAY, pcs.latest_clinical_encounter_date, GETUTCDATE()) AS days_since_last_doctor_visit,
    
    CASE 
        WHEN cd.chronic_condition_group IS NOT NULL 
             AND (pcs.latest_clinical_encounter_date IS NULL OR DATEDIFF(DAY, pcs.latest_clinical_encounter_date, GETUTCDATE()) > 90)
        THEN 'CRITICAL_CARE_GAP'
        WHEN cd.chronic_condition_group IS NOT NULL 
             AND DATEDIFF(DAY, pcs.latest_clinical_encounter_date, GETUTCDATE()) <= 90
        THEN 'ACTIVELY_MANAGED'
        ELSE 'STABLE'
    END AS care_gap_status,

    {{ to_datetime2('GETUTCDATE()') }}                     AS gold_loaded_at

FROM patients p
LEFT JOIN chronic_diagnoses cd ON p.patient_id = cd.patient_id
LEFT JOIN patient_claim_summary pcs ON p.patient_id = pcs.patient_id;
