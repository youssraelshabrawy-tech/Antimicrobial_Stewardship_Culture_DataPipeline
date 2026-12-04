SELECT 
    patient_id,
    encounter_id,
    CAST(administration_date AS DATE) AS administration_date,
    LOWER(TRIM(antibiotic_name)) AS agent_name,
    dose_mg,
    "interval" AS dosing_interval
FROM {{ ref('antibiotic_administrations_v2') }}
WHERE patient_id IS NOT NULL