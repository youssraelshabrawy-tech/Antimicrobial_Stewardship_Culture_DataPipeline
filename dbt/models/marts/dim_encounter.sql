WITH ranked_encounters AS (
    SELECT
        encounter_id,
        patient_id,
        admission_date,
        discharge_date,
        department_unit,
        diagnosis,
        ROW_NUMBER() OVER (PARTITION BY encounter_id ORDER BY admission_date DESC) AS rn
    FROM {{ ref('stg_patients') }}
    WHERE encounter_id IS NOT NULL
)
SELECT
    MD5(CAST(encounter_id AS VARCHAR)) AS encounter_key,
    encounter_id,
    MD5(CAST(patient_id AS VARCHAR)) AS patient_key,
    CAST(strftime(admission_date, '%Y%m%d') AS INT) AS admission_date_key,
    CAST(strftime(discharge_date, '%Y%m%d') AS INT) AS discharge_date_key,
    department_unit,
    diagnosis
FROM ranked_encounters
WHERE rn = 1
