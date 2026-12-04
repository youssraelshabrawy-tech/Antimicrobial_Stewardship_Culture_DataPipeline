WITH ranked_patients AS (
    SELECT
        patient_id,
        first_name,
        last_name,
        sex,
        ROW_NUMBER() OVER (PARTITION BY patient_id ORDER BY admission_date DESC) AS rn
    FROM {{ ref('stg_patients') }}
)
SELECT
    MD5(CAST(patient_id AS VARCHAR)) AS patient_key,
    patient_id,
    first_name,
    last_name,
    sex
FROM ranked_patients
WHERE rn = 1
