SELECT 
    patient_id,
    encounter_id,
    TRIM(first_name) AS first_name,
    TRIM(last_name) AS last_name,
    CAST(age AS INT) AS age,
    UPPER(TRIM(sex)) AS sex,
    CAST(admission_date AS DATE) AS admission_date,
    CAST(discharge_date AS DATE) AS discharge_date,
    TRIM(department_unit) AS department_unit,
    TRIM(diagnosis) AS diagnosis
FROM {{ ref('patients_demographics_v2') }}
WHERE patient_id IS NOT NULL
