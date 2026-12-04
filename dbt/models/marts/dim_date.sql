WITH all_dates AS (
    SELECT admission_date AS full_date FROM {{ ref('stg_patients') }} WHERE admission_date IS NOT NULL
    UNION
    SELECT discharge_date AS full_date FROM {{ ref('stg_patients') }} WHERE discharge_date IS NOT NULL
    UNION
    SELECT collection_date AS full_date FROM {{ ref('stg_cultures') }} WHERE collection_date IS NOT NULL
    UNION
    SELECT result_date AS full_date FROM {{ ref('stg_cultures') }} WHERE result_date IS NOT NULL
    UNION
    SELECT administration_date AS full_date FROM {{ ref('stg_administrations') }} WHERE administration_date IS NOT NULL
)
SELECT
    CAST(strftime(full_date, '%Y%m%d') AS INT) AS date_key,
    full_date,
    EXTRACT(DAY FROM full_date) AS day,
    EXTRACT(MONTH FROM full_date) AS month,
    EXTRACT(YEAR FROM full_date) AS year
FROM all_dates
ORDER BY full_date
