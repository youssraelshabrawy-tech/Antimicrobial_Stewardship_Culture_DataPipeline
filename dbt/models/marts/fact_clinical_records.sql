WITH patient_ages AS (
    SELECT
        encounter_id,
        MAX(age) AS age
    FROM {{ ref('stg_patients') }}
    GROUP BY encounter_id
),
culture_events AS (
    SELECT
        MD5(CONCAT('CULTURE_', c.patient_id, '_', c.encounter_id, '_', COALESCE(CAST(c.specimen_id AS VARCHAR), ''), '_', COALESCE(CAST(c.isolate_id AS VARCHAR), ''), '_', COALESCE(c.agent_name, ''), '_', CAST(ROW_NUMBER() OVER () AS VARCHAR))) AS clinical_event_key,
        MD5(CAST(c.patient_id AS VARCHAR)) AS patient_key,
        MD5(CAST(c.encounter_id AS VARCHAR)) AS encounter_key,
        CAST(strftime(c.collection_date, '%Y%m%d') AS INT) AS sampling_date_key,
        CAST(strftime(c.result_date, '%Y%m%d') AS INT) AS culture_result_date_key,
        CAST(NULL AS INT) AS administration_date_key,
        CASE WHEN c.site_of_sampling IS NOT NULL THEN MD5(c.site_of_sampling) ELSE NULL END AS specimen_key,
        CASE WHEN c.organism_name IS NOT NULL THEN MD5(c.organism_name) ELSE NULL END AS isolate_key,
        CASE WHEN c.agent_name IS NOT NULL THEN MD5(c.agent_name) ELSE NULL END AS antibiotic_key,
        p.age,
        'Culture_AST' AS event_type,
        c.growth_or_no_growth,
        c.ast_result,
        CAST(NULL AS VARCHAR) AS dose,
        CAST(NULL AS VARCHAR) AS interval
    FROM {{ ref('stg_cultures') }} c
    LEFT JOIN patient_ages p ON c.encounter_id = p.encounter_id
),
admin_events AS (
    SELECT
        MD5(CONCAT('ADMIN_', a.patient_id, '_', a.encounter_id, '_', CAST(a.administration_date AS VARCHAR), '_', a.agent_name, '_', CAST(ROW_NUMBER() OVER () AS VARCHAR))) AS clinical_event_key,
        MD5(CAST(a.patient_id AS VARCHAR)) AS patient_key,
        MD5(CAST(a.encounter_id AS VARCHAR)) AS encounter_key,
        CAST(NULL AS INT) AS sampling_date_key,
        CAST(NULL AS INT) AS culture_result_date_key,
        CAST(strftime(a.administration_date, '%Y%m%d') AS INT) AS administration_date_key,
        CAST(NULL AS VARCHAR) AS specimen_key,
        CAST(NULL AS VARCHAR) AS isolate_key,
        MD5(a.agent_name) AS antibiotic_key,
        p.age,
        'Antibiotic_Administration' AS event_type,
        CAST(NULL AS VARCHAR) AS growth_or_no_growth,
        CAST(NULL AS VARCHAR) AS ast_result,
        a.dose_mg AS dose,
        a.dosing_interval AS interval
    FROM {{ ref('stg_administrations') }} a
    LEFT JOIN patient_ages p ON a.encounter_id = p.encounter_id
)
SELECT * FROM culture_events
UNION ALL
SELECT * FROM admin_events
