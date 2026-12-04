SELECT 
    patient_id,
    encounter_id,
    specimen_id,
    TRY_CAST(isolate_id AS INT) AS isolate_id,
    CAST(date_of_sampling AS DATE) AS collection_date,
    CAST(date_of_culture_result AS DATE) AS result_date,
    TRIM(site_of_sampling) AS site_of_sampling,
    TRIM(growth_or_no_growth) AS growth_or_no_growth,
    NULLIF(LOWER(TRIM(microorganism_name)), '') AS organism_name,
    NULLIF(LOWER(TRIM(antibiotic_tested)), '') AS agent_name,
    NULLIF(UPPER(TRIM(ast_result)), '') AS ast_result
FROM {{ ref('cultures_ast_v3') }}
WHERE patient_id IS NOT NULL
  AND (
      growth_or_no_growth = 'No Growth'
      OR (growth_or_no_growth = 'Growth' AND UPPER(TRIM(ast_result)) IN ('S', 'I', 'R'))
  )
