WITH distinct_antibiotics AS (
    SELECT DISTINCT agent_name AS antibiotic_name
    FROM {{ ref('stg_cultures') }}
    WHERE agent_name IS NOT NULL
    UNION
    SELECT DISTINCT agent_name AS antibiotic_name
    FROM {{ ref('stg_administrations') }}
    WHERE agent_name IS NOT NULL
)
SELECT
    MD5(antibiotic_name) AS antibiotic_key,
    antibiotic_name
FROM distinct_antibiotics
