WITH distinct_isolates AS (
    SELECT DISTINCT organism_name AS microorganism_name
    FROM {{ ref('stg_cultures') }}
    WHERE organism_name IS NOT NULL
)
SELECT
    MD5(microorganism_name) AS isolate_key,
    microorganism_name
FROM distinct_isolates
