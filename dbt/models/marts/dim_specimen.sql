WITH distinct_specimens AS (
    SELECT DISTINCT site_of_sampling
    FROM {{ ref('stg_cultures') }}
    WHERE site_of_sampling IS NOT NULL
)
SELECT
    MD5(site_of_sampling) AS specimen_key,
    site_of_sampling
FROM distinct_specimens
