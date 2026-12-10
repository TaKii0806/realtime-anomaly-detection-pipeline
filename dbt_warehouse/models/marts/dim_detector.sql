WITH source_detector AS (
    SELECT * FROM {{ ref('snp_detector_config') }}
)

SELECT
    dbt_scd_id AS detector_sk,
    config_key,
    threshold,
    window_size,
    updated_at_ms,
    dbt_valid_from,
    dbt_valid_to,
    (dbt_valid_to IS NULL) AS is_current
FROM source_detector  