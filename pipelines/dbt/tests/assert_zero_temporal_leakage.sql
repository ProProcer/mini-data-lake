-- Zero-Leakage singular dbt test: no feature timestamp may exceed its prediction label_ts
SELECT
    ecosystem_user_id,
    label_ts,
    max_feature_event_ts
FROM {{ ref('ml_features_pit') }}
WHERE max_feature_event_ts IS NOT NULL
  AND max_feature_event_ts > label_ts
