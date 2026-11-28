-- Weekly FinTech cohort trends for Difference-in-Differences parallel trends verification
WITH users AS (
    SELECT DISTINCT
        ecosystem_user_id,
        treated
    FROM {{ ref('causal_panel_did') }}
),
weeks AS (
    SELECT
        week_idx,
        DATE_ADD('day', week_idx * 7, DATE '2026-08-01') AS week_start,
        CASE WHEN DATE_ADD('day', week_idx * 7, DATE '2026-08-01') >= DATE '2026-09-15' THEN 1 ELSE 0 END AS is_post
    FROM UNNEST(SEQUENCE(0, 12)) AS t(week_idx)
),
user_week_fintech AS (
    SELECT
        ecosystem_user_id,
        DATE_DIFF('day', DATE '2026-08-01', CAST(event_ts AS DATE)) / 7 AS week_idx,
        SUM(fintech_spend_usd) AS week_spend_usd,
        MAX(CASE WHEN event_type = 'card_payment' THEN 1 ELSE 0 END) AS week_active
    FROM {{ source('silver', 'fintech_loyalty') }}
    GROUP BY 1, 2
)
SELECT
    w.week_idx,
    w.week_start,
    w.is_post,
    u.treated,
    COUNT(*) AS cohort_users,
    ROUND(AVG(COALESCE(uw.week_spend_usd, 0.0)), 4) AS avg_fintech_spend_usd,
    ROUND(AVG(CAST(COALESCE(uw.week_active, 0) AS DOUBLE)), 4) AS fintech_active_rate
FROM users AS u
CROSS JOIN weeks AS w
LEFT JOIN user_week_fintech AS uw
    ON u.ecosystem_user_id = uw.ecosystem_user_id
    AND w.week_idx = uw.week_idx
GROUP BY w.week_idx, w.week_start, w.is_post, u.treated
ORDER BY w.week_idx, u.treated
