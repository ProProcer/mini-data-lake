-- Balanced User x Period (Pre/Post) Panel for Difference-in-Differences & DoWhy PSM
WITH users AS (
    SELECT DISTINCT ecosystem_user_id FROM {{ source('silver', 'ecommerce_orders') }}
    UNION
    SELECT DISTINCT ecosystem_user_id FROM {{ source('silver', 'fintech_loyalty') }}
),
treated_cohort AS (
    SELECT
        ecosystem_user_id,
        1 AS treated
    FROM {{ source('silver', 'ecommerce_orders') }}
    WHERE promo_code = 'CAMP_LOYALTY_2X'
    GROUP BY ecosystem_user_id
),
pre_ecom AS (
    SELECT
        ecosystem_user_id,
        COUNT(*) AS baseline_orders,
        ROUND(SUM(order_amount), 2) AS baseline_ecommerce_spend
    FROM {{ source('silver', 'ecommerce_orders') }}
    WHERE order_ts < TIMESTAMP '2026-09-15 00:00:00 UTC'
    GROUP BY ecosystem_user_id
),
pre_clicks AS (
    SELECT
        ecosystem_user_id,
        COUNT(*) AS baseline_clicks,
        max_by(device_type, event_ts) AS baseline_device_type
    FROM {{ source('silver', 'clickstream_events') }}
    WHERE event_ts < TIMESTAMP '2026-09-15 00:00:00 UTC'
    GROUP BY ecosystem_user_id
),
period_fintech AS (
    SELECT
        ecosystem_user_id,
        CASE WHEN event_ts < TIMESTAMP '2026-09-15 00:00:00 UTC' THEN 'pre' ELSE 'post' END AS period,
        ROUND(SUM(fintech_spend_usd), 2) AS fintech_spend_usd,
        MAX(CASE WHEN event_type = 'card_payment' THEN 1 ELSE 0 END) AS fintech_retained,
        COUNT(CASE WHEN event_type = 'card_payment' THEN 1 END) AS card_txns
    FROM {{ source('silver', 'fintech_loyalty') }}
    GROUP BY 1, 2
),
pre_fintech AS (
    SELECT
        ecosystem_user_id,
        fintech_spend_usd AS baseline_fintech_spend,
        fintech_retained AS prior_fintech_active
    FROM period_fintech
    WHERE period = 'pre'
),
periods AS (
    SELECT 'pre' AS period, 0 AS is_post
    UNION ALL
    SELECT 'post' AS period, 1 AS is_post
)
SELECT
    u.ecosystem_user_id,
    p.period,
    p.is_post,
    COALESCE(t.treated, 0) AS treated,
    COALESCE(pf.fintech_spend_usd, 0.0) AS fintech_spend_usd,
    COALESCE(pf.fintech_retained, 0) AS fintech_retained,
    COALESCE(pf.card_txns, 0) AS card_txns,
    COALESCE(pe.baseline_orders, 0) AS baseline_orders,
    COALESCE(pe.baseline_ecommerce_spend, 0.0) AS baseline_ecommerce_spend,
    COALESCE(pc.baseline_clicks, 0) AS baseline_clicks,
    COALESCE(pft.baseline_fintech_spend, 0.0) AS baseline_fintech_spend,
    COALESCE(pft.prior_fintech_active, 0) AS prior_fintech_active,
    CASE
        WHEN pc.baseline_device_type = 'ios' THEN 'high'
        WHEN pc.baseline_device_type = 'android' THEN 'mid'
        ELSE 'low'
    END AS device_tier
FROM users AS u
CROSS JOIN periods AS p
LEFT JOIN treated_cohort AS t ON u.ecosystem_user_id = t.ecosystem_user_id
LEFT JOIN period_fintech AS pf ON u.ecosystem_user_id = pf.ecosystem_user_id AND p.period = pf.period
LEFT JOIN pre_ecom AS pe ON u.ecosystem_user_id = pe.ecosystem_user_id
LEFT JOIN pre_clicks AS pc ON u.ecosystem_user_id = pc.ecosystem_user_id
LEFT JOIN pre_fintech AS pft ON u.ecosystem_user_id = pft.ecosystem_user_id
