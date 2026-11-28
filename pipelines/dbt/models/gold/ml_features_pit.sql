-- Point-in-Time Correct ML Feature View using strict temporal ASOF windows (event_ts <= label_ts)
WITH snapshots AS (
    SELECT label_ts
    FROM UNNEST(
        ARRAY[
            TIMESTAMP '2026-08-29 00:00:00 UTC',
            TIMESTAMP '2026-09-05 00:00:00 UTC',
            TIMESTAMP '2026-09-12 00:00:00 UTC',
            TIMESTAMP '2026-09-19 00:00:00 UTC',
            TIMESTAMP '2026-09-26 00:00:00 UTC',
            TIMESTAMP '2026-10-03 00:00:00 UTC',
            TIMESTAMP '2026-10-10 00:00:00 UTC'
        ]
    ) AS s(label_ts)
),
users AS (
    SELECT DISTINCT ecosystem_user_id FROM {{ source('silver', 'ecommerce_orders') }}
),
user_snapshots AS (
    SELECT u.ecosystem_user_id, s.label_ts
    FROM users AS u
    CROSS JOIN snapshots AS s
),
ecom_pit AS (
    SELECT
        us.ecosystem_user_id,
        us.label_ts,
        COUNT(*) AS orders_30d,
        ROUND(SUM(o.order_amount), 2) AS ecommerce_spend_30d,
        MAX(CASE WHEN o.promo_code = 'CAMP_LOYALTY_2X' THEN 1 ELSE 0 END) AS promo_exposed_pit,
        MAX(o.order_ts) AS max_order_ts
    FROM user_snapshots AS us
    INNER JOIN {{ source('silver', 'ecommerce_orders') }} AS o
        ON us.ecosystem_user_id = o.ecosystem_user_id
        AND o.order_ts > us.label_ts - INTERVAL '30' DAY
        AND o.order_ts <= us.label_ts
    GROUP BY us.ecosystem_user_id, us.label_ts
),
click_pit AS (
    SELECT
        us.ecosystem_user_id,
        us.label_ts,
        COUNT(*) AS clicks_14d,
        COUNT(CASE WHEN c.event_type = 'add_to_cart' THEN 1 END) AS add_to_cart_14d,
        COUNT(CASE WHEN c.event_type = 'search' THEN 1 END) AS searches_14d,
        DATE_DIFF('day', MAX(c.event_ts), us.label_ts) AS days_since_last_click,
        MAX(c.event_ts) AS max_click_ts
    FROM user_snapshots AS us
    INNER JOIN {{ source('silver', 'clickstream_events') }} AS c
        ON us.ecosystem_user_id = c.ecosystem_user_id
        AND c.event_ts > us.label_ts - INTERVAL '14' DAY
        AND c.event_ts <= us.label_ts
    GROUP BY us.ecosystem_user_id, us.label_ts
),
fintech_pit AS (
    SELECT
        us.ecosystem_user_id,
        us.label_ts,
        SUM(f.points_delta) AS points_balance_pit,
        ROUND(SUM(CASE WHEN f.event_ts > us.label_ts - INTERVAL '30' DAY THEN f.fintech_spend_usd ELSE 0.0 END), 2) AS fintech_spend_30d,
        COUNT(CASE WHEN f.event_ts > us.label_ts - INTERVAL '30' DAY AND f.event_type = 'card_payment' THEN 1 END) AS fintech_txns_30d,
        MAX(f.event_ts) AS max_ft_ts
    FROM user_snapshots AS us
    INNER JOIN {{ source('silver', 'fintech_loyalty') }} AS f
        ON us.ecosystem_user_id = f.ecosystem_user_id
        AND f.event_ts <= us.label_ts
    GROUP BY us.ecosystem_user_id, us.label_ts
),
future_labels AS (
    SELECT
        us.ecosystem_user_id,
        us.label_ts,
        MAX(CASE WHEN f.event_type = 'card_payment' THEN 1 ELSE 0 END) AS fintech_active_next_14d
    FROM user_snapshots AS us
    INNER JOIN {{ source('silver', 'fintech_loyalty') }} AS f
        ON us.ecosystem_user_id = f.ecosystem_user_id
        AND f.event_ts > us.label_ts
        AND f.event_ts <= us.label_ts + INTERVAL '14' DAY
    GROUP BY us.ecosystem_user_id, us.label_ts
)
SELECT
    us.ecosystem_user_id,
    us.label_ts,
    COALESCE(ep.orders_30d, 0) AS orders_30d,
    COALESCE(ep.ecommerce_spend_30d, 0.0) AS ecommerce_spend_30d,
    COALESCE(ep.promo_exposed_pit, 0) AS promo_exposed_pit,
    COALESCE(cp.clicks_14d, 0) AS clicks_14d,
    COALESCE(cp.add_to_cart_14d, 0) AS add_to_cart_14d,
    COALESCE(cp.searches_14d, 0) AS searches_14d,
    COALESCE(cp.days_since_last_click, 30) AS days_since_last_click,
    COALESCE(fp.points_balance_pit, 0) AS points_balance_pit,
    COALESCE(fp.fintech_spend_30d, 0.0) AS fintech_spend_30d,
    COALESCE(fp.fintech_txns_30d, 0) AS fintech_txns_30d,
    NULLIF(
        GREATEST(
            COALESCE(ep.max_order_ts, TIMESTAMP '1970-01-01 00:00:00 UTC'),
            COALESCE(cp.max_click_ts, TIMESTAMP '1970-01-01 00:00:00 UTC'),
            COALESCE(fp.max_ft_ts, TIMESTAMP '1970-01-01 00:00:00 UTC')
        ),
        TIMESTAMP '1970-01-01 00:00:00 UTC'
    ) AS max_feature_event_ts,
    COALESCE(fl.fintech_active_next_14d, 0) AS fintech_active_next_14d,
    1 - COALESCE(fl.fintech_active_next_14d, 0) AS churned_next_14d
FROM user_snapshots AS us
LEFT JOIN ecom_pit AS ep ON us.ecosystem_user_id = ep.ecosystem_user_id AND us.label_ts = ep.label_ts
LEFT JOIN click_pit AS cp ON us.ecosystem_user_id = cp.ecosystem_user_id AND us.label_ts = cp.label_ts
LEFT JOIN fintech_pit AS fp ON us.ecosystem_user_id = fp.ecosystem_user_id AND us.label_ts = fp.label_ts
LEFT JOIN future_labels AS fl ON us.ecosystem_user_id = fl.ecosystem_user_id AND us.label_ts = fl.label_ts
