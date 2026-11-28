-- Unified Cross-Vertical Customer 360 Mart (zero raw PII)
WITH users AS (
    SELECT DISTINCT ecosystem_user_id FROM {{ ref('gold_orders_enriched') }}
    UNION
    SELECT DISTINCT ecosystem_user_id FROM {{ source('silver', 'fintech_loyalty') }}
    UNION
    SELECT DISTINCT ecosystem_user_id FROM {{ source('silver', 'clickstream_events') }}
),
ecom_agg AS (
    SELECT
        ecosystem_user_id,
        MAX(customer_email_hash) AS email_hash,
        COUNT(*) AS total_orders,
        COUNT(CASE WHEN order_status = 'delivered' THEN 1 END) AS delivered_orders,
        ROUND(SUM(order_amount), 2) AS total_ecommerce_spend_usd,
        ROUND(SUM(platform_commission_usd), 2) AS total_commission_usd,
        COUNT(DISTINCT merchant_id) AS distinct_merchants,
        MAX(CASE WHEN promo_code = 'CAMP_LOYALTY_2X' THEN 1 ELSE 0 END) AS promo_exposed,
        MIN(order_ts) AS first_order_ts,
        MAX(order_ts) AS last_order_ts
    FROM {{ ref('gold_orders_enriched') }}
    GROUP BY ecosystem_user_id
),
click_agg AS (
    SELECT
        ecosystem_user_id,
        MAX(user_email_hash) AS email_hash,
        COUNT(*) AS total_click_events,
        COUNT(DISTINCT session_id) AS distinct_sessions,
        COUNT(CASE WHEN event_type = 'page_view' THEN 1 END) AS page_views,
        COUNT(CASE WHEN event_type = 'search' THEN 1 END) AS searches,
        COUNT(CASE WHEN event_type = 'add_to_cart' THEN 1 END) AS add_to_carts,
        COUNT(CASE WHEN event_type = 'checkout_start' THEN 1 END) AS checkout_starts,
        max_by(device_type, event_ts) AS latest_device_type,
        max_by(device_os_version, event_ts) AS latest_device_os_version,
        MAX(event_ts) AS last_click_ts
    FROM {{ source('silver', 'clickstream_events') }}
    GROUP BY ecosystem_user_id
),
fintech_agg AS (
    SELECT
        ecosystem_user_id,
        MAX(customer_email_hash) AS email_hash,
        SUM(CASE WHEN points_delta > 0 THEN points_delta ELSE 0 END) AS points_earned,
        SUM(CASE WHEN points_delta < 0 THEN ABS(points_delta) ELSE 0 END) AS points_redeemed,
        SUM(points_delta) AS net_points_balance,
        ROUND(SUM(fintech_spend_usd), 2) AS total_fintech_spend_usd,
        COUNT(CASE WHEN event_type = 'card_payment' THEN 1 END) AS card_payment_count,
        MAX(CASE WHEN event_type = 'card_payment' AND event_ts >= TIMESTAMP '2026-09-15 00:00:00 UTC' THEN 1 ELSE 0 END) AS fintech_retained_post
    FROM {{ source('silver', 'fintech_loyalty') }}
    GROUP BY ecosystem_user_id
)
SELECT
    u.ecosystem_user_id,
    COALESCE(e.email_hash, f.email_hash, c.email_hash) AS email_hash,
    COALESCE(e.total_orders, 0) AS total_orders,
    COALESCE(e.delivered_orders, 0) AS delivered_orders,
    COALESCE(e.total_ecommerce_spend_usd, 0.0) AS total_ecommerce_spend_usd,
    COALESCE(e.total_commission_usd, 0.0) AS total_commission_usd,
    COALESCE(e.distinct_merchants, 0) AS distinct_merchants,
    COALESCE(e.promo_exposed, 0) AS promo_exposed,
    e.first_order_ts,
    e.last_order_ts,
    COALESCE(c.total_click_events, 0) AS total_click_events,
    COALESCE(c.distinct_sessions, 0) AS distinct_sessions,
    COALESCE(c.page_views, 0) AS page_views,
    COALESCE(c.searches, 0) AS searches,
    COALESCE(c.add_to_carts, 0) AS add_to_carts,
    COALESCE(c.checkout_starts, 0) AS checkout_starts,
    ROUND(
        CAST(COALESCE(e.total_orders, 0) AS DOUBLE) / GREATEST(COALESCE(c.add_to_carts, 0), 1),
        4
    ) AS order_per_cart_ratio,
    c.latest_device_type,
    c.latest_device_os_version,
    c.last_click_ts,
    COALESCE(f.points_earned, 0) AS points_earned,
    COALESCE(f.points_redeemed, 0) AS points_redeemed,
    COALESCE(f.net_points_balance, 0) AS net_points_balance,
    COALESCE(f.total_fintech_spend_usd, 0.0) AS total_fintech_spend_usd,
    COALESCE(f.card_payment_count, 0) AS card_payment_count,
    COALESCE(f.fintech_retained_post, 0) AS fintech_retained_post
FROM users AS u
LEFT JOIN ecom_agg AS e ON u.ecosystem_user_id = e.ecosystem_user_id
LEFT JOIN click_agg AS c ON u.ecosystem_user_id = c.ecosystem_user_id
LEFT JOIN fintech_agg AS f ON u.ecosystem_user_id = f.ecosystem_user_id
