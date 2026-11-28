-- Daily Cross-Service Conversion Funnel across Clickstream, E-Commerce, and FinTech
WITH click_daily AS (
    SELECT
        CAST(event_ts AS DATE) AS event_date,
        COUNT(DISTINCT ecosystem_user_id) AS clickstream_active_users,
        COUNT(DISTINCT CASE WHEN event_type = 'add_to_cart' THEN ecosystem_user_id END) AS add_to_cart_users
    FROM {{ source('silver', 'clickstream_events') }}
    GROUP BY CAST(event_ts AS DATE)
),
ecom_daily AS (
    SELECT
        CAST(order_ts AS DATE) AS event_date,
        COUNT(DISTINCT ecosystem_user_id) AS ecommerce_buyers,
        COUNT(*) AS orders_count,
        ROUND(SUM(order_amount), 2) AS daily_gmv_usd
    FROM {{ source('silver', 'ecommerce_orders') }}
    GROUP BY CAST(order_ts AS DATE)
),
fintech_daily AS (
    SELECT
        CAST(event_ts AS DATE) AS event_date,
        COUNT(DISTINCT CASE WHEN points_delta > 0 THEN ecosystem_user_id END) AS loyalty_accrual_users,
        COUNT(DISTINCT CASE WHEN event_type = 'card_payment' THEN ecosystem_user_id END) AS fintech_card_users,
        ROUND(SUM(fintech_spend_usd), 2) AS daily_fintech_spend_usd
    FROM {{ source('silver', 'fintech_loyalty') }}
    GROUP BY CAST(event_ts AS DATE)
),
all_dates AS (
    SELECT event_date FROM click_daily
    UNION
    SELECT event_date FROM ecom_daily
    UNION
    SELECT event_date FROM fintech_daily
)
SELECT
    d.event_date,
    COALESCE(c.clickstream_active_users, 0) AS clickstream_active_users,
    COALESCE(c.add_to_cart_users, 0) AS add_to_cart_users,
    COALESCE(e.ecommerce_buyers, 0) AS ecommerce_buyers,
    COALESCE(e.orders_count, 0) AS orders_count,
    COALESCE(e.daily_gmv_usd, 0.0) AS daily_gmv_usd,
    COALESCE(f.loyalty_accrual_users, 0) AS loyalty_accrual_users,
    COALESCE(f.fintech_card_users, 0) AS fintech_card_users,
    COALESCE(f.daily_fintech_spend_usd, 0.0) AS daily_fintech_spend_usd
FROM all_dates AS d
LEFT JOIN click_daily AS c ON d.event_date = c.event_date
LEFT JOIN ecom_daily AS e ON d.event_date = e.event_date
LEFT JOIN fintech_daily AS f ON d.event_date = f.event_date
ORDER BY d.event_date
