-- Federated Trino query joining Iceberg Silver orders with live operational PostgreSQL tables
SELECT
    o.order_id,
    o.ecosystem_user_id,
    o.merchant_id,
    m.merchant_name,
    m.tier AS merchant_tier,
    m.commission_rate,
    o.product_id,
    p.product_name,
    p.category AS product_category,
    o.quantity,
    o.order_amount,
    ROUND(o.order_amount * m.commission_rate, 2) AS platform_commission_usd,
    o.order_status,
    o.promo_code,
    c.campaign_name,
    COALESCE(c.bonus_points_multiplier, 1.0) AS bonus_points_multiplier,
    o.customer_email_hash,
    o.order_ts,
    o.fulfillment_ts
FROM {{ source('silver', 'ecommerce_orders') }} AS o
LEFT JOIN {{ source('postgres_ops', 'merchants') }} AS m
    ON o.merchant_id = m.merchant_id
LEFT JOIN {{ source('postgres_ops', 'products') }} AS p
    ON o.product_id = p.product_id
LEFT JOIN {{ source('postgres_ops', 'active_campaigns') }} AS c
    ON o.promo_code = c.campaign_id
