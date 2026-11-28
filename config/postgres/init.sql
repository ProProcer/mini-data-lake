-- Initialize databases for Airflow, Iceberg REST Catalog, and live E-Commerce operational store
CREATE DATABASE airflow;
CREATE DATABASE iceberg_catalog;
CREATE DATABASE ecommerce_ops;

\connect ecommerce_ops;

CREATE TABLE IF NOT EXISTS merchants (
    merchant_id VARCHAR(32) PRIMARY KEY,
    merchant_name VARCHAR(128) NOT NULL,
    category VARCHAR(64) NOT NULL,
    commission_rate NUMERIC(5,4) NOT NULL,
    tier VARCHAR(16) NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS products (
    product_id VARCHAR(32) PRIMARY KEY,
    merchant_id VARCHAR(32) NOT NULL REFERENCES merchants(merchant_id),
    product_name VARCHAR(128) NOT NULL,
    category VARCHAR(64) NOT NULL,
    unit_price NUMERIC(10,2) NOT NULL,
    inventory_count INTEGER NOT NULL,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS active_campaigns (
    campaign_id VARCHAR(32) PRIMARY KEY,
    campaign_name VARCHAR(128) NOT NULL,
    bonus_points_multiplier NUMERIC(4,2) NOT NULL,
    min_order_value NUMERIC(10,2) NOT NULL,
    start_date DATE NOT NULL,
    end_date DATE NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT TRUE
);

INSERT INTO merchants (merchant_id, merchant_name, category, commission_rate, tier) VALUES
    ('M001', 'Nova Electronics', 'electronics', 0.0850, 'platinum'),
    ('M002', 'Urban Threads Co', 'fashion', 0.1200, 'gold'),
    ('M003', 'FreshMart Direct', 'groceries', 0.0550, 'platinum'),
    ('M004', 'HomeCraft Living', 'home', 0.1000, 'silver'),
    ('M005', 'GlowLab Beauty', 'beauty', 0.1400, 'gold'),
    ('M006', 'PeakFit Gear', 'sports', 0.0950, 'silver'),
    ('M007', 'BookHaven Store', 'books', 0.0700, 'bronze'),
    ('M008', 'TechPulse Accessories', 'electronics', 0.0900, 'gold')
ON CONFLICT (merchant_id) DO NOTHING;

INSERT INTO products (product_id, merchant_id, product_name, category, unit_price, inventory_count) VALUES
    ('P001', 'M001', 'Wireless ANC Headphones', 'electronics', 189.99, 240),
    ('P002', 'M001', '4K USB-C Monitor', 'electronics', 349.50, 85),
    ('P003', 'M002', 'Merino Wool Sweater', 'fashion', 94.00, 310),
    ('P004', 'M002', 'All-Weather Commuter Jacket', 'fashion', 145.00, 150),
    ('P005', 'M003', 'Organic Pantry Bundle', 'groceries', 58.25, 600),
    ('P006', 'M003', 'Artisan Coffee Roast 1kg', 'groceries', 28.50, 420),
    ('P007', 'M004', 'Ergonomic Desk Lamp', 'home', 64.00, 190),
    ('P008', 'M004', 'Smart Air Purifier', 'home', 219.00, 110),
    ('P009', 'M005', 'Hydrating Serum Kit', 'beauty', 76.00, 275),
    ('P010', 'M006', 'Carbon Running Shoes', 'sports', 159.00, 180),
    ('P011', 'M007', 'Data Systems Engineering Handbook', 'books', 49.99, 500),
    ('P012', 'M008', 'Mechanical Keyboard 75%', 'electronics', 129.00, 210)
ON CONFLICT (product_id) DO NOTHING;

INSERT INTO active_campaigns (campaign_id, campaign_name, bonus_points_multiplier, min_order_value, start_date, end_date) VALUES
    ('CAMP_LOYALTY_2X', 'Cross-Service 2x Bonus Loyalty Promo', 2.00, 50.00, '2026-09-01', '2026-10-31'),
    ('CAMP_FALL_FINTECH', 'FinTech Cardholder Cashback Boost', 1.50, 30.00, '2026-09-15', '2026-11-30')
ON CONFLICT (campaign_id) DO NOTHING;
