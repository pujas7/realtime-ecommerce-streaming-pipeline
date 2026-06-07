-- models/marts/dim_customer_metrics.sql
-- Customer-level aggregated metrics for segmentation and ML features

{{ config(materialized='table') }}

WITH purchases AS (
    SELECT
        user_id,
        COUNT(*)                                          AS total_orders,
        SUM(total_amount)                                 AS lifetime_value,
        AVG(total_amount)                                 AS avg_order_value,
        MIN(purchased_at)                                 AS first_purchase_at,
        MAX(purchased_at)                                 AS last_purchase_at,
        COUNT(DISTINCT category)                          AS unique_categories,
        COUNT(DISTINCT DATE(purchased_at))                AS active_days
    FROM {{ ref('fct_purchases') }}
    GROUP BY user_id
),

sessions AS (
    SELECT
        user_id,
        COUNT(DISTINCT session_id)                        AS total_sessions,
        COUNT(CASE WHEN event_type = 'add_to_cart' THEN 1 END) AS cart_events,
        COUNT(CASE WHEN event_type = 'purchase'    THEN 1 END) AS purchase_events
    FROM {{ ref('stg_ecommerce_events') }}
    GROUP BY user_id
)

SELECT
    p.user_id,
    p.total_orders,
    p.lifetime_value,
    p.avg_order_value,
    p.first_purchase_at,
    p.last_purchase_at,
    p.unique_categories,
    p.active_days,
    s.total_sessions,
    s.cart_events,
    s.purchase_events,

    -- Derived metrics
    ROUND(SAFE_DIVIDE(s.purchase_events, s.cart_events), 4)  AS cart_to_purchase_rate,
    DATE_DIFF(CURRENT_DATE(), DATE(p.last_purchase_at), DAY) AS days_since_last_purchase,

    -- Customer segment
    CASE
        WHEN p.lifetime_value >= 500 THEN 'high_value'
        WHEN p.lifetime_value >= 100 THEN 'mid_value'
        ELSE 'low_value'
    END                                                       AS customer_segment

FROM purchases p
LEFT JOIN sessions s USING (user_id)
