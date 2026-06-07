-- models/marts/fct_purchases.sql
-- Fact table: one row per purchase transaction

{{ config(
    materialized='incremental',
    unique_key='event_id',
    partition_by={'field': 'purchase_date', 'data_type': 'date'},
    cluster_by=['category', 'country']
) }}

SELECT
    event_id,
    user_id,
    session_id,
    event_timestamp                                       AS purchased_at,
    DATE(event_timestamp)                                 AS purchase_date,
    product_id,
    product_name,
    category,
    country,
    device,
    price,
    quantity,
    total_amount,
    payment_method
FROM {{ ref('stg_ecommerce_events') }}
WHERE event_type = 'purchase'

{% if is_incremental() %}
    AND event_timestamp > (SELECT MAX(purchased_at) FROM {{ this }})
{% endif %}
