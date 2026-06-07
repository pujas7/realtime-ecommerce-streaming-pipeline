-- models/staging/stg_ecommerce_events.sql
-- Staging layer: clean and standardize raw events from BigQuery/Parquet

{{ config(materialized='view') }}

SELECT
    event_id,
    event_type,
    user_id,
    session_id,
    CAST(timestamp AS TIMESTAMP)                          AS event_timestamp,
    LOWER(device)                                         AS device,
    UPPER(country)                                        AS country,
    product_id,
    product_name,
    INITCAP(category)                                     AS category,
    COALESCE(price, 0.0)                                  AS price,
    COALESCE(quantity, 1)                                 AS quantity,
    COALESCE(total_amount, price)                         AS total_amount,
    payment_method,
    search_term,
    COALESCE(results_count, 0)                            AS results_count,
    ingestion_timestamp
FROM {{ source('raw', 'ecommerce_events') }}
WHERE event_id IS NOT NULL
  AND user_id  IS NOT NULL
  AND event_type IN ('page_view','product_click','add_to_cart','purchase','search')
