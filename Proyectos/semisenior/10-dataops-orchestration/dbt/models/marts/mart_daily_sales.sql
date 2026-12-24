{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['order_date', 'region', 'category']
    )
}}

WITH enriched AS (
    SELECT
        order_date,
        region,
        category,
        is_completed,
        is_cancelled,
        completed_units,
        completed_gross_amount,
        completed_net_amount
    FROM {{ ref('int_orders_enriched') }}
    {% if is_incremental() %}
        {% if var('logical_date', none) %}
        WHERE order_date IN (
            SELECT DISTINCT order_date
            FROM {{ ref('stg_orders') }}
            WHERE logical_date = CAST('{{ var("logical_date") }}' AS DATE)
        )
        {% else %}
        WHERE order_date >= (
            SELECT COALESCE(MAX(order_date) - 3, DATE '1970-01-01')
            FROM {{ this }}
        )
        {% endif %}
    {% endif %}
)

SELECT
    order_date,
    region,
    category,
    SUM(is_completed)::INTEGER AS completed_orders,
    SUM(is_cancelled)::INTEGER AS cancelled_orders,
    SUM(completed_units)::INTEGER AS total_units,
    ROUND(SUM(completed_gross_amount)::NUMERIC, 2)::NUMERIC(14, 2) AS gross_revenue,
    ROUND(SUM(completed_net_amount)::NUMERIC, 2)::NUMERIC(14, 2) AS net_revenue,
    ROUND(
        COALESCE(
            SUM(completed_net_amount)::NUMERIC / NULLIF(SUM(is_completed), 0),
            0
        ),
        2
    )::NUMERIC(12, 2) AS avg_order_value,
    NOW() AS updated_utc
FROM enriched
GROUP BY order_date, region, category
