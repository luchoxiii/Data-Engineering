{{
    config(
        materialized = "table",
        partition_by = {
            "field": "order_date",
            "data_type": "date",
            "granularity": "day"
        },
        cluster_by = ["channel", "category"],
        require_partition_filter = false,
        tags = ["marts", "bi", "looker_studio"]
    )
}}

WITH orders AS (
    SELECT
        order_date,
        channel,
        category,
        country,
        status,
        quantity,
        net_amount,
        cogs_amount,
        gross_margin
    FROM {{ ref('fct_orders') }}
),

aggregated AS (
    SELECT
        order_date,
        channel,
        category,
        country,
        COUNT(1) AS total_orders,
        COUNTIF(status = 'completed') AS completed_orders,
        COUNTIF(status = 'cancelled') AS cancelled_orders,
        SUM(IF(status = 'completed', quantity, 0)) AS completed_units,
        ROUND(SUM(IF(status = 'completed', net_amount, 0.0)), 2) AS completed_revenue,
        ROUND(SUM(IF(status = 'completed', cogs_amount, 0.0)), 2) AS completed_cogs,
        ROUND(SUM(IF(status = 'completed', gross_margin, 0.0)), 2) AS completed_margin
    FROM orders
    GROUP BY
        order_date,
        channel,
        category,
        country
)

SELECT
    {{ generate_surrogate_key(['order_date', 'channel', 'category', 'country']) }} AS daily_kpi_sk,
    order_date,
    channel,
    category,
    country,
    total_orders,
    completed_orders,
    cancelled_orders,
    completed_units,
    completed_revenue,
    completed_cogs,
    completed_margin,
    COALESCE(ROUND(SAFE_DIVIDE(completed_margin, completed_revenue) * 100.0, 2), 0.0) AS margin_pct,
    COALESCE(ROUND(SAFE_DIVIDE(completed_revenue, completed_orders), 2), 0.0) AS avg_order_value
FROM aggregated
