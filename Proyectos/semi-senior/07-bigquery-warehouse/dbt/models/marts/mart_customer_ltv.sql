{{
    config(
        materialized = "table",
        cluster_by = ["country", "segment"],
        tags = ["marts", "bi", "looker_studio"]
    )
}}

WITH completed_orders AS (
    SELECT
        customer_id,
        order_date,
        net_amount,
        gross_margin
    FROM {{ ref('fct_orders') }}
    WHERE status = 'completed'
),

aggregated AS (
    SELECT
        customer_id,
        COUNT(1) AS completed_orders,
        MIN(order_date) AS first_order_date,
        MAX(order_date) AS last_order_date,
        ROUND(SUM(net_amount), 2) AS lifetime_revenue,
        ROUND(SUM(gross_margin), 2) AS lifetime_margin,
        ROUND(AVG(net_amount), 2) AS avg_ticket
    FROM completed_orders
    GROUP BY customer_id
),

customers AS (
    SELECT
        customer_sk,
        customer_id,
        full_name,
        country,
        segment,
        signup_date
    FROM {{ ref('dim_customers') }}
)

SELECT
    c.customer_sk,
    c.customer_id,
    c.full_name,
    c.country,
    c.segment,
    c.signup_date,
    COALESCE(a.completed_orders, 0) AS completed_orders,
    a.first_order_date,
    a.last_order_date,
    COALESCE(a.lifetime_revenue, 0.0) AS lifetime_revenue,
    COALESCE(a.lifetime_margin, 0.0) AS lifetime_margin,
    COALESCE(a.avg_ticket, 0.0) AS avg_ticket
FROM customers AS c
LEFT JOIN aggregated AS a
    ON c.customer_id = a.customer_id
