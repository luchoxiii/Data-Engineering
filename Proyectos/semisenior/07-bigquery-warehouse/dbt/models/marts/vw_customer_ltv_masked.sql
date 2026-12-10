{{
    config(
        materialized = "view",
        tags = ["marts", "bi", "looker_studio", "pii_safe"]
    )
}}

-- Vista autorizada libre de PII directa para Looker Studio y analistas BI.
SELECT
    customer_sk,
    customer_id,
    CONCAT(SUBSTR(full_name, 1, 1), '***') AS customer_display_masked,
    country,
    segment,
    signup_date,
    completed_orders,
    first_order_date,
    last_order_date,
    lifetime_revenue,
    lifetime_margin,
    avg_ticket
FROM {{ ref('mart_customer_ltv') }}
