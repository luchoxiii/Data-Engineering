{{
    config(
        materialized = "view",
        tags = ["intermediate"]
    )
}}

WITH orders AS (
    SELECT
        order_id,
        order_date,
        customer_id,
        product_id,
        channel,
        status,
        quantity,
        unit_price,
        discount_pct,
        updated_at
    FROM {{ ref('stg_orders') }}
),

customers AS (
    SELECT
        customer_id,
        country,
        segment
    FROM {{ ref('stg_customers') }}
),

products AS (
    SELECT
        product_id,
        category,
        brand,
        unit_cost
    FROM {{ ref('stg_products') }}
),

base_amounts AS (
    SELECT
        o.order_id,
        o.order_date,
        o.customer_id,
        o.product_id,
        c.country,
        c.segment,
        p.category,
        p.brand,
        o.channel,
        o.status,
        o.quantity,
        o.unit_price,
        o.discount_pct,
        ROUND(o.quantity * o.unit_price, 2) AS gross_amount,
        ROUND(o.quantity * o.unit_price * (o.discount_pct / 100.0), 2) AS discount_amount,
        ROUND(o.quantity * p.unit_cost, 2) AS cogs_amount,
        o.updated_at
    FROM orders AS o
    INNER JOIN customers AS c
        ON o.customer_id = c.customer_id
    INNER JOIN products AS p
        ON o.product_id = p.product_id
),

net_amounts AS (
    SELECT
        order_id,
        order_date,
        customer_id,
        product_id,
        country,
        segment,
        category,
        brand,
        channel,
        status,
        quantity,
        unit_price,
        discount_pct,
        gross_amount,
        discount_amount,
        ROUND(gross_amount - discount_amount, 2) AS net_amount,
        cogs_amount,
        updated_at
    FROM base_amounts
)

SELECT
    order_id,
    order_date,
    customer_id,
    product_id,
    country,
    segment,
    category,
    brand,
    channel,
    status,
    quantity,
    unit_price,
    discount_pct,
    gross_amount,
    discount_amount,
    net_amount,
    cogs_amount,
    ROUND(net_amount - cogs_amount, 2) AS gross_margin,
    COALESCE(ROUND(SAFE_DIVIDE(net_amount - cogs_amount, net_amount) * 100.0, 2), 0.0) AS margin_pct,
    updated_at
FROM net_amounts
