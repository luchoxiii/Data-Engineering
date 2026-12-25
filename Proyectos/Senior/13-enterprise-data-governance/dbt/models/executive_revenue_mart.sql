{{ config(materialized='table', tags=['gold', 'bi', 'executive']) }}

WITH orders_agg AS (
    SELECT
        order_date AS report_date,
        region,
        COUNT(*) AS completed_orders,
        ROUND(SUM(net_amount_usd), 2) AS total_net_revenue_usd
    FROM {{ ref('orders_silver') }}
    WHERE status = 'completed'
    GROUP BY order_date, region
),
payments_agg AS (
    SELECT
        p.settlement_date AS report_date,
        o.region,
        ROUND(SUM(p.settled_amount_usd), 2) AS settled_revenue_usd
    FROM {{ ref('payments_ledger_gold') }} AS p
    INNER JOIN {{ ref('orders_silver') }} AS o
        ON p.order_id = o.order_id
    GROUP BY p.settlement_date, o.region
)
SELECT
    o.report_date,
    o.region,
    o.completed_orders,
    o.total_net_revenue_usd,
    COALESCE(p.settled_revenue_usd, 0.00) AS settled_revenue_usd
FROM orders_agg AS o
LEFT JOIN payments_agg AS p
    ON o.report_date = p.report_date
   AND o.region = p.region
