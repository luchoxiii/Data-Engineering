-- Test singular de gobierno: detecta PII sin pseudonimizar en Silver o desvíos contables en el Mart ejecutivo.
SELECT
    'raw_pii_leak_in_silver' AS violation_type,
    order_id AS record_key
FROM {{ ref('orders_silver') }}
WHERE customer_email_sha LIKE '%@%'
   OR LENGTH(customer_email_sha) <> 64

UNION ALL

SELECT
    'revenue_reconciliation_mismatch' AS violation_type,
    CONCAT(CAST(report_date AS VARCHAR), '|', region) AS record_key
FROM {{ ref('executive_revenue_mart') }}
WHERE ABS(total_net_revenue_usd - settled_revenue_usd) > 0.01
