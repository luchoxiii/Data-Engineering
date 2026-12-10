{{
    config(
        materialized = "table",
        cluster_by = ["country", "segment"],
        tags = ["marts", "dimensions"]
    )
}}

WITH customers AS (
    SELECT
        customer_id,
        full_name,
        email_hash,
        country,
        segment,
        signup_date
    FROM {{ ref('stg_customers') }}
)

SELECT
    {{ generate_surrogate_key(['customer_id']) }} AS customer_sk,
    customer_id,
    full_name,
    email_hash,
    country,
    segment,
    signup_date
FROM customers
