{{
    config(
        materialized = "view",
        tags = ["staging", "pii"]
    )
}}

WITH source_customers AS (
    SELECT
        UPPER(TRIM(CAST(customer_id AS STRING))) AS customer_id,
        TRIM(CAST(full_name AS STRING)) AS full_name,
        LOWER(TRIM(CAST(email AS STRING))) AS normalized_email,
        UPPER(TRIM(CAST(country AS STRING))) AS country,
        TRIM(CAST(segment AS STRING)) AS segment,
        COALESCE(
            SAFE_CAST(signup_date AS DATE),
            SAFE.PARSE_DATE('%Y-%m-%d', TRIM(CAST(signup_date AS STRING)))
        ) AS signup_date
    FROM {{ source('raw_retail', 'raw_customers') }}
    WHERE customer_id IS NOT NULL
      AND TRIM(CAST(customer_id AS STRING)) != ''
),

deduplicated AS (
    SELECT
        customer_id,
        COALESCE(NULLIF(full_name, ''), 'Unknown') AS full_name,
        TO_HEX(SHA256(normalized_email)) AS email_hash,
        COALESCE(NULLIF(country, ''), 'UNKNOWN') AS country,
        COALESCE(NULLIF(segment, ''), 'Consumer') AS segment,
        signup_date
    FROM source_customers
    WHERE signup_date IS NOT NULL
      AND normalized_email IS NOT NULL
      AND STRPOS(normalized_email, '@') > 1
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY customer_id
        ORDER BY signup_date DESC
    ) = 1
)

SELECT
    customer_id,
    full_name,
    email_hash,
    country,
    segment,
    signup_date
FROM deduplicated
