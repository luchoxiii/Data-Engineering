{{
    config(
        materialized = "incremental",
        incremental_strategy = "merge",
        unique_key = "order_id",
        partition_by = {
            "field": "order_date",
            "data_type": "date",
            "granularity": "day"
        },
        cluster_by = ["country", "category", "channel"],
        require_partition_filter = false,
        on_schema_change = "sync_all_columns",
        tags = ["marts", "facts", "incremental"]
    )
}}

WITH enriched AS (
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
        gross_margin,
        margin_pct,
        updated_at
    FROM {{ ref('int_orders_enriched') }} AS src
    {% if is_incremental() %}
    WHERE src.updated_at >= (
        SELECT COALESCE(MAX(updated_at), TIMESTAMP('1970-01-01 00:00:00 UTC'))
        FROM {{ this }}
    )
    OR NOT EXISTS (
        SELECT 1
        FROM {{ this }} AS existing
        WHERE existing.order_id = src.order_id
    )
    OR EXISTS (
        SELECT 1
        FROM {{ this }} AS existing
        WHERE existing.order_id = src.order_id
          AND src.updated_at > existing.updated_at
    )
    {% endif %}
),

customers AS (
    SELECT
        customer_sk,
        customer_id
    FROM {{ ref('dim_customers') }}
),

products AS (
    SELECT
        product_sk,
        product_id
    FROM {{ ref('dim_products') }}
)

SELECT
    {{ generate_surrogate_key(['e.order_id']) }} AS order_sk,
    e.order_id,
    e.order_date,
    c.customer_sk,
    p.product_sk,
    e.customer_id,
    e.product_id,
    e.country,
    e.segment,
    e.category,
    e.brand,
    e.channel,
    e.status,
    e.quantity,
    e.unit_price,
    e.discount_pct,
    e.gross_amount,
    e.discount_amount,
    e.net_amount,
    e.cogs_amount,
    e.gross_margin,
    e.margin_pct,
    e.updated_at
FROM enriched AS e
INNER JOIN customers AS c
    ON e.customer_id = c.customer_id
INNER JOIN products AS p
    ON e.product_id = p.product_id
