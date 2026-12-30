-- ============================================================================
-- Vistas listas para Power BI y consultas analíticas KPI (04-retail-data-warehouse)
-- ============================================================================

-- Vista desnormalizada para consumo directo en Power BI / Looker / Tableau
CREATE OR REPLACE VIEW dw.vw_sales_bi AS
SELECT
    f.sale_id,
    d.full_date,
    d.year,
    d.quarter,
    d.month,
    d.month_name,
    d.is_weekend,
    p.product_id,
    p.product_name,
    p.category,
    p.brand,
    p.unit_cost,
    c.customer_id,
    c.segment         AS customer_segment,
    c.city            AS customer_city,
    s.store_id,
    s.store_name,
    s.region          AS store_region,
    s.store_type,
    f.quantity,
    f.unit_price,
    f.discount_pct,
    f.gross_amount,
    f.net_amount,
    f.cost_amount,
    f.margin_amount,
    f.margin_complete
FROM dw.fact_sales f
JOIN dw.dim_date     d ON f.date_sk     = d.date_sk
JOIN dw.dim_product  p ON f.product_sk  = p.product_sk
JOIN dw.dim_customer c ON f.customer_sk = c.customer_sk
JOIN dw.dim_store    s ON f.store_sk    = s.store_sk;

-- Consulta 1: Evolución mensual de ventas, margen y ticket promedio
-- SELECT year, month, COUNT(*) AS transacciones, SUM(quantity) AS unidades,
--        ROUND(SUM(net_amount), 2) AS ventas_netas,
--        ROUND(AVG(net_amount), 2) AS ticket_promedio,
--        ROUND(SUM(margin_amount), 2) AS margen_total
-- FROM dw.vw_sales_bi
-- GROUP BY year, month
-- ORDER BY year, month;

-- Consulta 2: Desempeño por región y sucursal
-- SELECT store_region, store_name, COUNT(*) AS transacciones,
--        ROUND(SUM(net_amount), 2) AS ventas_netas,
--        ROUND(AVG(net_amount), 2) AS ticket_promedio
-- FROM dw.vw_sales_bi
-- GROUP BY store_region, store_name
-- ORDER BY ventas_netas DESC;

-- Consulta 3: Ventas y margen por categoría y segmento de cliente
-- SELECT category, customer_segment,
--        ROUND(SUM(net_amount), 2) AS ventas_netas,
--        ROUND(100.0 * SUM(margin_amount) / NULLIF(SUM(net_amount), 0), 2) AS margen_pct
-- FROM dw.vw_sales_bi
-- GROUP BY category, customer_segment
-- ORDER BY ventas_netas DESC;
