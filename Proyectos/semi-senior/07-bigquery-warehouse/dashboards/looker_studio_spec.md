# Especificación de Dashboard en Looker Studio (`07-bigquery-warehouse`)

## 1. Fuentes de datos recomendadas (BigQuery Connector)

Conectar Looker Studio directamente al dataset **`marts_retail`** (nunca a `raw_retail`, respetando mínimo privilegio OWASP A01):

| Fuente en Looker Studio | Tabla BigQuery | Partición / Clustering | Uso principal |
| :--- | :--- | :--- | :--- |
| `DS_Daily_KPIs` | `<PROJECT_ID>.marts_retail.mart_daily_kpis` | Partición `order_date` · Cluster `channel, category` | Tendencias diarias, ventas por canal/categoría y scorecards |
| `DS_Customer_LTV` | `<PROJECT_ID>.marts_retail.mart_customer_ltv` | Cluster `country, segment` | Ranking de clientes, segmentación y retención |

> **BI Engine (opcional):** habilitar una reserva pequeña de BigQuery BI Engine en el dataset `marts_retail` para respuestas sub-segundo en Looker Studio y menor consumo de slots.

## 2. Campos calculados recomendados

- **Margen %:** `SUM(completed_margin) / NULLIF(SUM(completed_revenue), 0)` (formato porcentaje)
- **Ticket Promedio (AOV):** `SUM(completed_revenue) / NULLIF(SUM(completed_orders), 0)` (formato moneda USD)
- **Tasa de Cancelación:** `SUM(cancelled_orders) / NULLIF(SUM(total_orders), 0)` (formato porcentaje)

## 3. Distribución de páginas y visualizaciones

### Página 1 — Resumen Ejecutivo
- **Filtros globales:** rango de fechas (`order_date` — aprovecha *partition pruning*), `country`, `channel`, `category`.
- **Tarjetas (Scorecards):** Ingresos Completados (`completed_revenue`), Margen Bruto (`completed_margin`), Margen %, Ticket Promedio y Tasa de Cancelación.
- **Serie temporal:** Evolución diaria de `completed_revenue` y `completed_margin` por `order_date`.
- **Barras apiladas:** Ingresos por `category` desglosados por `channel` (`web`, `mobile`, `store`).

### Página 2 — Clientes y Lifetime Value (LTV)
- **Tabla detallada:** Top clientes ordenados por `lifetime_revenue` (`full_name`, `country`, `segment`, `completed_orders`, `lifetime_revenue`, `avg_ticket`).
- **Gráfico de dispersión:** `completed_orders` (eje X) vs `lifetime_revenue` (eje Y), coloreado por `segment` (`Enterprise`, `SMB`, `Consumer`).
- **Mapa geográfico:** Ingresos acumulados por `country` (`AR`, `BR`, `CL`, `CO`, `MX`).
