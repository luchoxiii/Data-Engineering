# Arquitectura de la Plataforma de Datos Empresarial End-to-End — Proyecto 15

> **Autor:** Lucho (`@luchoxiii`) — `https://github.com/luchoxiii/Data-Engineering`  
> **Licencia:** MIT License

## 1. Visión de Capas (Kappa + Lambda Lakehouse Medallion)

La plataforma unifica flujos **Batch** (ingesta horaria/diaria) y **Streaming** (eventos en tiempo real con watermark UTC y tolerancia a eventos tardíos) sobre una arquitectura **Medallion (`Bronze -> Silver -> Gold`)**:

1. **Ingesta & Contratos (`ingestion.py`):**
   - Valida esquema, regiones, monedas, canales, estados, precios positivos post-redondeo (`> 0.00`), descuentos explícitos (sin coerción silenciosa a `0`), límites `DECIMAL(14,2)` y detección PCI-DSS de números de tarjeta (Luhn).
   - Enruta anomalías a **DLQ** con causa explícita sin abortar el lote válido.
   - Normaliza todos los timestamps a **UTC ISO-8601** antes de deduplicar por `order_id` con criterio determinístico `(event_timestamp_utc DESC, event_id DESC)`.
2. **Lakehouse Atómico (`lakehouse.py`):**
   - Escribe archivos **Parquet (Snappy)** en staging temporal (`.parquet.tmp`), ejecuta verificación **readback** (`pyarrow.parquet.read_table`) y realiza intercambio atómico (`os.replace`) para evitar corrupción ante caídas.
   - Sincroniza la capa de Serving en SQLite WAL mediante `UPSERT` condicional por antigüedad del evento y recalcula de forma idempotente `mart_platform_kpis` y `stream_window_metrics` segregados por `(window_start_utc, region, currency)` sin mezclar divisas.
3. **Gobernanza, RBAC, Observabilidad SLO y FinOps (`governance_obs.py`):**
   - **RBAC *Deny-by-Default*** con rol mínimo por defecto `analyst`, hashing SHA-256 de identidad y enmascaramiento de emails PII.
   - **SLOs/SLAs:** tasa de error (`dlq_count / bronze_count`), reconciliación financiera exacta (`|Silver - Gold| <= 0.01`) y latencias `p50`/`p95`/`p99`.
   - **Auditoría WORM:** `platform_runs` protegida por triggers SQLite contra `UPDATE` y `DELETE`.
   - **FinOps:** estimación mensual de almacenamiento Medallion, cómputo y streaming con recomendaciones accionables.
4. **Orquestación, dbt e IaC:**
   - **Airflow 2.10+:** `dags/enterprise_platform_dag.py` (`catchup=False`, `max_active_runs=1`, `TaskGroup`).
   - **dbt 1.11+:** `dbt/models/marts/mart_platform_kpis.sql`, `schema.yml` (`data_tests:` y `config.meta`), `profiles.yml` 100% parametrizado con `env_var()`.
   - **Terraform:** `terraform/main.tf` (KMS con rotación anual, S3 bloqueado al público, versionado, TLS obligatorio e IAM de mínimo privilegio).
