# Estimación de Costos FinOps Multi-Cloud (Referencia Mensual)

Escenario base parametrizable en `src/multicloud_lakehouse/finops.py` (`multicloud-lakehouse --finops-report`):
- **Almacenamiento total:** `10 TB` (50% Bronze estándar, 30% Silver, 20% Gold compactado en Parquet Snappy).
- **Cómputo analítico y ETL:** `600` horas-nodo equivalentes/mes (autoscaling + Spot/Preemptible en Bronze/Silver).
- **Datos consultados/escaneados:** `25 TB/mes` (con partition pruning + data skipping).
- **Tráfico de Egress inter-cloud:** comparado entre **arquitectura ingenua (5 TB/mes cross-cloud)** vs **arquitectura optimizada compute-to-data (0.5 TB/mes, solo Gold compactado)**.

| Escenario de despliegue | Storage/mes | Cómputo/mes | Catálogo/Gobierno | Egress Inter-Cloud | Total Estimado/mes | Trade-off principal |
|---|---:|---:|---:|---:|---:|---|
| **AWS Single-Cloud** (S3 + Databricks/EMR + Glue) | ~\$230 | ~\$1,080 | ~\$50 | \$0 | **~\$1,360** | Menor egress, alto lock-in AWS |
| **Azure Single-Cloud** (ADLS Gen2 + Databricks + Purview) | ~\$208 | ~\$1,140 | ~\$90 | \$0 | **~\$1,438** | Integración Microsoft/Entra ID nativa |
| **GCP Single-Cloud** (GCS + BigQuery/Dataproc + Dataplex) | ~\$200 | ~\$980 | ~\$60 | \$0 | **~\$1,240** | BigQuery serverless + menor costo de query |
| **Multi-Cloud Ingenuo** (5 TB egress raw cross-cloud) | ~\$225 | ~\$1,110 | ~\$120 | **~\$450** | **~\$1,905** | Penalización severa por egress inter-cloud |
| **Multi-Cloud Optimizado** (Compute-to-data + Gold 0.5 TB egress) | ~\$225 | ~\$1,060 | ~\$120 | **~\$45** | **~\$1,450** | **Portabilidad real con solo +6–16% vs single-cloud** |

## Palancas FinOps obligatorias
1. **Compute-to-Data:** ejecutar limpieza Bronze→Silver en la misma nube y región donde reside el bucket raw (egress = `\$0`).
2. **Replicar solo Gold compactado:** reduce volumen transferido en `>85%` (Parquet + Snappy + agregación).
3. **Lifecycle automático (Terraform):** transición de Bronze > 90 días a **S3 Glacier Instant Retrieval / Azure Cool / GCS Nearline** (`-50%` en storage frío).
4. **Auto-termination y Spot/Preemptible:** clústeres de transformación con terminación automática tras 15 min de inactividad.
