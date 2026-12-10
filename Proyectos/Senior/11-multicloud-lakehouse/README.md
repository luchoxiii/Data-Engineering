# 11. Lakehouse Empresarial Multi-Cloud (AWS + Azure + GCP · Delta Lake + Iceberg v2 · Terraform)

> **Idioma / Language:** **Español** | [English](README.en.md)

Arquitectura de referencia **Nivel Senior** para un **Lakehouse empresarial portable y agnóstico de nube** que integra **AWS S3**, **Azure ADLS Gen2** y **GCP GCS** bajo formatos abiertos interoperables (**Delta Lake + Apache Iceberg v2 / patrón UniForm**), catálogo federado con **RBAC/ABAC**, estimación **FinOps** (incluyendo impacto de egress cross-cloud) y módulos **Terraform** endurecidos.

---

## Tipo de arquitectura

**Lakehouse Empresarial Multi-Cloud Desacoplado (AWS S3 + Azure ADLS Gen2 + GCP GCS → Open Table Formats Delta Lake & Apache Iceberg v2 sobre Parquet compartido + Catálogo Federado RBAC + IaC Terraform)**

```text
AWS S3 (CSV) ──────┐
ADLS Gen2 (JSONL) ─┼──▶ Capa Storage Lakehouse (Parquet Snappy único)
GCP GCS (CSV) ─────┘          │
                              ▼
             Bronze (Raw) ─▶ Silver (Dedup cross-cloud + PII SHA-256) ─▶ Gold (KPIs USD)
                    │                                                          │
                    ├─ _delta_log/*.json  (Delta Lake ACID + Time Travel)      │
                    └─ metadata/v*.metadata.json  (Apache Iceberg v2)          │
                                             │                                 ▼
                                             ▼                     Databricks / BigQuery / Trino
                               Catálogo Federado Central
                        (RBAC Deny-by-Default · Linaje · Auditoría)
```

---

## Entregables implementados

- **Arquitectura, Matriz de Decisiones y DR/BCP:** [docs/ARCHITECTURE_AND_DECISIONS.md](docs/ARCHITECTURE_AND_DECISIONS.md) (requisitos funcionales/no funcionales, Delta vs Iceberg vs UniForm/XTable, Zero-Trust OIDC/Managed Identity/Workload Identity, PrivateLink/PSC y RPO/RTO).
- **Estimación FinOps Multi-Cloud:** [docs/COST_ESTIMATION.md](docs/COST_ESTIMATION.md) + calculador ejecutable `src/multicloud_lakehouse/finops.py` (`--finops-report`).
- **Módulos Terraform Multi-Cloud (`terraform/`):**
  - `modules/aws_lakehouse`: S3 SSE-KMS con rotación, 4 bloqueos públicos, versioning, lifecycle Glacier 90d, IAM least-privilege.
  - `modules/azure_lakehouse`: ADLS Gen2 (`is_hns_enabled=true`), `TLS1_2`, acceso público deshabilitado, User-Assigned Managed Identity.
  - `modules/gcp_lakehouse`: GCS `uniform_bucket_level_access=true`, `public_access_prevention="enforced"`, lifecycle Nearline 90d, Service Account least-privilege.
  - `modules/governance_catalog`: external locations federadas, formatos Delta/Iceberg y políticas RBAC.
- **Pipeline demostrativo y motor UniForm (`src/multicloud_lakehouse/`):**
  - `storage.py`: abstracción 3-cloud (`aws_s3`, `azure_adls`, `gcp_gcs`) + adaptadores cloud fail-fast.
  - `table_formats.py`: escritura PyArrow Parquet sin duplicación física + commits **Delta Lake** e **Iceberg v2** + **Time Travel** + idempotencia por hash lógico.
  - `catalog.py`: catálogo federado central con **RBAC Deny-by-Default**, bitácora de auditoría y linaje multi-cloud.
  - `security.py`: OWASP `CWE-1236` (acelerado con Rust `portfolio_fast_core` + fallback Python), `CWE-22`, `CWE-400`, `A02` PII `SHA-256` y enmascaramiento en Bronze/cuarentena.
  - `validator.py`: auditoría automatizada de 11 controles IaC/arquitectura/OWASP (`--validate-multicloud`).

---

## Ejecución local reproducible

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"

# 1. Auditar módulos Terraform (AWS/Azure/GCP/Catálogo), docs, FinOps y OWASP
multicloud-lakehouse --validate-multicloud

# 2. Ejecutar flujo demostrativo multi-cloud (AWS S3 + Azure ADLS + GCP GCS -> Delta + Iceberg v2)
multicloud-lakehouse --format both --json-summary

# 3. Consultar estimación FinOps y matriz Delta vs Iceberg
multicloud-lakehouse --finops-report
multicloud-lakehouse --format-matrix

# 4. Ejecutar pruebas funcionales y de seguridad OWASP
pytest -q
```

---

## Despliegue y carga en la nube

### 1. Provisión de infraestructura multi-cloud con Terraform
```powershell
# Autenticación federada previa en cada nube (sin llaves estáticas en código):
# aws sso login | az login | gcloud auth application-default login
.\scripts\deploy_multicloud.ps1 -Action validate -Environment prod
.\scripts\deploy_multicloud.ps1 -Action plan -Environment prod
```

### 2. Contenedor rootless (Podman / Docker) y ejecución cloud
```powershell
podman build -t multicloud-lakehouse:latest -f Containerfile .
podman run --rm multicloud-lakehouse:latest --validate-multicloud
```
Para operar contra buckets reales en AWS/Azure/GCP, instalar extras `pip install -e ".[aws,azure,gcp]"` y ejecutar con `EXECUTION_MODE=cloud` usando identidades federadas (OIDC / Managed Identity / Workload Identity).

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
