# 11. Enterprise Multi-Cloud Lakehouse (AWS + Azure + GCP · Delta Lake + Iceberg v2 · Terraform)

> **Idioma / Language:** [Español](README.md) | **English**

**Senior-level** reference architecture for a portable, cloud-agnostic **Enterprise Multi-Cloud Lakehouse** integrating **AWS S3**, **Azure ADLS Gen2**, and **GCP GCS** with interoperable open table formats (**Delta Lake + Apache Iceberg v2 / UniForm pattern**), central **RBAC/ABAC** federated governance, **FinOps** TCO modeling (quantifying cross-cloud egress), and hardened **Terraform** IaC modules.

---

## Architecture Pattern

**Decoupled Enterprise Multi-Cloud Lakehouse (AWS S3 + Azure ADLS Gen2 + GCP GCS → Open Table Formats Delta Lake & Apache Iceberg v2 over shared Parquet + Federated RBAC Catalog + Terraform IaC)**

```text
AWS S3 (CSV) ──────┐
ADLS Gen2 (JSONL) ─┼──▶ Lakehouse Storage Layer (Single Snappy Parquet)
GCP GCS (CSV) ─────┘          │
                              ▼
             Bronze (Raw) ─▶ Silver (Cross-cloud Dedup + PII SHA-256) ─▶ Gold (USD KPIs)
                    │                                                          │
                    ├─ _delta_log/*.json  (Delta Lake ACID + Time Travel)      │
                    └─ metadata/v*.metadata.json  (Apache Iceberg v2)          │
                                             │                                 ▼
                                             ▼                     Databricks / BigQuery / Trino
                               Central Federated Catalog
                        (Deny-by-Default RBAC · Lineage · Audit Log)
```

---

## Key Deliverables

- **Architecture, Decision Matrix & DR/BCP:** [docs/ARCHITECTURE_AND_DECISIONS.md](docs/ARCHITECTURE_AND_DECISIONS.md) (functional/non-functional requirements, Delta vs Iceberg vs UniForm/XTable trade-offs, Zero-Trust federation, PrivateLink/PSC, and RPO/RTO).
- **Multi-Cloud FinOps Model:** [docs/COST_ESTIMATION.md](docs/COST_ESTIMATION.md) + executable estimator `src/multicloud_lakehouse/finops.py` (`--finops-report`).
- **Hardened Multi-Cloud Terraform Modules (`terraform/`):**
  - `modules/aws_lakehouse`: SSE-KMS S3 with key rotation, 4 public access blocks, versioning, 90d Glacier lifecycle, least-privilege IAM role.
  - `modules/azure_lakehouse`: ADLS Gen2 (`is_hns_enabled=true`), `TLS1_2`, public access disabled, User-Assigned Managed Identity.
  - `modules/gcp_lakehouse`: GCS `uniform_bucket_level_access=true`, `public_access_prevention="enforced"`, 90d Nearline lifecycle, least-privilege Service Account.
  - `modules/governance_catalog`: federated external locations, open formats metadata, and RBAC policy definitions.
- **Executable Demo Pipeline & UniForm Engine (`src/multicloud_lakehouse/`):**
  - Dual **Delta Lake** & **Apache Iceberg v2** metadata over single physical Parquet files (zero data duplication), **Time Travel**, content-hash idempotency, global cross-cloud deduplication, central RBAC catalog with audit logging, and optional Rust `portfolio_fast_core` acceleration with automatic pure-Python fallback.

---

## Local Reproducible Execution

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"

# 1. Audit Terraform modules (AWS/Azure/GCP/Catalog), docs, FinOps & OWASP controls
multicloud-lakehouse --validate-multicloud

# 2. Run 3-cloud Medallion pipeline (AWS S3 + Azure ADLS + GCP GCS -> Delta + Iceberg v2)
multicloud-lakehouse --format both --json-summary

# 3. Inspect FinOps TCO scenarios and Delta vs Iceberg decision matrix
multicloud-lakehouse --finops-report
multicloud-lakehouse --format-matrix

# 4. Run full functional and OWASP security test suite
pytest -q
```

---

## Cloud Deployment & Data Loading

### 1. Multi-Cloud Infrastructure Provisioning (Terraform)
```powershell
# Authenticate via federated identity (never store static cloud keys in Git):
# aws sso login | az login | gcloud auth application-default login
.\scripts\deploy_multicloud.ps1 -Action validate -Environment prod
.\scripts\deploy_multicloud.ps1 -Action plan -Environment prod
```

### 2. Rootless Container (Podman / Docker) & Cloud Mode
```powershell
podman build -t multicloud-lakehouse:latest -f Containerfile .
podman run --rm multicloud-lakehouse:latest --validate-multicloud
```
To run against live AWS/Azure/GCP object stores, install cloud extras `pip install -e ".[aws,azure,gcp]"` and set `EXECUTION_MODE=cloud` with active federated identities (OIDC / Managed Identity / Workload Identity).

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
