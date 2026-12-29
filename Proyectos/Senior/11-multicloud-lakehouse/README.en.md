# 11. Enterprise Multi-Cloud Lakehouse (AWS + Azure + GCP · Delta Lake + Iceberg v2 · Terraform)

> **Idioma / Language:** [Español](README.md) | **English**

**Senior-level** reference architecture for a portable, cloud-agnostic **Enterprise Multi-Cloud Lakehouse** integrating **AWS S3**, **Azure ADLS Gen2**, and **GCP GCS** with interoperable open table formats (**Delta Lake + Apache Iceberg v2 / UniForm pattern**), central **RBAC/ABAC** federated governance, **FinOps** TCO modeling (quantifying cross-cloud egress), and hardened **Terraform** IaC modules.

---

## Architecture Pattern

**Decoupled Enterprise Multi-Cloud Lakehouse (AWS S3 + Azure ADLS Gen2 + GCP GCS → Open Table Formats Delta Lake & Apache Iceberg v2 over shared Parquet + Federated RBAC Catalog + Terraform IaC)**

```mermaid
flowchart TB
    subgraph TB1["Trust Boundary 1: Multi-Cloud Raw Sources"]
        S3["AWS S3<br/>(CSV · SSE-KMS · IAM OIDC)"]
        ADLS["Azure ADLS Gen2<br/>(JSONL · HNS · Entra ID)"]
        GCS["GCP GCS<br/>(CSV · CMEK · WIF/ADC)"]
    end

    subgraph TB2["Trust Boundary 2: Ingestion & Validation"]
        ING["Ingestion & Validation<br/>(Exact Decimal · PII SHA-256 · CWE-1236)"]
        QUAR["Masked Quarantine<br/>(Invalid Records · Zero Raw PII)"]
    end

    subgraph TB3["Trust Boundary 3: Unified Lakehouse & Governance"]
        PARQ["Unified Medallion Parquet<br/>(Bronze → Silver Dedup → Gold USD)"]
        OPEN["Delta Lake & Apache Iceberg v2<br/>(PyIceberg · UniForm · Time Travel)"]
        CAT["Federated RBAC Catalog & OS Lock<br/>(Deny-by-Default · Lineage · Audit Log)"]
    end

    subgraph TB4["Trust Boundary 4: Cloud Sync, FinOps & Terraform IaC"]
        SYNC["Multi-Cloud Sync & Serving<br/>(Databricks · BigQuery · Trino)"]
        FINOPS["FinOps TCO Engine<br/>(Cross-Cloud Egress · Tiering)"]
        IAC["Hardened Terraform IaC<br/>(AWS + Azure + GCP + Governance)"]
    end

    S3 --> ING
    ADLS --> ING
    GCS --> ING
    ING -- "Invalid" --> QUAR
    ING --> PARQ
    PARQ --> OPEN
    OPEN --> CAT
    CAT --> SYNC
    CAT --> FINOPS
    IAC -. "Provisions Storage & IAM" .-> PARQ
    IAC -. "RBAC Policies" .-> CAT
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

## Rust Integration & Native Acceleration

This project integrates the shared native Rust accelerator [`portfolio_fast_core`](../../../rust_core/README.md) (a zero-dependency Rust `cdylib` exposed in-process via `ctypes` C-ABI) alongside optional **`orjson`** (Rust SIMD JSON):

- **Accelerated modules & primitives in `src/multicloud_lakehouse/`:**
  - `src/multicloud_lakehouse/security.py`: imports `hash_pii_email_rs`, `hash_pii_batch`, `sanitize_csv_value_rs`, and `sanitize_csv_batch` from `portfolio_fast_core` (wrapped as `hash_pii_email`, `hash_pii_emails_batch`, `sanitize_csv_value`, and `sanitize_csv_values_batch`), consumed by `src/multicloud_lakehouse/pipeline.py` for batch SHA-256 PII pseudonymization and OWASP `CWE-1236` CSV sanitization.
  - `src/multicloud_lakehouse/table_formats.py`: uses `orjson` (`OPT_SORT_KEYS`) when installed to compute deterministic UTF-8 canonical content hashes for Delta/Iceberg snapshot idempotency.
- **Building & installing `rust_core` (optional):**
  ```powershell
  # Windows (PowerShell 5.1+, from this project root)
  Push-Location ..\..\..\rust_core
  cargo test
  cargo build --release
  Copy-Item target\release\portfolio_fast_core.dll python\portfolio_fast_core\portfolio_fast_core.dll -Force
  Pop-Location
  pip install --no-deps --no-build-isolation ..\..\..\rust_core
  ```
  ```bash
  # Linux / macOS / Containers (from this project root)
  (cd ../../../rust_core && cargo test && cargo build --release && cp target/release/libportfolio_fast_core.so python/portfolio_fast_core/)
  pip install --no-deps --no-build-isolation ../../../rust_core
  ```
  *(On macOS copy `libportfolio_fast_core.dylib`. To enable `orjson` as well, run `pip install orjson`.)*
- **Automatic pure-Python fallback & runtime verification:** When the native binary or `orjson` is absent (e.g., minimal rootless containers or CI without a Rust toolchain), execution falls back transparently to pure Python (`hashlib`, `CWE-1236` sanitization, and `json.dumps(..., ensure_ascii=False, sort_keys=True)`) with zero external build requirements. Active status is reported in `--json-summary` under `rust_acceleration` and via:
  ```powershell
  python -c "from multicloud_lakehouse.security import rust_acceleration_status; print(rust_acceleration_status())"
  multicloud-lakehouse --format both --json-summary
  ```

---

## Cloud Deployment & Data Loading

> **Native vs. Portable Coverage in this Repository:** This project ships **native Python SDK adapters for all 3 clouds** (`src/multicloud_lakehouse/storage.py` using `boto3`, `azure-storage-filedatalake` + `azure-identity`, and `google-cloud-storage`) plus **4 hardened Terraform modules** (`terraform/modules/aws_lakehouse`, `azure_lakehouse`, `gcp_lakehouse`, and `governance_catalog`). Downstream compute and catalog engines (Athena/EMR/Glue, Azure Databricks/Unity Catalog/Synapse, BigQuery BigLake/Dataproc) act as **portable consumers** reading the same shared Parquet + **Delta Lake / Apache Iceberg v2 (UniForm)** metadata with zero physical data duplication.

### Multi-Cloud Service Mapping

| Capability | AWS | Microsoft Azure | Google Cloud Platform (GCP) | Repo Support |
| :--- | :--- | :--- | :--- | :--- |
| **Lakehouse Storage (Bronze/Silver/Gold)** | Amazon S3 (`aws_s3_bucket`, SSE-KMS, 4 public access blocks, 90d Glacier IR) | Azure Data Lake Storage Gen2 (`is_hns_enabled=true`, GRS, TLS 1.2+, public network disabled) | Cloud Storage (`uniform_bucket_level_access=true`, `public_access_prevention=enforced`, 90d Nearline) | **Native** (Terraform + `boto3` / `azure-storage-filedatalake` / `google-cloud-storage` SDKs) |
| **Distributed Compute & Processing** | Amazon EMR / AWS Glue / EKS / Databricks on AWS | Azure Databricks / Synapse Spark / AKS | Dataproc / BigQuery BigLake / GKE | **Portable** over shared Parquet + Delta/Iceberg v2 |
| **Warehouse, Catalog & Governance** | AWS Glue Data Catalog + Lake Formation / Athena / Unity Catalog | Unity Catalog (Azure Databricks) + Microsoft Purview | BigLake Metastore + Dataplex + BigQuery External Tables | **Native** (`modules/governance_catalog` + `src/multicloud_lakehouse/catalog.py`) |
| **Identity, IAM/OIDC & Secrets** | IAM OIDC / AWS SSO (`aws_iam_role.lakehouse_compute`) + KMS CMK + Secrets Manager | Entra ID User-Assigned Managed Identity (`id-lakehouse-<env>`) + `Storage Blob Data Contributor` + Key Vault | Service Account (`sa-lakehouse-<env>`) + Workload Identity Federation / ADC + `roles/storage.objectUser` + Secret Manager | **Native** (federated identity, zero static keys) |
| **IaC & Observability** | Terraform `hashicorp/aws` + CloudWatch + CloudTrail | Terraform `hashicorp/azurerm` + Azure Monitor + Activity Logs | Terraform `hashicorp/google` + Cloud Monitoring + Cloud Audit Logs | **Native** (`terraform/main.tf` + `scripts/deploy_multicloud.ps1`) |

### Prerequisites & Rootless Container Validation

```powershell
# 1. Install native SDK extras for all 3 clouds
pip install -e ".[aws,azure,gcp]"

# 2. Copy variable templates (never commit real secrets)
Copy-Item .env.example .env
Copy-Item terraform\terraform.tfvars.example terraform\terraform.tfvars

# 3. Validate all 4 Terraform modules (AWS + Azure + GCP + Catalog) offline
.\scripts\deploy_multicloud.ps1 -Action validate -Environment prod

# 4. Build and verify the rootless OCI container (Podman / Docker)
podman build -t multicloud-lakehouse:latest -f Containerfile .
podman run --rm multicloud-lakehouse:latest --validate-multicloud
```

### AWS Integration

**Native in repo:** `terraform/modules/aws_lakehouse/main.tf` (SSE-KMS S3 with key rotation, public access block, TLS-only policy, 90d Glacier IR lifecycle, least-privilege `aws_iam_role.lakehouse_compute`) and `boto3` client in `src/multicloud_lakehouse/storage.py`.

1. **Federated authentication (AWS SSO / OIDC — zero static keys):**
   ```powershell
   aws sso login --profile data-prod
   $env:AWS_PROFILE = "data-prod"
   $env:AWS_REGION = "us-east-1"
   aws sts get-caller-identity   # Verify <AWS_ACCOUNT_ID> and assumed role
   ```
2. **Provision the AWS Lakehouse module via Terraform:**
   ```powershell
   terraform -chdir=terraform init -input=false
   terraform -chdir=terraform plan -var-file=terraform.tfvars -target=module.aws_lakehouse -target=module.governance_catalog
   terraform -chdir=terraform apply -var-file=terraform.tfvars -target=module.aws_lakehouse -target=module.governance_catalog
   ```
3. **Upload initial raw source file with SSE-KMS encryption:**
   ```powershell
   $env:AWS_S3_BUCKET = "enterprise-lakehouse-aws-raw-<AWS_ACCOUNT_ID>"
   aws s3 cp data/sources/aws_s3/orders_aws.csv "s3://$env:AWS_S3_BUCKET/raw/orders_aws.csv" --sse aws:kms
   aws s3 ls "s3://$env:AWS_S3_BUCKET/raw/"
   ```
4. **Portable AWS consumption:** Register `s3://$env:AWS_S3_BUCKET/gold/executive_cloud_kpis/` as an **Apache Iceberg v2** table in **AWS Glue Data Catalog / Amazon Athena**, or attach it as an *External Location* in **Databricks Unity Catalog** on AWS using `module.aws_lakehouse.lakehouse_role_arn`.

### Microsoft Azure Integration

**Native in repo:** `terraform/modules/azure_lakehouse/main.tf` (Resource Group, ADLS Gen2 `is_hns_enabled=true`, `lakehouse` filesystem, User-Assigned Managed Identity `id-lakehouse-<env>`, `Storage Blob Data Contributor` RBAC) and `DefaultAzureCredential` + `DataLakeServiceClient` in `storage.py`.

1. **Federated authentication via Microsoft Entra ID:**
   ```powershell
   az login --tenant "<AZURE_TENANT_ID>"
   az account set --subscription "<AZURE_SUBSCRIPTION>"
   az account show --query "{subscription:id, tenant:tenantId, user:user.name}"
   ```
2. **Provision ADLS Gen2 and Managed Identity via Terraform:**
   ```powershell
   terraform -chdir=terraform plan -var-file=terraform.tfvars -target=module.azure_lakehouse -target=module.governance_catalog
   terraform -chdir=terraform apply -var-file=terraform.tfvars -target=module.azure_lakehouse -target=module.governance_catalog
   ```
3. **Upload initial JSONL source to `raw/` using Entra ID (`--auth-mode login`, shared keys disabled):**
   ```powershell
   $env:AZURE_STORAGE_ACCOUNT = "stlakehouseazprod01"
   $env:AZURE_CONTAINER = "lakehouse"
   az storage fs file upload `
     --account-name $env:AZURE_STORAGE_ACCOUNT `
     --file-system $env:AZURE_CONTAINER `
     --source data/sources/azure_adls/orders_azure.jsonl `
     --path raw/orders_azure.jsonl `
     --auth-mode login --overwrite true
   ```
4. **Portable Azure consumption:** Attach `abfss://lakehouse@stlakehouseazprod01.dfs.core.windows.net/` to **Azure Databricks (Unity Catalog)** via an Access Connector Managed Identity, or query the Delta Lake tables directly from **Azure Synapse Serverless / Microsoft Fabric**.

### Google Cloud Platform (GCP) Integration

**Native in repo:** `terraform/modules/gcp_lakehouse/main.tf` (GCS with `uniform_bucket_level_access=true`, `public_access_prevention="enforced"`, 90d Nearline lifecycle, least-privilege Service Account `sa-lakehouse-<env>` with `roles/storage.objectUser`) and `google-cloud-storage` client in `storage.py`.

1. **Authenticate with Application Default Credentials (ADC) or Workload Identity Federation:**
   ```powershell
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<GCP_PROJECT_ID>"
   gcloud auth application-default set-quota-project "<GCP_PROJECT_ID>"
   ```
2. **Provision GCS bucket and Service Account via Terraform:**
   ```powershell
   terraform -chdir=terraform plan -var-file=terraform.tfvars -target=module.gcp_lakehouse -target=module.governance_catalog
   terraform -chdir=terraform apply -var-file=terraform.tfvars -target=module.gcp_lakehouse -target=module.governance_catalog
   ```
3. **Upload initial CSV source to `raw/`:**
   ```powershell
   $env:GCP_PROJECT_ID = "<GCP_PROJECT_ID>"
   $env:GCP_GCS_BUCKET = "enterprise-lakehouse-gcp-raw-<GCP_PROJECT_ID>"
   gcloud storage cp data/sources/gcp_gcs/orders_gcp.csv "gs://$env:GCP_GCS_BUCKET/raw/orders_gcp.csv"
   gcloud storage ls "gs://$env:GCP_GCS_BUCKET/raw/"
   ```
4. **Portable GCP consumption:** Create a **BigQuery BigLake** external table pointing to `gs://<GCP_GCS_BUCKET>/gold/executive_cloud_kpis/metadata/*.metadata.json` (Apache Iceberg v2) or inspect Parquet partitions from **Dataplex / Dataproc**.

### Synchronized 3-Cloud Execution (`EXECUTION_MODE=cloud`)

After provisioning all 3 clouds (`.\scripts\deploy_multicloud.ps1 -Action plan -Environment prod -VarFile terraform.tfvars` followed by `-Action apply`), run the Python CLI in fail-closed cloud mode to ingest live `raw/` objects from **AWS S3 + Azure ADLS Gen2 + GCP GCS**, write dual **Delta Lake + Iceberg v2** metadata, and publish each layer across all 3 clouds with per-provider retry tracking:

```powershell
$env:EXECUTION_MODE = "cloud"
$env:TABLE_FORMAT_MODE = "both"
multicloud-lakehouse --mode cloud --format both --role data_engineer --json-summary
```

See [docs/ARCHITECTURE_AND_DECISIONS.md](docs/ARCHITECTURE_AND_DECISIONS.md) (PrivateLink/ExpressRoute/Cloud Interconnect & DR/BCP) and [docs/COST_ESTIMATION.md](docs/COST_ESTIMATION.md) (cross-cloud egress FinOps modeling).

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
