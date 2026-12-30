# 13. Enterprise Data Governance & Quality Platform (Unity Catalog + Purview + Dataplex + dbt + Great Expectations)

> **Idioma / Language:** [Español](README.md) | **English**

**Senior-level** **Enterprise Data Governance & Quality Platform** centralizing dataset inventory and ownership, business glossary, PII sensitivity classification, **Great Expectations**-compatible quality suites, dataset- and column-level lineage, **Deny-by-Default RBAC/ABAC** access control with dynamic PII masking, retention compliance auditing (GDPR/LGPD/SOX), and automated compliance reporting.

---

## Architecture Pattern

**Multi-Catalog Enterprise Data Governance & Quality Platform (Unity Catalog + Microsoft Purview + GCP Dataplex + Great Expectations + dbt Quality Gates + Column-Level Lineage + RBAC/ABAC)**

```mermaid
flowchart TB
    subgraph TB1["Trust Boundary 1: Declarative Catalog, Glossary & Policies YAML"]
        YAML["Declarative Catalog / Glossary / Policies YAML<br/>(datasets_inventory · business_glossary · access_matrix)"]
        DATA["Classified Corporate Datasets<br/>(RESTRICTED_PII · CONFIDENTIAL · INTERNAL)"]
    end

    subgraph TB2["Trust Boundary 2: Great Expectations DQ & Lineage DAG"]
        DQ["Great Expectations Volume-Weighted DQ<br/>(Completeness · Uniqueness · Validity · Hourly Freshness)"]
        LIN["Acyclic Lineage DAG<br/>(Dataset & Column · Upstream/Downstream Impact)"]
    end

    subgraph TB3["Trust Boundary 3: RBAC/ABAC, GDPR Purge & WORM Audit"]
        RBAC["Deny-by-Default RBAC/ABAC Dynamic Masking<br/>(5 Roles · Real-Time PII Redaction)"]
        GDPR["GDPR Purge & SOX Retention<br/>(OS Lock + CAS + Atomic .bak Rollback)"]
        WORM["WORM Audit Triggers<br/>(Immutable audit_access_log · SQLite WAL)"]
    end

    subgraph TB4["Trust Boundary 4: Cloud Catalogs & Compliance Reports"]
        CLOUD["Databricks Unity Catalog / Azure Purview / GCP Dataplex<br/>(SET MASK · Sensitivity Labels · AutoDQ · dbt)"]
        REP["Compliance Reports<br/>(JSON Summary · CWE-1236 Sanitized CSV)"]
    end

    YAML --> DQ
    DATA --> DQ
    YAML --> LIN
    DQ --> RBAC
    LIN --> RBAC
    RBAC --> GDPR
    RBAC --> WORM
    GDPR --> WORM
    RBAC --> CLOUD
    WORM --> REP
    CLOUD --> REP
```

---

## Key Deliverables

- **Catalog, Glossary & Lineage (`catalog/`):** 4 fully owned datasets mapped to Unity Catalog, Purview, and Dataplex; 6 corporate glossary terms; acyclic DAG lineage with column transformations (`customer_email → customer_email_sha`).
- **Data Quality Engine (`expectations/` + `src/data_governance/quality_engine.py`):** Great Expectations suites, GDPR/SOX retention-violation auditing, and Rust-accelerated `CWE-1236` report sanitization (`portfolio_fast_core` + pure-Python fallback).
- **Access Control & Policies (`policies/` + `docs/GOVERNANCE_POLICIES.md`):** Deny-by-Default RBAC/ABAC across 5 enterprise roles with dynamic PII masking and immutable SQLite audit logging.
- **Multi-Cloud Blueprints (`platforms/` + `dbt/`):** Unity Catalog SQL (`SET MASK`, `SET TAGS`, `GRANT`), Microsoft Purview sensitivity/classification JSON, GCP Dataplex AutoDQ YAML, and dbt governance metadata.

---

## Local Reproducible Execution

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"

# 1. Audit 13 governance, catalog, Great Expectations, cloud, and OWASP controls
governance-platform --validate-governance

# 2. Run full quality/retention audit and generate compliance reports
governance-platform --json-summary

# 3. Inspect upstream lineage, downstream impact, and column mappings
governance-platform --lineage orders_silver

# 4. Run functional and OWASP security test suite
pytest -q
```

---

## Rust Integration & Native Acceleration

This project integrates the shared native Rust accelerator [`portfolio_fast_core`](../../../rust_core/README.md) (a zero-dependency Rust `cdylib` loaded in-process via `ctypes` C-ABI) for PII pseudonymization and compliance report sanitization:

- **Accelerated modules & primitives in `src/data_governance/`:**
  - `src/data_governance/security.py`: imports `hash_pii_email_rs`, `sanitize_csv_value_rs`, and `sanitize_csv_batch` from `portfolio_fast_core` (wrapped as `hash_pii_value`, `sanitize_csv_value`, and `sanitize_csv_values_batch`), consumed by `src/data_governance/pipeline.py` for batch `CWE-1236` sanitization of compliance reports, retained datasets, and quarantine CSVs alongside deterministic SHA-256 PII hashing.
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
  *(On macOS copy `libportfolio_fast_core.dylib`.)*
- **Automatic pure-Python fallback & runtime verification:** When the compiled native library is not present (e.g., rootless OCI containers or CI without Rust), execution transparently falls back to pure Python (`hashlib` + `CWE-1236` checks) with zero external build dependencies. Active status is emitted in `--json-summary` under `rust_acceleration` and via:
  ```powershell
  python -c "from data_governance.security import rust_acceleration_status; print(rust_acceleration_status())"
  governance-platform --json-summary
  ```

---

## Cloud Deployment & Data Loading

> **Native vs. Portable Coverage in this Repository:** This project ships **native cloud governance blueprints and automated deployment** (`scripts/deploy_governance.ps1`) for **Databricks Unity Catalog** (`platforms/unity_catalog_grants.sql` — deployable on **AWS, Azure, or GCP**), **Microsoft Purview** (`platforms/purview_classification.json`), and **Google Cloud Dataplex Auto Data Quality** (`platforms/dataplex_dq_spec.yaml`), alongside **dbt** governance tests (`dbt/profiles.yml`, `dbt/models/schema.yml`) and **Great Expectations** suites (`expectations/enterprise_suites.yaml`). For AWS-native estates outside Databricks, the guide provides the direct portable mapping to **AWS Glue Data Catalog + AWS Lake Formation + Amazon Macie + AWS Glue Data Quality**.

### Multi-Cloud Service Mapping

| Capability | AWS | Microsoft Azure | Google Cloud Platform (GCP) | Repo Support |
| :--- | :--- | :--- | :--- | :--- |
| **Central Catalog & Metadata** | Databricks Unity Catalog (on AWS) / AWS Glue Data Catalog | Microsoft Purview (`purview_classification.json`) + Unity Catalog (Azure Databricks) | Google Cloud Dataplex (`dataplex_dq_spec.yaml`) + Data Catalog | **Native** (Unity Catalog, Purview, Dataplex) · **Portable** (AWS Glue) |
| **Data Quality Gates** | AWS Glue Data Quality (DQDL) / Great Expectations on EMR·Glue + dbt | Great Expectations on Azure Databricks / Purview Data Quality + dbt | Dataplex Auto Data Quality (`platforms/dataplex_dq_spec.yaml`) + dbt | **Native** (`expectations/enterprise_suites.yaml`, `dataplex_dq_spec.yaml`, `dbt/`) |
| **RBAC / ABAC & Dynamic PII Masking** | Unity Catalog `SET MASK`/`SET TAGS` (`unity_catalog_grants.sql`) / AWS Lake Formation LF-Tags + Cell Filtering | Microsoft Purview Sensitivity Labels (`RESTRICTED_PII`, `CONFIDENTIAL`, `INTERNAL`) + Unity Catalog | Dataplex Policy Tags (BigQuery Column-Level Security & Dynamic Data Masking) | **Native** (`policies/access_matrix.yaml`, `unity_catalog_grants.sql`, `purview_classification.json`) |
| **PII Discovery & Lineage** | Amazon Macie (PII regex) + Unity Catalog Lineage / OpenLineage | Microsoft Purview Custom Classifiers + Lineage | Cloud DLP / Sensitive Data Protection + Dataplex Data Lineage API | **Native** (`catalog/lineage_graph.yaml`, `purview_classification.json`) · **Portable** (Macie / Cloud DLP) |
| **IAM, OIDC, KMS & Secrets** | IAM OIDC / AWS SSO + KMS CMK + Secrets Manager | Entra ID / Managed Identity + Key Vault (CMEK) | Workload Identity Federation / ADC + Cloud KMS (CMEK) + Secret Manager | **Native** (zero static credentials in Git) |
| **IaC & Compliance Auditing** | Terraform + CloudTrail + Audit Logs | Terraform + Azure Monitor + Purview Audit | Terraform + Cloud Audit Logs + BigQuery Export | **Native** (`scripts/deploy_governance.ps1`, `docs/GOVERNANCE_POLICIES.md`) |

### Pre-Flight Dry-Run & Rootless Container Validation

```powershell
# 1. Install optional Great Expectations and dbt extras
pip install -e ".[ge,dbt]"

# 2. CWE-78-validated Dry-Run across all 3 native targets
.\scripts\deploy_governance.ps1 -Platform unity-catalog -TargetName enterprise_prod_catalog -DryRun
.\scripts\deploy_governance.ps1 -Platform purview -TargetName purview-enterprise-prod -DryRun
.\scripts\deploy_governance.ps1 -Platform dataplex -TargetName enterprise-governance-lake -DryRun

# 3. Rootless OCI container (Podman / Docker)
podman build -t enterprise-data-governance:latest -f Containerfile .
podman run --rm enterprise-data-governance:latest --validate-governance
```

### AWS Integration

**Native (Unity Catalog on AWS) + Portable (AWS Glue Data Catalog / Lake Formation / Macie):**

1. **Federated login to AWS and Databricks Workspace (OAuth/OIDC):**
   ```powershell
   aws sso login --profile governance-prod
   $env:AWS_PROFILE = "governance-prod"
   $env:AWS_REGION = "us-east-1"
   aws sts get-caller-identity   # Verify <AWS_ACCOUNT_ID>

   databricks auth login --host "https://<aws-workspace>.cloud.databricks.com"
   ```
2. **Apply Unity Catalog schemas, `mask_pii_email`/`mask_pii_phone` functions, classification tags, and RBAC grants:**
   ```powershell
   .\scripts\deploy_governance.ps1 `
     -Platform unity-catalog `
     -TargetName enterprise_prod_catalog `
     -DatabricksWarehouseId "<DATABRICKS_SQL_WAREHOUSE_ID>"
   ```
3. **Portable AWS-native equivalent (Glue Data Catalog + Lake Formation LF-Tags + Macie):**
   ```powershell
   aws glue create-database --database-input '{"Name":"enterprise_prod_catalog"}'
   aws lakeformation create-lf-tag --tag-key classification --tag-values RESTRICTED_PII CONFIDENTIAL INTERNAL

   aws lakeformation add-lf-tags-to-resource `
     --resource '{"Table":{"DatabaseName":"enterprise_prod_catalog","Name":"crm_customers_raw"}}' `
     --lf-tags '[{"TagKey":"classification","TagValues":["RESTRICTED_PII"]}]'
   ```
4. **Run dbt quality gates against RDS/Aurora PostgreSQL or Redshift (secrets from AWS Secrets Manager):**
   ```powershell
   $env:DBT_TARGET = "prod"
   $env:POSTGRES_HOST = "<rds-endpoint>.<region>.rds.amazonaws.com"
   $env:POSTGRES_USER = "gov_user"
   $env:POSTGRES_DB = "enterprise_governance"
   $env:POSTGRES_SSLMODE = "require"
   $env:POSTGRES_PASSWORD = aws secretsmanager get-secret-value --secret-id "governance/prod/postgres" --query SecretString --output text
   dbt build --project-dir dbt --profiles-dir dbt
   ```

### Microsoft Azure Integration

**Native in repo:** `platforms/purview_classification.json` (`RESTRICTED_PII`, `CONFIDENTIAL`, `INTERNAL` labels, regex classifiers, collections RBAC), `platforms/unity_catalog_grants.sql` (for **Azure Databricks**), and `scripts/deploy_governance.ps1 -Platform purview`.

1. **Federated authentication with Microsoft Entra ID:**
   ```powershell
   az login --tenant "<AZURE_TENANT_ID>"
   az account set --subscription "<AZURE_SUBSCRIPTION>"
   ```
2. **Verify Microsoft Purview account and apply repository classification manifest:**
   ```powershell
   .\scripts\deploy_governance.ps1 -Platform purview -TargetName purview-enterprise-prod
   az purview account show --name purview-enterprise-prod --resource-group rg-governance-prod
   ```
3. **Apply dynamic PII masking and RBAC on Azure Databricks Unity Catalog (when paired with Purview):**
   ```powershell
   databricks auth login --host "https://adb-<workspace-id>.azuredatabricks.net"
   .\scripts\deploy_governance.ps1 `
     -Platform unity-catalog `
     -TargetName enterprise_prod_catalog `
     -DatabricksWarehouseId "<DATABRICKS_SQL_WAREHOUSE_ID>"
   ```
4. **Run dbt governance tests on Azure Database for PostgreSQL Flexible Server (credentials via Azure Key Vault):**
   ```powershell
   $env:DBT_TARGET = "prod"
   $env:POSTGRES_HOST = "<pg-governance-prod>.postgres.database.azure.com"
   $env:POSTGRES_USER = "gov_user"
   $env:POSTGRES_DB = "enterprise_governance"
   $env:POSTGRES_SSLMODE = "require"
   $env:POSTGRES_PASSWORD = az keyvault secret show --vault-name "<kv-governance-prod>" --name "postgres-password" --query value -o tsv
   dbt build --project-dir dbt --profiles-dir dbt
   ```

### Google Cloud Platform (GCP) Integration

**Native in repo:** `platforms/dataplex_dq_spec.yaml` (`UNIQUENESS`, `COMPLETENESS`, `VALIDITY`, `CONSISTENCY` rules over `orders_silver`) and `scripts/deploy_governance.ps1 -Platform dataplex`.

1. **Authenticate via ADC / Workload Identity Federation:**
   ```powershell
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<GCP_PROJECT_ID>"
   ```
2. **Provision Dataplex Lake/Zone (if new) and deploy the Auto Data Quality scan:**
   ```powershell
   gcloud dataplex lakes create enterprise-governance-lake --location=us-central1 --project="<GCP_PROJECT_ID>"
   gcloud dataplex zones create silver-zone --lake=enterprise-governance-lake --location=us-central1 --type=CURATED --resource-location-type=SINGLE_REGION

   .\scripts\deploy_governance.ps1 `
     -Platform dataplex `
     -TargetName enterprise-governance-lake `
     -GcpProjectId "<GCP_PROJECT_ID>" `
     -GcpRegion us-central1
   ```
3. **Trigger the AutoDQ scan and inspect job compliance results:**
   ```powershell
   gcloud dataplex datascans run enterprise-governance-lake --location=us-central1 --project="<GCP_PROJECT_ID>"
   gcloud dataplex datascans jobs list --datascan=enterprise-governance-lake --location=us-central1 --project="<GCP_PROJECT_ID>"
   ```
4. **Run dbt governance gates on Cloud SQL for PostgreSQL (secrets from Secret Manager):**
   ```powershell
   $env:DBT_TARGET = "prod"
   $env:POSTGRES_HOST = "<cloudsql-private-ip>"
   $env:POSTGRES_USER = "gov_user"
   $env:POSTGRES_DB = "enterprise_governance"
   $env:POSTGRES_SSLMODE = "require"
   $env:POSTGRES_PASSWORD = gcloud secrets versions access latest --secret="governance-postgres-password" --project="<GCP_PROJECT_ID>"
   dbt build --project-dir dbt --profiles-dir dbt
   ```

> **Fail-closed cloud mode:** Setting `GOVERNANCE_MODE=cloud` in `.env` requires live cloud connectivity/SDKs with no silent SQLite fallback. Review GDPR/LGPD/SOX retention policies and role matrices in [docs/GOVERNANCE_POLICIES.md](docs/GOVERNANCE_POLICIES.md).

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
