# Project 14 — Multi-Environment DevSecOps & GitOps IaC (Senior Level)

> **Author:** Lucho (`@luchoxiii`) — [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)  
> **License:** MIT License (`LICENSE`)  
> **Documentación en español:** [README.md](README.md)

Reproducible **DevSecOps & GitOps Infrastructure-as-Code (IaC)** platform for multi-environment (`dev`, `staging`, `prod`) data engineering infrastructure. It combines hardened Terraform modules with encrypted remote state and DynamoDB state locking, Kubernetes manifests enforcing `restricted` Pod Security Admission and *default-deny* `NetworkPolicy`, a GitHub Actions OIDC + Trivy + production approval workflow, a Python **Policy-as-Code** scanner, a SHA-256 **drift** engine, deterministic **rollback** planning, and a **WORM** SQLite WAL audit ledger.

---

## Architecture Pattern

This project implements a **Multi-Environment GitOps + Shift-Left DevSecOps Architecture with Policy-as-Code and WORM Auditing**:

```mermaid
flowchart LR
    DEV["PR / Git Commit<br/>(Terraform + Kustomize)"] --> CI["GitHub Actions OIDC<br/>(Policy-as-Code + Trivy + pytest)"]
    CI --> SCAN["IaC / K8s / Secrets Scanner<br/>(TF-001..004, K8S-001..003, SEC-001)"]
    SCAN -- "CRITICAL/HIGH Failure" --> BLOCK["BLOCKED_POLICY<br/>(Merge / Apply Blocked)"]
    SCAN -- "Passed" --> DRIFT["SHA-256 Drift Engine<br/>(ADDED / MODIFIED / REMOVED)"]
    DRIFT --> GATE{"prod Environment<br/>with CHG/APR Ticket?"}
    GATE -- "No" --> NOAPR["BLOCKED_APPROVAL"]
    GATE -- "Yes / dev / staging" --> APPLY["Plan / Apply + Rollback Snapshot"]
    APPLY --> WORM["SQLite WAL WORM Audit<br/>(Immutable deployment_runs)"]
    APPLY --> REP["Sanitized CSV (CWE-1236)<br/>+ JSON Summary"]
```

### Why this architecture?
- **Shift-Left security gates:** Blocks public S3 buckets, open `0.0.0.0/0` CIDRs, privileged or `:latest` Kubernetes containers, and hardcoded secrets before any cloud apply.
- **Strict environment isolation:** Independent S3 encrypted backends + DynamoDB locks per environment (`dev`, `staging`, `prod`) prevent state corruption and cross-environment blast radius.
- **Forensic auditability & fast recovery:** Every approved `apply` stores a deterministic SHA-256 snapshot and writes an immutable WORM audit record (`UPDATE`/`DELETE` aborted by SQLite triggers) to support deterministic rollback plans.
- **Optional Rust acceleration:** Uses `portfolio_fast_core` (PyO3) for CWE-1236 CSV sanitization and SHA-256 identity hashing, falling back seamlessly to pure Python when not installed.

---

## Quick Local Run

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"

# 1. Run full Policy-as-Code repository audit
.\.venv\Scripts\devsecops-iac.exe --validate-devsecops --json-summary

# 2. Plan & apply in dev (creates rollback snapshot)
.\.venv\Scripts\devsecops-iac.exe --env dev --action plan --json-summary
.\.venv\Scripts\devsecops-iac.exe --env dev --action apply --json-summary

# 3. Production approval gate (blocked without ticket; approved with CHG-202601)
.\.venv\Scripts\devsecops-iac.exe --env prod --action apply --approval-ticket CHG-202601 --json-summary

# 4. Run full test suite (warnings as errors)
.\.venv\Scripts\pytest.exe -q -W error
```

---

## Docker & Podman Reproducibility (Rootless OCI)

```bash
# Docker
docker build -t luchoxiii/devsecops-iac:1.0.0 -f Containerfile .
docker run --rm --read-only --cap-drop ALL --security-opt no-new-privileges:true \
  -v "$(pwd)/data:/app/data" luchoxiii/devsecops-iac:1.0.0 --validate-devsecops --json-summary

# Podman (native rootless)
podman build -t luchoxiii/devsecops-iac:1.0.0 -f Containerfile .
podman run --rm --read-only --cap-drop ALL --security-opt no-new-privileges:true \
  -v "$(pwd)/data:/app/data:Z" luchoxiii/devsecops-iac:1.0.0 --env dev --action plan --json-summary
```

---

## OWASP Top 10 (2021) & CWE Security Controls

| Standard / CWE | Enforced Security Control | Verification & Evidence |
| :--- | :--- | :--- |
| **OWASP A01** — Broken Access Control / **`CWE-22`** | Strict path-traversal validation (`safe_subpath()`, `validate_run_id()`), least-privilege IAM without `"*"` wildcards (`TF-003`), mandatory `CHG-xxxx`/`APR-xxxx` approval gate for `prod`, and fail-closed `EXECUTION_MODE=cloud`. | `src/devsecops_iac/security.py`, `config.py`, `tests/test_security.py` |
| **OWASP A02** — Cryptographic Failures / **`CWE-798`** | Encrypted S3 remote state (`encrypt = true`, `TF-001`), SSE-KMS with automatic annual rotation (`TF-003`), TLS-only bucket policy (`aws:SecureTransport = false` denied, `TF-002`), SHA-256 identity hashing, and zero hardcoded secrets (`SEC-001`, `scan_for_secrets()`, GitHub Actions OIDC). | `terraform/modules/`, `.github/workflows/devsecops-iac.yml`, `iac_scanner.py` |
| **OWASP A03** — Injection / **`CWE-78`** & **`CWE-1236`** | Hardened PowerShell deployment (`Set-StrictMode`, `[ValidatePattern]` in `scripts/deploy_iac.ps1`, zero `shell=True`), parameterized SQLite queries, and CSV formula-injection neutralization (`sanitize_csv_value()`, optional Rust `portfolio_fast_core`). | `scripts/deploy_iac.ps1`, `src/devsecops_iac/security.py`, `tests/test_security.py` |
| **OWASP A05** — Security Misconfiguration | Shift-Left Policy-as-Code rules **`TF-001..004`** (public access blocks, zero `0.0.0.0/0` CIDRs, DynamoDB state locking), **`K8S-001..003`** (Pod Security Admission `restricted`, `runAsNonRoot`, `readOnlyRootFilesystem`, `drop: ["ALL"]`, `NetworkPolicy` default-deny-all, pinned immutable tags — no `:latest`), and rootless OCI image (`USER appuser`). | `policies/iac_security_rules.yaml`, `k8s/base/platform-stack.yaml`, `Containerfile` |
| **OWASP A08** — Software & Data Integrity Failures | Deterministic SHA-256 drift manifests (`ADDED` / `MODIFIED` / `REMOVED`), persisted **WORM rollback snapshots** (`plan_sha256`), and CI/CD OIDC + Trivy IaC/SCA gates (`CI-001`). | `src/devsecops_iac/drift_engine.py`, `tests/test_devsecops_iac.py` |
| **OWASP A09** — Security Logging & Monitoring Failures | Immutable **WORM** SQLite WAL audit ledger (`deployment_runs` protected by triggers aborting `UPDATE`/`DELETE`), structured environment-aware logging, and forensic JSON/CSV reports. | `src/devsecops_iac/drift_engine.py`, `logger.py` |

---

## Rust Integration & Native Acceleration

This project integrates the shared native Rust accelerator [`portfolio_fast_core`](../../../rust_core/README.md) (a zero-dependency Rust `cdylib` loaded in-process via `ctypes` C-ABI) for bulk CSV sanitization and deterministic identity hashing:

- **Accelerated modules & primitives in `src/devsecops_iac/`:**
  - `src/devsecops_iac/security.py`: imports `hash_pii_email_rs`, `sanitize_csv_value_rs`, and `sanitize_csv_batch` from `portfolio_fast_core` (wrapped as `hash_identity`, `sanitize_csv_value`, and `sanitize_csv_values_batch`), consumed by `src/devsecops_iac/drift_engine.py` when exporting OWASP `CWE-1236`-safe compliance CSV reports.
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
- **Automatic pure-Python fallback & runtime verification:** When the native binary is absent (e.g., rootless OCI containers or CI without Cargo/Rust), the module automatically falls back to pure Python (`hashlib` and `CWE-1236` guards) with zero external build requirements. Verify runtime status with:
  ```powershell
  python -c "from devsecops_iac.security import rust_acceleration_status; print(rust_acceleration_status())"
  devsecops-iac --env dev --action plan --json-summary
  ```

---

## Cloud Deployment & Data Loading

> **Native vs. Portable Coverage in this Repository:** This project includes **native AWS Terraform modules** (`terraform/modules/data_lake_storage`, `terraform/modules/secrets_and_kms`, `terraform/environments/{dev,staging,prod}/{backend.tf,main.tf}` with S3 + DynamoDB remote state locking), a **GitHub Actions OIDC + Trivy** workflow (`.github/workflows/devsecops-iac.yml`), a **Policy-as-Code** engine (`policies/iac_security_rules.yaml`), and **100% cloud-portable hardened Kubernetes Kustomize manifests** (`k8s/base/platform-stack.yaml` + `k8s/overlays/{dev,staging,prod}/kustomization.yaml`) that deploy cleanly onto **Amazon EKS**, **Azure AKS**, and **Google GKE**. Exact portable equivalents for **Azure** and **GCP** remote state, KMS/Secrets, and OIDC federation are detailed below.

### Multi-Cloud Service Mapping

| Capability | AWS | Microsoft Azure | Google Cloud Platform (GCP) | Repo Support |
| :--- | :--- | :--- | :--- | :--- |
| **Encrypted Data Lake Storage** | Amazon S3 (`modules/data_lake_storage`, SSE-KMS, public block, TLS-only) | Azure ADLS Gen2 (`is_hns_enabled=true`, CMK, TLS 1.2+, public network disabled) | Google Cloud Storage (`uniform_bucket_level_access`, `public_access_prevention=enforced`, CMEK) | **Native** on AWS · **Portable** on Azure/GCP |
| **Kubernetes Workloads (PSA `restricted`)** | Amazon EKS + Kustomize (`k8s/overlays/{dev,staging,prod}`) | Azure AKS + Kustomize (`k8s/overlays/{dev,staging,prod}`) | Google GKE (Autopilot/Standard) + Kustomize (`k8s/overlays/{dev,staging,prod}`) | **Native multi-cloud** (`k8s/base/platform-stack.yaml`) |
| **Terraform Remote State & Locking** | S3 Bucket (`TF_STATE_BUCKET`) + DynamoDB Lock (`TF_STATE_LOCK_TABLE`) | Azure Storage Account (`azurerm` backend, blob lease lock + Entra ID) | GCS Bucket (`gcs` backend, versioning + native object lock) | **Native** on AWS (`backend.tf`) · **Portable** on Azure/GCP |
| **IAM, OIDC, KMS & Secrets** | GitHub OIDC (`AWS_OIDC_PROD_ROLE_ARN`) + AWS KMS CMK + Secrets Manager (`modules/secrets_and_kms`) | Entra ID Federated Credentials (`azure/login`) + Azure Key Vault + CSI Secrets Store | Workload Identity Federation (`google-github-actions/auth`) + Cloud KMS + Secret Manager | **Native** on AWS (`.github/workflows/devsecops-iac.yml`) · **Portable** on Azure/GCP |
| **Policy-as-Code, CI/CD & Observability** | GitHub Actions + Trivy + `devsecops-iac` + CloudWatch / CloudTrail + WORM SQLite | GitHub Actions + Trivy + `devsecops-iac` + Azure Monitor / Defender for Cloud | GitHub Actions + Trivy + `devsecops-iac` + Cloud Monitoring / SCC | **Native multi-cloud** (`policies/iac_security_rules.yaml`, `drift_engine.py`) |

### AWS Integration

**Native in repo:** `terraform/environments/{dev,staging,prod}/{backend.tf,main.tf}`, `terraform/modules/{data_lake_storage,secrets_and_kms}`, `.github/workflows/devsecops-iac.yml`, and `scripts/deploy_iac.ps1`.

1. **OIDC / AWS SSO login and Terraform remote-state bootstrap (encrypted S3 + DynamoDB lock):**
   ```powershell
   aws sso login --profile devsecops-prod
   $env:AWS_PROFILE = "devsecops-prod"
   $env:CLOUD_REGION = "us-east-1"
   $env:TF_STATE_BUCKET = "enterprise-tfstate-devsecops-14"
   $env:TF_STATE_LOCK_TABLE = "enterprise-tflock-devsecops-14"

   # One-time remote backend bootstrap
   aws s3api create-bucket --bucket $env:TF_STATE_BUCKET --region $env:CLOUD_REGION
   aws s3api put-bucket-versioning --bucket $env:TF_STATE_BUCKET --versioning-configuration Status=Enabled
   aws s3api put-public-access-block --bucket $env:TF_STATE_BUCKET `
     --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
   aws dynamodb create-table --table-name $env:TF_STATE_LOCK_TABLE `
     --attribute-definitions AttributeName=LockID,AttributeType=S `
     --key-schema AttributeName=LockID,KeyType=HASH --billing-mode PAY_PER_REQUEST
   ```
   In GitHub Actions, store `AWS_OIDC_PROD_ROLE_ARN` (`arn:aws:iam::<AWS_ACCOUNT_ID>:role/github-oidc-devsecops-prod`) in Repository Secrets and enforce required reviewers on the protected `prod` Environment.
2. **Run Policy-as-Code audit, Terraform Plan, and change-ticket-gated Apply:**
   ```powershell
   devsecops-iac --validate-devsecops --json-summary
   .\scripts\deploy_iac.ps1 -Environment staging -Action plan -DryRun
   .\scripts\deploy_iac.ps1 -Environment staging -Action plan
   .\scripts\deploy_iac.ps1 -Environment prod -Action apply -ApprovalTicket CHG-202601
   ```
3. **Deploy hardened Kustomize overlays to Amazon EKS (backed by AWS Secrets Manager / IRSA):**
   ```powershell
   aws eks update-kubeconfig --region $env:CLOUD_REGION --name "eks-data-platform-prod"
   kubectl apply -k k8s/overlays/prod
   kubectl get ns data-platform --show-labels   # Confirms pod-security.kubernetes.io/enforce=restricted
   ```

### Microsoft Azure Integration

**Native (K8s Kustomize + Policy-as-Code) + Portable (`azurerm` Terraform backend + AKS + Key Vault):**

1. **Entra ID login & Azure Storage remote state bootstrap (`use_azuread_auth`, zero shared keys):**
   ```powershell
   az login --tenant "<AZURE_TENANT_ID>"
   az account set --subscription "<AZURE_SUBSCRIPTION>"

   az group create --name rg-devsecops-tfstate --location eastus2
   az storage account create --name sttfstatedevsecops14 --resource-group rg-devsecops-tfstate `
     --location eastus2 --sku Standard_GRS --min-tls-version TLS1_2 --allow-blob-public-access false --allow-shared-key-access false
   az storage container create --name tfstate --account-name sttfstatedevsecops14 --auth-mode login
   az keyvault create --name "<kv-devsecops-prod>" --resource-group rg-devsecops-tfstate --location eastus2 --enable-rbac-authorization true
   ```
   In GitHub Actions, authenticate via Entra ID Federated Credentials (`azure/login@v2` with `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID` — no static client secrets) and configure `backend "azurerm"` with native blob-lease state locking.
2. **Validate policies and deploy hardened Kustomize overlays to Azure AKS:**
   ```powershell
   devsecops-iac --validate-devsecops --json-summary
   az aks get-credentials --resource-group rg-data-platform-prod --name aks-data-platform-prod
   kubectl kustomize k8s/overlays/prod | kubectl apply -f -
   kubectl -n data-platform get networkpolicy default-deny-all,deployment data-platform-worker
   ```
   Sync `data-platform-runtime-secret` (referenced in `k8s/base/platform-stack.yaml`) from **Azure Key Vault** via the **Secrets Store CSI Driver** using **AKS Workload Identity**.

### Google Cloud Platform (GCP) Integration

**Native (K8s Kustomize + Policy-as-Code) + Portable (`gcs` Terraform backend + GKE + Secret Manager):**

1. **ADC / Workload Identity Federation login & GCS remote state bootstrap:**
   ```powershell
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<GCP_PROJECT_ID>"

   # Remote bucket for terraform.tfstate with versioning and native GCS locking
   gcloud storage buckets create "gs://tfstate-devsecops-14-<GCP_PROJECT_ID>" `
     --location=us-central1 --uniform-bucket-level-access --public-access-prevention
   gcloud storage buckets update "gs://tfstate-devsecops-14-<GCP_PROJECT_ID>" --versioning

   # Provision Secret Manager secret equivalent to modules/secrets_and_kms
   gcloud secrets create enterprise-data-prod-pipeline-runtime --replication-policy="automatic"
   ```
   In GitHub Actions, authenticate via `google-github-actions/auth@v2` using **Workload Identity Federation** (zero static Service Account JSON keys).
2. **Deploy hardened Kustomize overlays to Google GKE:**
   ```powershell
   devsecops-iac --validate-devsecops --json-summary
   gcloud container clusters get-credentials "gke-data-platform-prod" --region us-central1 --project "<GCP_PROJECT_ID>"
   kubectl apply -k k8s/overlays/prod
   kubectl -n data-platform rollout status deployment/data-platform-worker
   ```
   Project `data-platform-runtime-secret` from **Google Secret Manager** via **External Secrets Operator** or the **Secret Manager CSI Driver** authenticated with GKE Workload Identity.

### Fail-Closed Policy & Rollback Runbook

- **Fail-closed cloud mode:** Setting `EXECUTION_MODE=cloud` prevents silent local simulation in `src/devsecops_iac/drift_engine.py`, guaranteeing real cloud infrastructure changes flow strictly through audited Terraform/kubectl/CI-CD pipelines.
- **Operations runbook:** See [docs/DEVSECOPS_AND_ROLLBACK_RUNBOOK.md](docs/DEVSECOPS_AND_ROLLBACK_RUNBOOK.md) for SHA-256 drift triage, WORM audit queries, and deterministic rollback procedures.
