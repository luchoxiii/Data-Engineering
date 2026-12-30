# Proyecto 14 — DevSecOps & GitOps IaC Multi-Ambiente (Nivel Senior)

> **Autor:** Lucho (`@luchoxiii`) — [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)  
> **Licencia:** MIT License (`LICENSE`)  
> **English documentation:** [README.en.md](README.en.md)

Plataforma **DevSecOps & GitOps Infrastructure-as-Code (IaC)** reproducible para entornos de ingeniería de datos multi-ambiente (`dev`, `staging`, `prod`). Integra módulos Terraform endurecidos con estado remoto cifrado y state locking, manifiestos Kubernetes con *Pod Security Admission* `restricted` y `NetworkPolicy` *default-deny*, pipeline CI/CD GitHub Actions con OIDC + Trivy + aprobación manual para producción, motor **Policy-as-Code** en Python, detector de **drift** SHA-256, planes de **rollback** determinísticos y bitácora de auditoría **WORM** en SQLite WAL.

---

## Tipo de arquitectura

Se implementa una arquitectura **GitOps + Shift-Left DevSecOps Multi-Ambiente con Policy-as-Code y Auditoría WORM**:

```mermaid
flowchart LR
    DEV["PR / Git Commit<br/>(Terraform + Kustomize)"] --> CI["GitHub Actions OIDC<br/>(Policy-as-Code + Trivy + pytest)"]
    CI --> SCAN["Escáner IaC / K8s / Secretos<br/>(TF-001..004, K8S-001..003, SEC-001)"]
    SCAN -- "Falla CRITICAL/HIGH" --> BLOCK["BLOCKED_POLICY<br/>(Merge / Apply bloqueado)"]
    SCAN -- "Aprobado" --> DRIFT["Motor de Drift SHA-256<br/>(ADDED / MODIFIED / REMOVED)"]
    DRIFT --> GATE{"¿Ambiente prod<br/>con ticket CHG/APR?"}
    GATE -- "No" --> NOAPR["BLOCKED_APPROVAL"]
    GATE -- "Sí / dev / staging" --> APPLY["Plan / Apply + Rollback Snapshot"]
    APPLY --> WORM["SQLite WAL WORM Audit<br/>(deployment_runs inmutable)"]
    APPLY --> REP["Reportes CSV (CWE-1236)<br/>+ JSON Summary"]
```

### ¿Por qué esta arquitectura?
- **Prevención antes del despliegue (*Shift-Left*):** Ningún bucket S3 público, CIDR `0.0.0.0/0`, contenedor `root` / `:latest` o secreto hardcodeado puede llegar a producción.
- **Aislamiento de estado por ambiente:** `dev`, `staging` y `prod` mantienen backends S3 independientes con cifrado KMS y bloqueo en DynamoDB para eliminar corrupción de estado concurrente.
- **Trazabilidad forense y recuperación rápida:** Cada `apply` genera un snapshot criptográfico (`plan_sha256`) y registra la corrida en una bitácora WORM inmutable, permitiendo calcular planes de rollback determinísticos.
- **Aceleración opcional en Rust:** Utiliza `portfolio_fast_core` (PyO3) para sanitización masiva CSV (CWE-1236) y hashing SHA-256, con *fallback* automático y transparente a Python puro.

---

## Estructura del proyecto

```text
14-devsecops-iac/
├── .github/workflows/devsecops-iac.yml   # CI/CD con OIDC, Policy-as-Code, Trivy y gate prod
├── Containerfile                         # Imagen OCI rootless (USER appuser, FQDN Python 3.11)
├── docs/DEVSECOPS_AND_ROLLBACK_RUNBOOK.md
├── k8s/
│   ├── base/platform-stack.yaml          # Namespace restricted, Deployment hardened, NetworkPolicy
│   └── overlays/{dev,staging,prod}/kustomization.yaml
├── policies/iac_security_rules.yaml      # Catálogo declarativo Policy-as-Code
├── scripts/deploy_iac.ps1                # Script PowerShell endurecido (Set-StrictMode, ValidatePattern)
├── src/devsecops_iac/
│   ├── config.py                         # Validación estricta CWE-20 de ambiente y tickets CHG/APR
│   ├── drift_engine.py                   # Manifiesto SHA-256, drift, gate prod, rollback y SQLite WORM
│   ├── iac_scanner.py                    # Auditoría Policy-as-Code (Terraform, K8s, CI, Containerfile, AST, secretos)
│   ├── logger.py                         # Logging estructurado con niveles por variable de entorno
│   ├── pipeline.py                       # CLI `devsecops-iac`
│   └── security.py                       # CWE-22, CWE-1236, detección de secretos y puente Rust opcional
├── terraform/
│   ├── environments/{dev,staging,prod}/{backend.tf,main.tf}
│   └── modules/{data_lake_storage,secrets_and_kms}/{main.tf,variables.tf,outputs.tf}
└── tests/
    ├── test_devsecops_iac.py             # Pruebas end-to-end: scanner, drift, gate prod, rollback, WORM
    └── test_security.py                  # Pruebas OWASP: CWE-22, CWE-1236, secretos, fail-closed cloud
```

---

## Ejecución local rápida

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"

# 1. Auditoría completa Policy-as-Code
.\.venv\Scripts\devsecops-iac.exe --validate-devsecops --json-summary

# 2. Plan en dev y apply con creación de rollback snapshot
.\.venv\Scripts\devsecops-iac.exe --env dev --action plan --json-summary
.\.venv\Scripts\devsecops-iac.exe --env dev --action apply --json-summary

# 3. Gate de producción (bloquea sin ticket; aprueba con CHG-202601)
.\.venv\Scripts\devsecops-iac.exe --env prod --action apply --approval-ticket CHG-202601 --json-summary

# 4. Ejecutar suite de pruebas (cero warnings)
.\.venv\Scripts\pytest.exe -q -W error
```

---

## Reproducibilidad en Docker y Podman (OCI Rootless)

```bash
# Con Docker
docker build -t luchoxiii/devsecops-iac:1.0.0 -f Containerfile .
docker run --rm --read-only --cap-drop ALL --security-opt no-new-privileges:true \
  -v "$(pwd)/data:/app/data" luchoxiii/devsecops-iac:1.0.0 --validate-devsecops --json-summary

# Con Podman (rootless nativo)
podman build -t luchoxiii/devsecops-iac:1.0.0 -f Containerfile .
podman run --rm --read-only --cap-drop ALL --security-opt no-new-privileges:true \
  -v "$(pwd)/data:/app/data:Z" luchoxiii/devsecops-iac:1.0.0 --env dev --action plan --json-summary
```

---

## Integración y Aceleración con Rust

Este proyecto integra el acelerador nativo compartido [`portfolio_fast_core`](../../../rust_core/README.md) (crate Rust `cdylib` + wrapper `ctypes` C-ABI sin dependencias externas) para sanitización masiva de reportes CSV y hashing determinístico de identidades:

- **Módulos y primitivas aceleradas en `src/devsecops_iac/`:**
  - `src/devsecops_iac/security.py`: importa `hash_pii_email_rs`, `sanitize_csv_value_rs` y `sanitize_csv_batch` desde `portfolio_fast_core` (expuestos mediante `hash_identity`, `sanitize_csv_value` y `sanitize_csv_values_batch`), consumidos por `src/devsecops_iac/drift_engine.py` al exportar reportes CSV de cumplimiento protegidos contra OWASP `CWE-1236`.
- **Compilación e instalación de `rust_core` (opcional):**
  ```powershell
  # Windows (PowerShell 5.1+, desde la raíz de este proyecto)
  Push-Location ..\..\..\rust_core
  cargo test
  cargo build --release
  Copy-Item target\release\portfolio_fast_core.dll python\portfolio_fast_core\portfolio_fast_core.dll -Force
  Pop-Location
  pip install --no-deps --no-build-isolation ..\..\..\rust_core
  ```
  ```bash
  # Linux / macOS / Contenedores (desde la raíz de este proyecto)
  (cd ../../../rust_core && cargo test && cargo build --release && cp target/release/libportfolio_fast_core.so python/portfolio_fast_core/)
  pip install --no-deps --no-build-isolation ../../../rust_core
  ```
  *(En macOS copiar `libportfolio_fast_core.dylib`.)*
- **Fallback automático a Python puro y verificación en runtime:** Si la biblioteca nativa no está instalada (p. ej. contenedores rootless o pipelines CI sin Cargo/Rust), el código usa automáticamente el fallback equivalente en Python puro (`hashlib` y validación `CWE-1236`) sin requerir compilación externa. Para verificar el estado activo en tiempo de ejecución:
  ```powershell
  python -c "from devsecops_iac.security import rust_acceleration_status; print(rust_acceleration_status())"
  devsecops-iac --env dev --action plan --json-summary
  ```

---

## Despliegue y carga en la nube

> **Cobertura nativa vs. portátil en este repositorio:** Este proyecto incluye **módulos Terraform nativos para AWS** (`terraform/modules/data_lake_storage`, `terraform/modules/secrets_and_kms`, `terraform/environments/{dev,staging,prod}/{backend.tf,main.tf}` con backend remoto S3 + DynamoDB Lock), pipeline **GitHub Actions OIDC + Trivy** (`.github/workflows/devsecops-iac.yml`), escáner **Policy-as-Code** (`policies/iac_security_rules.yaml`) y manifiestos **Kubernetes Kustomize endurecidos 100% portátiles** (`k8s/base/platform-stack.yaml` + `k8s/overlays/{dev,staging,prod}/kustomization.yaml`) desplegables sin cambios estructurales en **Amazon EKS**, **Azure AKS** y **Google GKE**. Para **Azure** y **GCP** se detalla además la equivalencia exacta de backend remoto Terraform, KMS/Secretos e identidad OIDC.

### Matriz de equivalencias Multi-Cloud

| Capacidad | AWS | Microsoft Azure | Google Cloud Platform (GCP) | Soporte en el repo |
| :--- | :--- | :--- | :--- | :--- |
| **Storage Data Lake Cifrado** | Amazon S3 (`modules/data_lake_storage`, SSE-KMS, bloqueo público, TLS-only) | Azure ADLS Gen2 (`is_hns_enabled=true`, CMK, TLS 1.2+, acceso público deshabilitado) | Google Cloud Storage (`uniform_bucket_level_access`, `public_access_prevention=enforced`, CMEK) | **Nativo** en AWS · **Portátil** en Azure/GCP |
| **Orquestación Kubernetes (PSA `restricted`)** | Amazon EKS + Kustomize (`k8s/overlays/{dev,staging,prod}`) | Azure AKS + Kustomize (`k8s/overlays/{dev,staging,prod}`) | Google GKE (Autopilot/Standard) + Kustomize (`k8s/overlays/{dev,staging,prod}`) | **Nativo multi-cloud** (`k8s/base/platform-stack.yaml`) |
| **Terraform Remote State & Locking** | S3 Bucket (`TF_STATE_BUCKET`) + DynamoDB Lock (`TF_STATE_LOCK_TABLE`) | Azure Storage Account (`azurerm` backend, blob lease lock + Entra ID) | GCS Bucket (`gcs` backend, versioning + native object lock) | **Nativo** en AWS (`backend.tf`) · **Portátil** en Azure/GCP |
| **IAM, OIDC, KMS & Secretos** | GitHub OIDC (`AWS_OIDC_PROD_ROLE_ARN`) + AWS KMS CMK + Secrets Manager (`modules/secrets_and_kms`) | Entra ID Federated Credentials (`azure/login`) + Azure Key Vault + CSI Secrets Store | Workload Identity Federation (`google-github-actions/auth`) + Cloud KMS + Secret Manager | **Nativo** en AWS (`.github/workflows/devsecops-iac.yml`) · **Portátil** en Azure/GCP |
| **Policy-as-Code, CI/CD & Observabilidad** | GitHub Actions + Trivy + `devsecops-iac` + CloudWatch / CloudTrail + WORM SQLite | GitHub Actions + Trivy + `devsecops-iac` + Azure Monitor / Defender for Cloud | GitHub Actions + Trivy + `devsecops-iac` + Cloud Monitoring / SCC | **Nativo multi-cloud** (`policies/iac_security_rules.yaml`, `drift_engine.py`) |

### Integración en AWS

**Nativo en el repo:** `terraform/environments/{dev,staging,prod}/{backend.tf,main.tf}`, `terraform/modules/{data_lake_storage,secrets_and_kms}`, `.github/workflows/devsecops-iac.yml` y `scripts/deploy_iac.ps1`.

1. **Autenticación OIDC / AWS SSO y bootstrap del backend remoto (S3 cifrado + DynamoDB lock):**
   ```powershell
   aws sso login --profile devsecops-prod
   $env:AWS_PROFILE = "devsecops-prod"
   $env:CLOUD_REGION = "us-east-1"
   $env:TF_STATE_BUCKET = "enterprise-tfstate-devsecops-14"
   $env:TF_STATE_LOCK_TABLE = "enterprise-tflock-devsecops-14"

   # Bootstrap único del backend remoto (KMS + versioning + public access block + DynamoDB lock)
   aws s3api create-bucket --bucket $env:TF_STATE_BUCKET --region $env:CLOUD_REGION
   aws s3api put-bucket-versioning --bucket $env:TF_STATE_BUCKET --versioning-configuration Status=Enabled
   aws s3api put-public-access-block --bucket $env:TF_STATE_BUCKET `
     --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
   aws dynamodb create-table --table-name $env:TF_STATE_LOCK_TABLE `
     --attribute-definitions AttributeName=LockID,AttributeType=S `
     --key-schema AttributeName=LockID,KeyType=HASH --billing-mode PAY_PER_REQUEST
   ```
   En GitHub Actions, configurar el secreto `AWS_OIDC_PROD_ROLE_ARN` (`arn:aws:iam::<AWS_ACCOUNT_ID>:role/github-oidc-devsecops-prod`) y el Environment protegido `prod` con revisores obligatorios.
2. **Validación Policy-as-Code, Plan y Apply controlado por ticket de cambio:**
   ```powershell
   devsecops-iac --validate-devsecops --json-summary
   .\scripts\deploy_iac.ps1 -Environment staging -Action plan -DryRun
   .\scripts\deploy_iac.ps1 -Environment staging -Action plan
   .\scripts\deploy_iac.ps1 -Environment prod -Action apply -ApprovalTicket CHG-202601
   ```
3. **Despliegue de overlays Kubernetes endurecidos en Amazon EKS (con External Secrets / Secrets Manager):**
   ```powershell
   aws eks update-kubeconfig --region $env:CLOUD_REGION --name "eks-data-platform-prod"
   kubectl apply -k k8s/overlays/prod
   kubectl get ns data-platform --show-labels   # Verifica pod-security.kubernetes.io/enforce=restricted
   ```

### Integración en Microsoft Azure

**Nativo (K8s Kustomize + Policy-as-Code) + Portátil (Terraform `azurerm` backend + AKS + Key Vault):**

1. **Autenticación Entra ID y bootstrap del backend remoto Terraform en Azure Storage (`use_azuread_auth`):**
   ```powershell
   az login --tenant "<AZURE_TENANT_ID>"
   az account set --subscription "<AZURE_SUBSCRIPTION>"

   az group create --name rg-devsecops-tfstate --location eastus2
   az storage account create --name sttfstatedevsecops14 --resource-group rg-devsecops-tfstate `
     --location eastus2 --sku Standard_GRS --min-tls-version TLS1_2 --allow-blob-public-access false --allow-shared-key-access false
   az storage container create --name tfstate --account-name sttfstatedevsecops14 --auth-mode login
   az keyvault create --name "<kv-devsecops-prod>" --resource-group rg-devsecops-tfstate --location eastus2 --enable-rbac-authorization true
   ```
   En GitHub Actions OIDC, federar una App Registration de Entra ID (`azure/login@v2` con `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID`, sin *client secrets*) y configurar `backend "azurerm"` con bloqueo nativo por *blob lease*.
2. **Validar políticas locales y desplegar los overlays Kustomize en Azure AKS:**
   ```powershell
   devsecops-iac --validate-devsecops --json-summary
   az aks get-credentials --resource-group rg-data-platform-prod --name aks-data-platform-prod
   kubectl kustomize k8s/overlays/prod | kubectl apply -f -
   kubectl -n data-platform get networkpolicy default-deny-all,deployment data-platform-worker
   ```
   Vincular `data-platform-runtime-secret` (referenciado en `k8s/base/platform-stack.yaml`) con **Azure Key Vault Provider for Secrets Store CSI Driver** usando **AKS Workload Identity**.

### Integración en Google Cloud Platform (GCP)

**Nativo (K8s Kustomize + Policy-as-Code) + Portátil (Terraform `gcs` backend + GKE + Secret Manager):**

1. **Autenticación ADC / Workload Identity Federation y bootstrap del backend remoto GCS:**
   ```powershell
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<GCP_PROJECT_ID>"

   # Bucket remoto para terraform.tfstate con versioning y bloqueo nativo GCS
   gcloud storage buckets create "gs://tfstate-devsecops-14-<GCP_PROJECT_ID>" `
     --location=us-central1 --uniform-bucket-level-access --public-access-prevention
   gcloud storage buckets update "gs://tfstate-devsecops-14-<GCP_PROJECT_ID>" --versioning

   # Crear secreto gestionado en Secret Manager equivalente a modules/secrets_and_kms
   gcloud secrets create enterprise-data-prod-pipeline-runtime --replication-policy="automatic"
   ```
   En GitHub Actions, usar `google-github-actions/auth@v2` con **Workload Identity Federation** (sin llaves JSON de Service Account).
2. **Desplegar los overlays Kustomize endurecidos en Google GKE:**
   ```powershell
   devsecops-iac --validate-devsecops --json-summary
   gcloud container clusters get-credentials "gke-data-platform-prod" --region us-central1 --project "<GCP_PROJECT_ID>"
   kubectl apply -k k8s/overlays/prod
   kubectl -n data-platform rollout status deployment/data-platform-worker
   ```
   Inyectar `data-platform-runtime-secret` desde **Google Secret Manager** mediante **External Secrets Operator** o **Secret Manager CSI Driver** autenticado con GKE Workload Identity.

### Política *fail-closed* y Runbook de Rollback

- **Política *fail-closed*:** Con `EXECUTION_MODE=cloud`, el motor Python (`src/devsecops_iac/drift_engine.py`) rechaza cualquier simulación local silenciosa para garantizar que toda mutación real pase exclusivamente por Terraform/kubectl/CI-CD auditados.
- **Runbook operativo:** Consultar [docs/DEVSECOPS_AND_ROLLBACK_RUNBOOK.md](docs/DEVSECOPS_AND_ROLLBACK_RUNBOOK.md) para el procedimiento completo de triage de drift SHA-256, auditoría WORM y reversión determinística.
