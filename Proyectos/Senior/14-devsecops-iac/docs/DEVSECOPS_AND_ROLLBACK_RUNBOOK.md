# Runbook DevSecOps, GitOps Multi-Ambiente y Rollback Determinístico — Proyecto 14

> **Autor:** Lucho (`@luchoxiii`) — `https://github.com/luchoxiii/Data-Engineering`  
> **Licencia:** MIT License

## 1. Estrategia Multi-Ambiente (`dev` -> `staging` -> `prod`)

Cada ambiente cuenta con aislamiento completo de estado remoto Terraform (`terraform/environments/<env>/backend.tf`) y overlay Kustomize (`k8s/overlays/<env>/kustomization.yaml`):

| Ambiente | Backend Remoto Terraform | State Locking | Réplicas K8s | Aprobación Manual |
| :--- | :--- | :--- | :---: | :---: |
| `dev` | S3 cifrado KMS (`encrypt = true`) | DynamoDB Lock Table | 1 | No (automático tras Policy-as-Code) |
| `staging` | S3 cifrado KMS (`encrypt = true`) | DynamoDB Lock Table | 2 | Opcional en CI/CD |
| `prod` | S3 cifrado KMS (`encrypt = true`) | DynamoDB Lock Table | 3 | **Obligatoria** (`CHG-xxxx` / `APR-xxxx` + GitHub Environment `prod`) |

## 2. Puertas de Seguridad (Shift-Left Policy-as-Code)

Antes de ejecutar cualquier `plan` o `apply`, `devsecops-iac --validate-devsecops` y `.github/workflows/devsecops-iac.yml` verifican:
1. **`TF-001`**: Todos los ambientes usan backend remoto cifrado con locking en DynamoDB.
2. **`TF-002`**: Buckets S3 del Data Lake con cifrado KMS, versionado, bloqueo total de acceso público y denegación de tráfico sin TLS (`aws:SecureTransport = false`).
3. **`TF-003`**: Claves KMS con rotación anual habilitada (`enable_key_rotation = true`) y políticas IAM sin comodines destructivos (`"*"`).
4. **`TF-004`**: Cero reglas con exposición abierta `0.0.0.0/0` en Terraform.
5. **`K8S-001` / `K8S-002` / `K8S-003`**: Namespace con Pod Security Admission `restricted`, pods `runAsNonRoot: true`, `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `drop: ["ALL"]`, `NetworkPolicy` *default-deny* e imágenes con tag inmutable (prohibido `:latest`).
6. **`CI-001`**: Autenticación efímera vía OIDC (`id-token: write`), escaneo Trivy, `terraform validate` y gate de ambiente `prod`.
7. **`SEC-001` / `OCI-001` / `CWE-78`**: Cero secretos hardcodeados, `Containerfile` rootless (`USER appuser`) con imagen FQDN y script PowerShell con `Set-StrictMode` y `[ValidatePattern]`.

## 3. Detección de Drift y Rollback Auditable

- Cada ejecución `apply` aprobada calcula el manifiesto SHA-256 determinístico de los archivos `.tf`, `.yaml` y `.yml` del ambiente y persiste un `rollback_snapshot` en SQLite WAL (`data/warehouse/devsecops_audit.db`).
- La tabla `deployment_runs` está protegida con triggers **WORM (Write-Once-Read-Many)** que abortan cualquier `UPDATE` o `DELETE` (trazabilidad SOC2 / ISO-27001).
- Ante una regresión en `staging` o `prod`:
  1. Consultar el último `snapshot_id` válido en `data/reports/devsecops_summary_<env>.json` o en `rollback_snapshots`.
  2. Ejecutar `devsecops-iac --rollback-snapshot <snapshot_id>` para obtener el diff exacto (`ADDED` / `MODIFIED` / `REMOVED`) y restaurar el commit Git asociado al `target_plan_sha256`.
  3. Re-ejecutar `scripts/deploy_iac.ps1 -Environment prod -Action apply -ApprovalTicket CHG-XXXXXX` vía pipeline GitOps.
