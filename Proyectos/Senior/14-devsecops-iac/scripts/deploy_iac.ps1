<#
.SYNOPSIS
    Despliegue seguro GitOps IaC multi-ambiente (Terraform + Kustomize/Kubernetes) con protección CWE-78.
#>
param(
    [Parameter(Mandatory = $true)][ValidateSet("dev", "staging", "prod")][string]$Environment,
    [ValidateSet("plan", "apply", "validate")][string]$Action = "plan",
    [ValidatePattern('^$|^(CHG-[0-9]{4,10}|APR-[A-Za-z0-9_-]{4,32})$')][string]$ApprovalTicket = "",
    [switch]$DryRun
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

if ($Environment -eq "prod" -and $Action -eq "apply" -and [string]::IsNullOrWhiteSpace($ApprovalTicket)) {
    throw "Bloqueo DevSecOps: aplicar cambios en 'prod' requiere -ApprovalTicket (CHG-xxxx / APR-xxxx)."
}

$ProjectRoot = Split-Path -Parent $PSScriptRoot
$TfEnvDir = Join-Path $ProjectRoot "terraform\environments\$Environment"
$K8sOverlayDir = Join-Path $ProjectRoot "k8s\overlays\$Environment"

if (-not (Test-Path $TfEnvDir)) { throw "Directorio Terraform inexistente: $TfEnvDir" }
if (-not (Test-Path $K8sOverlayDir)) { throw "Overlay Kubernetes inexistente: $K8sOverlayDir" }

Write-Host "==> DevSecOps IaC | Env=$Environment | Action=$Action | DryRun=$DryRun"
if ($DryRun) {
    Write-Host "[DRY-RUN] devsecops-iac --validate-devsecops --json-summary"
    if ($Action -eq "validate") {
        Write-Host "[DRY-RUN] terraform -chdir=$TfEnvDir init -backend=false -input=false"
        Write-Host "[DRY-RUN] terraform -chdir=$TfEnvDir validate"
    } elseif ($Action -eq "plan") {
        Write-Host "[DRY-RUN] terraform -chdir=$TfEnvDir init -input=false"
        Write-Host "[DRY-RUN] terraform -chdir=$TfEnvDir plan -input=false -out=tfplan"
    } else {
        Write-Host "[DRY-RUN] terraform -chdir=$TfEnvDir init -input=false"
        Write-Host "[DRY-RUN] terraform -chdir=$TfEnvDir plan -input=false -out=tfplan"
        Write-Host "[DRY-RUN] terraform -chdir=$TfEnvDir apply -input=false tfplan"
    }
    Write-Host "[DRY-RUN] kubectl kustomize $K8sOverlayDir"
    exit 0
}

if (Get-Command devsecops-iac -ErrorAction SilentlyContinue) {
    & devsecops-iac --validate-devsecops --json-summary
    if ($LASTEXITCODE -ne 0) { throw "Policy-as-Code gate falló (exit=$LASTEXITCODE)" }
}

if (-not (Get-Command terraform -ErrorAction SilentlyContinue)) {
    throw "Terraform CLI no encontrado en PATH."
}

if ($Action -eq "validate") {
    & terraform "-chdir=$TfEnvDir" init -backend=false -input=false
    if ($LASTEXITCODE -ne 0) { throw "terraform init falló (exit=$LASTEXITCODE)" }
    & terraform "-chdir=$TfEnvDir" validate
    if ($LASTEXITCODE -ne 0) { throw "terraform validate falló (exit=$LASTEXITCODE)" }
} elseif ($Action -eq "plan") {
    & terraform "-chdir=$TfEnvDir" init -input=false
    if ($LASTEXITCODE -ne 0) { throw "terraform init falló (exit=$LASTEXITCODE)" }
    & terraform "-chdir=$TfEnvDir" plan -input=false -out=tfplan
    if ($LASTEXITCODE -ne 0) { throw "terraform plan falló (exit=$LASTEXITCODE)" }
} else {
    & terraform "-chdir=$TfEnvDir" init -input=false
    if ($LASTEXITCODE -ne 0) { throw "terraform init falló (exit=$LASTEXITCODE)" }
    & terraform "-chdir=$TfEnvDir" plan -input=false -out=tfplan
    if ($LASTEXITCODE -ne 0) { throw "terraform plan falló (exit=$LASTEXITCODE)" }
    & terraform "-chdir=$TfEnvDir" apply -input=false tfplan
    if ($LASTEXITCODE -ne 0) { throw "terraform apply falló (exit=$LASTEXITCODE)" }
}

if (Get-Command kubectl -ErrorAction SilentlyContinue) {
    & kubectl kustomize $K8sOverlayDir | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "kubectl kustomize falló para '$Environment' (exit=$LASTEXITCODE)" }
}
