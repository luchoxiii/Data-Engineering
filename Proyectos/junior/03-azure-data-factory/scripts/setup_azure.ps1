<#
.SYNOPSIS
    Aprovisiona recursos de Azure para 03-azure-data-factory aplicando
    OWASP A01/A02 (Managed Identity, TLS 1.2, Entra-only auth, sin acceso público a blobs).
#>
param(
    [Parameter(Mandatory = $true)][ValidatePattern('^[A-Za-z0-9._()-]{1,90}$')][string]$ResourceGroup,
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z0-9]{3,24}$')][string]$StorageAccount,
    [Parameter(Mandatory = $true)][ValidatePattern('^[A-Za-z0-9][A-Za-z0-9-]{1,61}[A-Za-z0-9]$')][string]$DataFactoryName,
    [Parameter(Mandatory = $true)][ValidatePattern('^[A-Za-z][A-Za-z0-9-]{1,22}[A-Za-z0-9]$')][string]$KeyVaultName,
    [ValidatePattern('^([a-z0-9][a-z0-9-]{1,61}[a-z0-9])?$')][string]$SqlServerName = "",
    [ValidatePattern('^[A-Za-z0-9_-]{1,128}$')][string]$SqlDatabaseName = "sqldb-retail-dw",
    [ValidatePattern('^[a-z0-9]{2,30}$')][string]$Location = "eastus"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

function Assert-AzSuccess {
    param([Parameter(Mandatory = $true)][string]$StepName)
    if ($LASTEXITCODE -ne 0) {
        throw "Fallo Azure CLI en paso '$StepName' (exit=$LASTEXITCODE)."
    }
}

Write-Host "==> Verificando sesion Azure CLI y extension datafactory"
az account show --query id -o tsv | Out-Null; Assert-AzSuccess "az account show"
az extension add --name datafactory --only-show-errors --yes | Out-Null; Assert-AzSuccess "az extension add datafactory"

$currentUserId = (az ad signed-in-user show --query id -o tsv).Trim(); Assert-AzSuccess "az ad signed-in-user id"
$currentUserUpn = (az ad signed-in-user show --query userPrincipalName -o tsv).Trim(); Assert-AzSuccess "az ad signed-in-user upn"

Write-Host "==> Creando Resource Group: $ResourceGroup ($Location)"
az group create --name $ResourceGroup --location $Location | Out-Null; Assert-AzSuccess "az group create"

Write-Host "==> Creando ADLS Gen2 endurecido (HNS, TLS 1.2, sin acceso publico)"
az storage account create `
    --name $StorageAccount `
    --resource-group $ResourceGroup `
    --location $Location `
    --sku Standard_LRS `
    --kind StorageV2 `
    --hns true `
    --min-tls-version TLS1_2 `
    --allow-blob-public-access false `
    --https-only true | Out-Null; Assert-AzSuccess "az storage account create"

# Crear contenedor via plano de administracion ARM (evita error 403 AuthorizationPermissionMismatch antes de propagar RBAC)
Write-Host "==> Creando contenedor 'datalake' via ARM (container-rm)"
az storage container-rm create `
    --storage-account $StorageAccount `
    --resource-group $ResourceGroup `
    --name datalake | Out-Null; Assert-AzSuccess "az storage container-rm create"

$storageId = (az storage account show --name $StorageAccount --resource-group $ResourceGroup --query id -o tsv).Trim(); Assert-AzSuccess "az storage account show"

Write-Host "==> Asignando 'Storage Blob Data Contributor' al usuario actual para permitir subidas con --auth-mode login"
az role assignment create `
    --assignee-object-id $currentUserId `
    --assignee-principal-type User `
    --role "Storage Blob Data Contributor" `
    --scope "$storageId/blobServices/default/containers/datalake" | Out-Null; Assert-AzSuccess "role assignment user storage"

Write-Host "==> Creando Key Vault con RBAC habilitado: $KeyVaultName"
az keyvault create `
    --name $KeyVaultName `
    --resource-group $ResourceGroup `
    --location $Location `
    --enable-rbac-authorization true | Out-Null; Assert-AzSuccess "az keyvault create"
$kvId = (az keyvault show --name $KeyVaultName --resource-group $ResourceGroup --query id -o tsv).Trim(); Assert-AzSuccess "az keyvault show"

Write-Host "==> Creando Azure Data Factory con Managed Identity asignada por el sistema"
$adfPrincipalId = (az datafactory create `
    --resource-group $ResourceGroup `
    --factory-name $DataFactoryName `
    --location $Location `
    --query "identity.principalId" -o tsv).Trim(); Assert-AzSuccess "az datafactory create"

Write-Host "==> Asignando roles de minimo privilegio a la Managed Identity de ADF ($adfPrincipalId)"
az role assignment create `
    --assignee-object-id $adfPrincipalId `
    --assignee-principal-type ServicePrincipal `
    --role "Storage Blob Data Contributor" `
    --scope "$storageId/blobServices/default/containers/datalake" | Out-Null; Assert-AzSuccess "role assignment adf storage"

az role assignment create `
    --assignee-object-id $adfPrincipalId `
    --assignee-principal-type ServicePrincipal `
    --role "Key Vault Secrets User" `
    --scope $kvId | Out-Null; Assert-AzSuccess "role assignment adf kv"

if ($SqlServerName) {
    Write-Host "==> Creando Azure SQL Server con autenticacion exclusiva Entra ID y TLS 1.2: $SqlServerName"
    az sql server create `
        --name $SqlServerName `
        --resource-group $ResourceGroup `
        --location $Location `
        --enable-ad-only-auth `
        --external-admin-principal-type User `
        --external-admin-name $currentUserUpn `
        --external-admin-sid $currentUserId `
        --minimal-tls-version 1.2 | Out-Null; Assert-AzSuccess "az sql server create"

    Write-Host "==> Habilitando acceso de servicios Azure (ADF) en firewall de Azure SQL"
    az sql server firewall-rule create `
        --resource-group $ResourceGroup `
        --server $SqlServerName `
        --name AllowAzureServices `
        --start-ip-address 0.0.0.0 `
        --end-ip-address 0.0.0.0 | Out-Null; Assert-AzSuccess "az sql server firewall-rule create"

    Write-Host "==> Creando Azure SQL Database (Basic): $SqlDatabaseName"
    az sql db create `
        --resource-group $ResourceGroup `
        --server $SqlServerName `
        --name $SqlDatabaseName `
        --edition Basic `
        --capacity 5 | Out-Null; Assert-AzSuccess "az sql db create"
}

Write-Host "Recursos Azure aprovisionados correctamente. Nota: espere ~60 segundos para propagacion RBAC antes de subir archivos con --auth-mode login."
