<#
.SYNOPSIS
    Aprovisiona recursos de Azure para 03-azure-data-factory aplicando
    OWASP A01/A02 (Managed Identity, TLS 1.2, sin acceso público a blobs).
#>
param(
    [Parameter(Mandatory = $true)][ValidatePattern('^[A-Za-z0-9._()-]{1,90}$')][string]$ResourceGroup,
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z0-9]{3,24}$')][string]$StorageAccount,
    [Parameter(Mandatory = $true)][ValidatePattern('^[A-Za-z0-9][A-Za-z0-9-]{1,61}[A-Za-z0-9]$')][string]$DataFactoryName,
    [Parameter(Mandatory = $true)][ValidatePattern('^[A-Za-z][A-Za-z0-9-]{1,22}[A-Za-z0-9]$')][string]$KeyVaultName,
    [ValidatePattern('^[a-z0-9]{2,30}$')][string]$Location = "eastus"
)

$ErrorActionPreference = "Stop"

Write-Host "==> Creando Resource Group: $ResourceGroup"
az group create --name $ResourceGroup --location $Location | Out-Null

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
    --https-only true | Out-Null

az storage fs create --name datalake --account-name $StorageAccount --auth-mode login | Out-Null

Write-Host "==> Creando Key Vault con RBAC habilitado: $KeyVaultName"
az keyvault create `
    --name $KeyVaultName `
    --resource-group $ResourceGroup `
    --location $Location `
    --enable-rbac-authorization true | Out-Null

Write-Host "==> Creando Azure Data Factory con Managed Identity asignada por el sistema"
$adfPrincipalId = az datafactory create `
    --resource-group $ResourceGroup `
    --factory-name $DataFactoryName `
    --location $Location `
    --query "identity.principalId" -o tsv

$storageId = az storage account show --name $StorageAccount --resource-group $ResourceGroup --query id -o tsv
$kvId = az keyvault show --name $KeyVaultName --resource-group $ResourceGroup --query id -o tsv

Write-Host "==> Asignando roles de minimo privilegio a la Managed Identity de ADF"
az role assignment create `
    --assignee-object-id $adfPrincipalId `
    --assignee-principal-type ServicePrincipal `
    --role "Storage Blob Data Contributor" `
    --scope "$storageId/blobServices/default/containers/datalake" | Out-Null

az role assignment create `
    --assignee-object-id $adfPrincipalId `
    --assignee-principal-type ServicePrincipal `
    --role "Key Vault Secrets User" `
    --scope $kvId | Out-Null

Write-Host "Recursos Azure aprovisionados con privilegios minimos."
