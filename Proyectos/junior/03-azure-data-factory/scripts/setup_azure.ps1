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
    [ValidatePattern('^[a-z0-9]{2,30}$')][string]$Location = "eastus",
    [ValidatePattern('^$|^((25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)$')][string]$AdminClientIp = "",
    [switch]$SkipSqlRbacGrant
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
    $publicNetworkFlag = if ($AdminClientIp) { "true" } else { "false" }
    Write-Host "==> Creando Azure SQL Server con autenticacion exclusiva Entra ID, TLS 1.2 y enable-public-network=$publicNetworkFlag : $SqlServerName"
    az sql server create `
        --name $SqlServerName `
        --resource-group $ResourceGroup `
        --location $Location `
        --enable-ad-only-auth `
        --external-admin-principal-type User `
        --external-admin-name $currentUserUpn `
        --external-admin-sid $currentUserId `
        --minimal-tls-version 1.2 `
        --enable-public-network $publicNetworkFlag | Out-Null; Assert-AzSuccess "az sql server create"

    # Nunca abrir regla global AllowAzureServices; usar Managed Private Endpoint de ADF y, opcionalmente, IP administrativa puntual (/32)
    if ($AdminClientIp) {
        Write-Host "==> Creando regla de firewall acotada exclusivamente a AdminClientIp ($AdminClientIp/32)"
        az sql server firewall-rule create `
            --resource-group $ResourceGroup `
            --server $SqlServerName `
            --name AllowAdminClientIp `
            --start-ip-address $AdminClientIp `
            --end-ip-address $AdminClientIp | Out-Null; Assert-AzSuccess "az sql server firewall-rule create admin"
    }

    Write-Host "==> Creando Azure SQL Database (Basic): $SqlDatabaseName"
    az sql db create `
        --resource-group $ResourceGroup `
        --server $SqlServerName `
        --name $SqlDatabaseName `
        --edition Basic `
        --capacity 5 | Out-Null; Assert-AzSuccess "az sql db create"

    $sqlServerId = (az sql server show --name $SqlServerName --resource-group $ResourceGroup --query id -o tsv).Trim(); Assert-AzSuccess "az sql server show"
    $sqlServerFqdn = (az sql server show --name $SqlServerName --resource-group $ResourceGroup --query fullyQualifiedDomainName -o tsv).Trim(); Assert-AzSuccess "az sql server fqdn"

    Write-Host "==> Configurando Managed Virtual Network y Managed Private Endpoint de ADF hacia Azure SQL (sin exposicion publica)"
    az datafactory managed-virtual-network create `
        --resource-group $ResourceGroup `
        --factory-name $DataFactoryName `
        --managed-virtual-network-name default | Out-Null; Assert-AzSuccess "az datafactory managed-virtual-network create"

    $mpeName = "mpe-azure-sql"
    az datafactory managed-private-endpoint create `
        --resource-group $ResourceGroup `
        --factory-name $DataFactoryName `
        --managed-virtual-network-name default `
        --managed-private-endpoint-name $mpeName `
        --private-link-resource-id $sqlServerId `
        --group-id sqlServer | Out-Null; Assert-AzSuccess "az datafactory managed-private-endpoint create"

    $pendingPecId = (az network private-endpoint-connection list --id $sqlServerId --query "[?properties.privateLinkServiceConnectionState.status=='Pending'] | [0].id" -o tsv).Trim()
    if ($pendingPecId) {
        Write-Host "==> Aprobando conexion de Managed Private Endpoint en Azure SQL"
        az network private-endpoint-connection approve --id $pendingPecId --description "Aprobado para Managed Identity de ADF $DataFactoryName" | Out-Null; Assert-AzSuccess "approve private endpoint connection"
    }

    if (-not $SkipSqlRbacGrant) {
        $sqlcmdExe = Get-Command sqlcmd -ErrorAction SilentlyContinue
        if (-not $sqlcmdExe) {
            throw "Falta 'sqlcmd' en PATH para conceder permisos SQL a la Managed Identity de ADF '$DataFactoryName' (instale go-sqlcmd o ejecute con -SkipSqlRbacGrant solo si aplicara el T-SQL manualmente)."
        }
        Write-Host "==> Concediendo permisos SQL de minimo privilegio (esquema adf) a la Managed Identity de ADF '$DataFactoryName'"
        $grantSql = @"
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'adf')
BEGIN
    EXEC('CREATE SCHEMA adf');
END;
IF DATABASE_PRINCIPAL_ID(N'$DataFactoryName') IS NULL
BEGIN
    CREATE USER [$DataFactoryName] FROM EXTERNAL PROVIDER;
END;
GRANT SELECT, INSERT, UPDATE, DELETE, EXECUTE ON SCHEMA::adf TO [$DataFactoryName];
SELECT CASE WHEN DATABASE_PRINCIPAL_ID(N'$DataFactoryName') IS NOT NULL THEN 'ADF_SQL_GRANT_OK' ELSE 'ADF_SQL_GRANT_MISSING' END;
"@
        $grantOut = (& $sqlcmdExe.Source -S $sqlServerFqdn -d $SqlDatabaseName --authentication-method=ActiveDirectoryDefault -h -1 -W -b -Q $grantSql) -join "`n"
        if ($LASTEXITCODE -ne 0 -or $grantOut -notmatch 'ADF_SQL_GRANT_OK') {
            throw "No se pudieron conceder/verificar los permisos SQL para la Managed Identity de ADF '$DataFactoryName' ($grantOut)."
        }
        Write-Host "==> Permisos SQL concedidos y verificados para '$DataFactoryName' (ADF_SQL_GRANT_OK)."
    }
}

Write-Host "Recursos Azure aprovisionados correctamente. Nota: espere ~60 segundos para propagacion RBAC antes de subir archivos con --auth-mode login."
