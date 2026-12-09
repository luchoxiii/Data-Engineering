<#
.SYNOPSIS
    Elimina el Resource Group completo de 03-azure-data-factory para evitar costos.
#>
param(
    [Parameter(Mandatory = $true)][ValidatePattern('^[A-Za-z0-9._()-]{1,90}$')][string]$ResourceGroup
)

$ErrorActionPreference = "Stop"
Write-Warning "Se eliminara el Resource Group '$ResourceGroup' y TODOS sus recursos."
$confirm = Read-Host "Escribi 'ELIMINAR' para confirmar"
if ($confirm -ne "ELIMINAR") {
    Write-Host "Operacion cancelada."
    exit 0
}

az group delete --name $ResourceGroup --yes --no-wait
Write-Host "Eliminacion solicitada para '$ResourceGroup'."
