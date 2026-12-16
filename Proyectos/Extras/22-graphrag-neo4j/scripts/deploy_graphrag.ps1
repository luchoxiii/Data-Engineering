<#
.SYNOPSIS
    Levanta Neo4j 5.26 con Vector Index en local (Podman/Docker Compose) o aplica el esquema Cypher.
.DESCRIPTION
    Valida estrictamente todos los parámetros mediante [ValidatePattern] (prevención CWE-78) y
    lee credenciales únicamente desde variables de entorno (NEO4J_AUTH / NEO4J_PASSWORD).
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidatePattern('^(local-compose|apply-schema)$')]
    [string]$Target,

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^(docker|podman)$')]
    [string]$ContainerCli = "podman",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^(bolt|bolt\+s|bolt\+ssc|neo4j|neo4j\+s|neo4j\+ssc)://[A-Za-z0-9._:-]+$')]
    [string]$Neo4jUri = "bolt://127.0.0.1:7687",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^[A-Za-z][A-Za-z0-9_.-]{1,62}$')]
    [string]$Neo4jUser = "neo4j",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^[A-Za-z][A-Za-z0-9_.-]{1,62}$')]
    [string]$Neo4jDatabase = "neo4j"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$ProjectRoot = Split-Path -Parent $PSScriptRoot

if ($Target -eq "local-compose") {
    if ([string]::IsNullOrWhiteSpace($env:NEO4J_AUTH)) {
        throw "Definí la variable de entorno NEO4J_AUTH (ej. neo4j/ClaveFuerte123!) antes de levantar compose.yaml."
    }
    Write-Host "[GraphRAG Neo4j] Validando compose.yaml (Neo4j 5.26 + Vector Index)..."
    & $ContainerCli compose -f (Join-Path $ProjectRoot "compose.yaml") config | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "compose.yaml inválido." }
    & $ContainerCli compose -f (Join-Path $ProjectRoot "compose.yaml") up -d
    if ($LASTEXITCODE -ne 0) { throw "No se pudo levantar el contenedor Neo4j." }
    Write-Host "[GraphRAG Neo4j] Neo4j Browser en http://127.0.0.1:7474 | Bolt en 127.0.0.1:7687"
    exit 0
}

if ([string]::IsNullOrWhiteSpace($env:NEO4J_PASSWORD)) {
    throw "Definí la variable de entorno NEO4J_PASSWORD antes de ejecutar Target='apply-schema'."
}

$SchemaFile = Join-Path $ProjectRoot "cypher\01_constraints_and_vector_index.cypher"
Write-Host "[GraphRAG Neo4j] Aplicando constraints y Vector Index en $Neo4jUri (db=$Neo4jDatabase)..."
Get-Content $SchemaFile -Raw | & cypher-shell -a $Neo4jUri -u $Neo4jUser -p $env:NEO4J_PASSWORD -d $Neo4jDatabase
if ($LASTEXITCODE -ne 0) { throw "Error aplicando esquema Cypher en Neo4j." }
Write-Host "[GraphRAG Neo4j] Constraints y Vector Index aplicados correctamente."
