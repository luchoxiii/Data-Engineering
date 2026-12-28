<#
.SYNOPSIS
    Sube el job PySpark a S3 con cifrado en reposo (SSE-S3) y envía un Step endurecido
    a AWS EMR usando archivo JSON temporal (evita stripping de comillas en PowerShell 5.1).
#>
param(
    [Parameter(Mandatory = $true)][ValidatePattern('^j-[A-Z0-9]{10,16}$')][string]$ClusterId,
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$')][string]$BucketName,
    [ValidatePattern('^[a-z]{2}(-[a-z]+)+-\d$')][string]$Region = "us-east-1",
    [ValidatePattern('^[a-zA-Z0-9/_-]{1,120}$')][string]$RawPrefix = "raw",
    [ValidatePattern('^[a-zA-Z0-9/_-]{1,120}$')][string]$OutputPrefix = "curated/orders_analytics",
    [ValidatePattern('^[a-zA-Z0-9/_-]{1,120}$')][string]$QuarantinePrefix = "quarantine/orders_rejected",
    [ValidateRange(2, 256)][int]$Partitions = 8,
    [ValidateRange(2, 64)][int]$SaltBuckets = 8
)

$ErrorActionPreference = "Stop"

function Invoke-Checked {
    param([scriptblock]$Cmd, [string]$StepName)
    & $Cmd
    if ($LASTEXITCODE -ne 0) {
        throw "Falló '$StepName' (exit code $LASTEXITCODE)."
    }
}

$jobS3Uri = "s3://$BucketName/jobs/spark_job.py"
Write-Host "==> Subiendo script PySpark cifrado (SSE AES256) a $jobS3Uri"
Invoke-Checked {
    aws s3 cp "src/spark_processing/spark_job.py" $jobS3Uri `
        --region $Region `
        --sse AES256 | Out-Null
} "aws s3 cp spark_job.py"

$runId = [guid]::NewGuid().ToString()
$stepsPayload = @(
    @{
        Name            = "08-spark-processing-benchmark"
        ActionOnFailure = "CONTINUE"
        Type            = "Spark"
        Args            = @(
            "--deploy-mode", "cluster",
            "--conf", "spark.sql.adaptive.enabled=true",
            "--conf", "spark.sql.adaptive.skewJoin.enabled=true",
            "--conf", "spark.sql.ansi.enabled=true",
            "--conf", "spark.sql.sources.partitionOverwriteMode=dynamic",
            "--conf", "spark.sql.parquet.compression.codec=snappy",
            "--conf", "spark.hadoop.fs.s3a.server-side-encryption-algorithm=AES256",
            $jobS3Uri,
            "--input-base", "s3a://$BucketName/$RawPrefix",
            "--output-base", "s3a://$BucketName/$OutputPrefix",
            "--quarantine-base", "s3a://$BucketName/$QuarantinePrefix",
            "--partitions", "$Partitions",
            "--salt-buckets", "$SaltBuckets",
            "--run-id", $runId
        )
    }
)

$tmpJson = Join-Path ([System.IO.Path]::GetTempPath()) "emr_step_${runId}.json"
try {
    # ConvertTo-Json -InputObject conserva explícitamente el arreglo JSON [...] en PowerShell 5.1
    $jsonText = ConvertTo-Json -InputObject $stepsPayload -Depth 6
    [System.IO.File]::WriteAllText($tmpJson, $jsonText, (New-Object System.Text.UTF8Encoding($false)))

    Write-Host "==> Enviando Spark Step endurecido (AQE + ANSI + SSE-S3) al cluster EMR $ClusterId"
    Invoke-Checked {
        aws emr add-steps `
            --cluster-id $ClusterId `
            --region $Region `
            --steps "file://$tmpJson"
    } "aws emr add-steps"
    Write-Host "Step enviado correctamente a EMR (run_id=$runId)."
} finally {
    if (Test-Path $tmpJson) {
        Remove-Item $tmpJson -Force -ErrorAction SilentlyContinue
    }
}
