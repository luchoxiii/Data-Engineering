<#
.SYNOPSIS
    Sube el job PySpark y datasets a S3 y envía un Step endurecido a AWS EMR (OWASP A01/A03).
#>
param(
    [Parameter(Mandatory = $true)][ValidatePattern('^j-[A-Z0-9]{10,16}$')][string]$ClusterId,
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$')][string]$BucketName,
    [ValidatePattern('^[a-z]{2}-[a-z]+-\d$')][string]$Region = "us-east-1",
    [ValidateRange(1000, 5000000)][int]$Rows = 100000
)

$ErrorActionPreference = "Stop"

Write-Host "==> Subiendo script PySpark a s3://$BucketName/jobs/spark_job.py"
aws s3 cp "src/spark_processing/spark_job.py" "s3://$BucketName/jobs/spark_job.py" --region $Region | Out-Null

Write-Host "==> Enviando Spark Step con AQE y SkewJoin al cluster EMR $ClusterId"
$stepJson = @(
    @{
        Name = "08-spark-processing-benchmark"
        ActionOnFailure = "CONTINUE"
        Type = "Spark"
        Args = @(
            "--deploy-mode", "cluster",
            "--conf", "spark.sql.adaptive.enabled=true",
            "--conf", "spark.sql.adaptive.skewJoin.enabled=true",
            "--conf", "spark.sql.parquet.compression.codec=snappy",
            "s3://$BucketName/jobs/spark_job.py"
        )
    }
) | ConvertTo-Json -Depth 5 -Compress

aws emr add-steps --cluster-id $ClusterId --region $Region --steps $stepJson
Write-Host "Step enviado correctamente a EMR."
