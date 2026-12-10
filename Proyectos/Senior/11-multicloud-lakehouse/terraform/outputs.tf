output "aws_s3_bucket_arn" {
  description = "ARN del bucket S3 Lakehouse endurecido."
  value       = module.aws_lakehouse.bucket_arn
}

output "azure_adls_dfs_uri" {
  description = "URI ABFSS de ADLS Gen2 (HNS habilitado)."
  value       = module.azure_lakehouse.adls_dfs_uri
}

output "gcp_gcs_bucket_uri" {
  description = "URI GCS del almacenamiento Lakehouse en GCP."
  value       = module.gcp_lakehouse.gcs_bucket_uri
}

output "federated_catalog_manifest" {
  description = "Mapa consolidado de external locations y políticas RBAC del catálogo central."
  value       = module.governance_catalog.catalog_manifest
}
