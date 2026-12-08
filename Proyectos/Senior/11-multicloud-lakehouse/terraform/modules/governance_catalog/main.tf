# Módulo de Catálogo y Gobierno Central Federado (Unity Catalog + Iceberg REST / UniForm).

variable "environment" { type = string }
variable "catalog_name" { type = string }
variable "aws_bucket_arn" { type = string }
variable "aws_iam_role_arn" { type = string }
variable "azure_adls_uri" { type = string }
variable "gcp_gcs_uri" { type = string }
variable "gcp_sa_email" { type = string }

locals {
  catalog_manifest = {
    catalog_name       = var.catalog_name
    environment        = var.environment
    open_table_formats = ["delta_lake", "apache_iceberg_v2"]
    interoperability   = "Delta UniForm / Apache XTable over shared Parquet"
    external_locations = {
      aws_s3     = { bucket_arn = var.aws_bucket_arn, iam_role = var.aws_iam_role_arn }
      azure_adls = { uri = var.azure_adls_uri, auth = "user_assigned_managed_identity" }
      gcp_gcs    = { uri = var.gcp_gcs_uri, service_account = var.gcp_sa_email }
    }
    rbac_policies = {
      data_engineer = ["bronze:read_write", "silver:read_write", "gold:read_write", "catalog:register"]
      bi_analyst    = ["gold:read_only"]
      auditor       = ["catalog:read_lineage", "catalog:read_audit", "catalog:read_snapshots"]
    }
  }
}

output "catalog_manifest" {
  value = local.catalog_manifest
}
