variable "environment" {
  description = "Entorno de despliegue (dev, staging, prod)."
  type        = string
  default     = "prod"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment debe ser dev, staging o prod."
  }
}

variable "aws_region" {
  description = "Región AWS primaria para S3 Lakehouse."
  type        = string
  default     = "us-east-1"
}

variable "aws_bucket_name" {
  description = "Nombre global único del bucket S3 Lakehouse."
  type        = string
}

variable "azure_location" {
  description = "Región Azure para ADLS Gen2."
  type        = string
  default     = "eastus2"
}

variable "azure_resource_group_name" {
  description = "Resource Group de Azure para el Lakehouse."
  type        = string
}

variable "azure_storage_account_name" {
  description = "Nombre de la Storage Account ADLS Gen2 (solo minúsculas y dígitos, 3-24 chars)."
  type        = string
}

variable "gcp_project_id" {
  description = "ID del proyecto GCP."
  type        = string
}

variable "gcp_region" {
  description = "Región GCP para GCS Lakehouse."
  type        = string
  default     = "us-central1"
}

variable "gcp_bucket_name" {
  description = "Nombre global único del bucket GCS Lakehouse."
  type        = string
}

variable "catalog_name" {
  description = "Nombre del catálogo federado central (Unity Catalog / Iceberg REST)."
  type        = string
  default     = "enterprise_multicloud_catalog"
}
