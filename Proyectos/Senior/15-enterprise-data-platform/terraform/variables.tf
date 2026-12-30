variable "environment" {
  description = "Ambiente objetivo (dev, staging, prod)"
  type        = string
  default     = "dev"
  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment debe ser dev, staging o prod."
  }
}

variable "cloud_region" {
  description = "Región AWS del Lakehouse"
  type        = string
  default     = "us-east-1"
}

variable "bucket_prefix" {
  description = "Prefijo del bucket S3 Medallion"
  type        = string
  default     = "enterprise-platform-lakehouse-15"
}

variable "platform_role_arn" {
  description = "ARN del rol IAM de ejecución de la plataforma"
  type        = string
  default     = "arn:aws:iam::111122223333:role/enterprise-platform-runner"
}

variable "common_tags" {
  description = "Etiquetas FinOps y gobernanza"
  type        = map(string)
  default = {
    Project     = "15-enterprise-data-platform"
    ManagedBy   = "terraform"
    Owner       = "luchoxiii"
    CostCenter  = "data-platform-core"
  }
}
