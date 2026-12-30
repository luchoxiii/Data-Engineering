variable "project_prefix" {
  type        = string
  description = "Prefijo corporativo del Data Lake."
}

variable "environment" {
  type        = string
  description = "Ambiente objetivo (dev, staging, prod)."
  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment debe ser dev, staging o prod."
  }
}

variable "kms_key_arn" {
  type        = string
  description = "ARN de la llave KMS administrada con rotación anual."
}
