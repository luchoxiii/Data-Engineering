terraform {
  required_version = ">= 1.7.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.60"
    }
  }
}

variable "cloud_region" {
  type        = string
  description = "Región AWS para el ambiente staging."
  default     = "us-east-1"
}

provider "aws" {
  region = var.cloud_region
}

module "secrets_and_kms" {
  source         = "../../modules/secrets_and_kms"
  project_prefix = "enterprise-data"
  environment    = "staging"
}

module "data_lake_storage" {
  source         = "../../modules/data_lake_storage"
  project_prefix = "enterprise-data"
  environment    = "staging"
  kms_key_arn    = module.secrets_and_kms.kms_key_arn
}

output "data_lake_bucket_arn" {
  value = module.data_lake_storage.bucket_arn
}

output "kms_key_arn" {
  value = module.secrets_and_kms.kms_key_arn
}
