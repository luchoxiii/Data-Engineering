terraform {
  required_version = ">= 1.6.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.70"
    }
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.5"
    }
    google = {
      source  = "hashicorp/google"
      version = "~> 6.5"
    }
  }
}

# Autenticación exclusivamente federada / ADC / OIDC (cero credenciales estáticas en código)
provider "aws" {
  region = var.aws_region
}

provider "azurerm" {
  features {}
  storage_use_azuread = true
}

provider "google" {
  project = var.gcp_project_id
  region  = var.gcp_region
}
