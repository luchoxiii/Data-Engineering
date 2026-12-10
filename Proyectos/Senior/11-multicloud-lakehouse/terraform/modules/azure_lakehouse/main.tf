# Módulo Azure Lakehouse: ADLS Gen2 (HNS), TLS 1.2+, acceso público bloqueado y Managed Identity.

variable "environment" { type = string }
variable "location" { type = string }
variable "resource_group_name" { type = string }
variable "storage_account_name" { type = string }
variable "container_name" {
  type    = string
  default = "lakehouse"
}

resource "azurerm_resource_group" "lakehouse" {
  name     = var.resource_group_name
  location = var.location
}

resource "azurerm_storage_account" "adls" {
  name                            = var.storage_account_name
  resource_group_name             = azurerm_resource_group.lakehouse.name
  location                        = azurerm_resource_group.lakehouse.location
  account_tier                    = "Standard"
  account_replication_type        = "GRS"
  account_kind                    = "StorageV2"
  is_hns_enabled                  = true
  min_tls_version                 = "TLS1_2"
  allow_nested_items_to_be_public = false
  https_traffic_only_enabled      = true
  shared_access_key_enabled       = false
  public_network_access_enabled   = false

  tags = {
    environment = var.environment
    platform    = "multicloud-lakehouse"
    managed_by  = "terraform"
  }
}

resource "azurerm_storage_data_lake_gen2_filesystem" "lakehouse" {
  name               = var.container_name
  storage_account_id = azurerm_storage_account.adls.id
}

resource "azurerm_user_assigned_identity" "lakehouse_identity" {
  name                = "id-lakehouse-${var.environment}"
  resource_group_name = azurerm_resource_group.lakehouse.name
  location            = azurerm_resource_group.lakehouse.location
}

resource "azurerm_role_assignment" "adls_contributor" {
  scope                = azurerm_storage_account.adls.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_user_assigned_identity.lakehouse_identity.principal_id
}

output "adls_dfs_uri" {
  value = "abfss://${var.container_name}@${azurerm_storage_account.adls.name}.dfs.core.windows.net/"
}
output "identity_principal_id" {
  value = azurerm_user_assigned_identity.lakehouse_identity.principal_id
}
