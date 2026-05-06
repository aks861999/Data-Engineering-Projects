terraform {
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~>3.90"
    }
  }
}

provider "azurerm" {
  features {}
}

variable "location"        { default = "westeurope" }
variable "resource_group"  { default = "predictive-maintenance-rg" }
variable "storage_account" { default = "pmadlsakash" }
variable "container_name"  { default = "lakehouse" }

resource "azurerm_resource_group" "rg" {
  name     = var.resource_group
  location = var.location
}

# ADLS Gen2
resource "azurerm_storage_account" "adls" {
  name                     = var.storage_account
  resource_group_name      = azurerm_resource_group.rg.name
  location                 = azurerm_resource_group.rg.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
  is_hns_enabled           = true   # HNS = ADLS Gen2
  tags = { project = "predictive-maintenance" }
}

resource "azurerm_storage_container" "lakehouse" {
  name                  = var.container_name
  storage_account_name  = azurerm_storage_account.adls.name
  container_access_type = "private"
}

# Azure Synapse Analytics Workspace
resource "azurerm_synapse_workspace" "synapse" {
  name                                 = "pm-synapse-workspace"
  resource_group_name                  = azurerm_resource_group.rg.name
  location                             = azurerm_resource_group.rg.location
  storage_data_lake_gen2_filesystem_id = azurerm_storage_data_lake_gen2_filesystem.fs.id
  sql_administrator_login              = "sqladminuser"
  sql_administrator_login_password     = var.synapse_password
  identity { type = "SystemAssigned" }
}

resource "azurerm_storage_data_lake_gen2_filesystem" "fs" {
  name               = "synapse-fs"
  storage_account_id = azurerm_storage_account.adls.id
}

# Azure Data Factory
resource "azurerm_data_factory" "adf" {
  name                = "pm-adf-pipeline"
  location            = azurerm_resource_group.rg.location
  resource_group_name = azurerm_resource_group.rg.name
  identity { type = "SystemAssigned" }
}

output "adls_primary_dfs_endpoint" {
  value = azurerm_storage_account.adls.primary_dfs_endpoint
}
output "synapse_workspace_url" {
  value = azurerm_synapse_workspace.synapse.connectivity_endpoints
}