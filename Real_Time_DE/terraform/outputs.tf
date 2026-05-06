output "resource_group_name" {
  description = "Resource group for all project resources"
  value       = azurerm_resource_group.rg.name
}

output "adls_primary_dfs_endpoint" {
  description = "Primary DFS endpoint for ADLS Gen2 (use in abfss:// paths)"
  value       = azurerm_storage_account.adls.primary_dfs_endpoint
}

output "adls_account_name" {
  description = "Storage account name"
  value       = azurerm_storage_account.adls.name
}

output "adls_container_name" {
  description = "Delta Lake container name"
  value       = azurerm_storage_container.lakehouse.name
}

output "adls_root_path" {
  description = "Full abfss:// root path to paste into DELTA_ROOT env var"
  value       = "abfss://${azurerm_storage_container.lakehouse.name}@${azurerm_storage_account.adls.name}.dfs.core.windows.net"
}

output "synapse_workspace_name" {
  description = "Synapse workspace name"
  value       = azurerm_synapse_workspace.synapse.name
}

output "synapse_sql_endpoint" {
  description = "Synapse Serverless SQL endpoint (use in Synapse Studio and .env)"
  value       = azurerm_synapse_workspace.synapse.connectivity_endpoints["sqlOnDemand"]
}

output "adf_name" {
  description = "Azure Data Factory name"
  value       = azurerm_data_factory.adf.name
}

output "adf_identity_principal_id" {
  description = "Managed identity principal ID of ADF — assign Storage Blob Data Contributor on ADLS"
  value       = azurerm_data_factory.adf.identity[0].principal_id
}

output "synapse_identity_principal_id" {
  description = "Managed identity principal ID of Synapse — assign Storage Blob Data Reader on ADLS"
  value       = azurerm_synapse_workspace.synapse.identity[0].principal_id
}