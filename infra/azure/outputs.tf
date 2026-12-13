output "public_ip" {
  description = "The VM's public address (SSH only)."
  value       = azurerm_public_ip.vm.ip_address
}

output "ssh" {
  description = "Log in to the VM."
  value       = "ssh azureuser@${azurerm_public_ip.vm.ip_address}"
}

output "tunnel" {
  description = "Reach the app (8080) and Grafana (3000) on the VM from your own browser, as if they were local."
  value       = "ssh -N -L 8080:localhost:8080 -L 3000:localhost:3000 azureuser@${azurerm_public_ip.vm.ip_address}"
}
