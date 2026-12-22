output "public_ip" {
  value = azurerm_public_ip.this.ip_address
}

output "ssh" {
  value = "ssh azureuser@${azurerm_public_ip.this.ip_address}"
}

output "docker_context" {
  value = "docker context create pipeline-demo --docker host=ssh://azureuser@${azurerm_public_ip.this.ip_address}"
}
