variable "subscription_id" {
  description = "Azure subscription to deploy into (passed in by the Makefile from `az account show`)."
  type        = string
}

variable "allowed_ssh_cidr" {
  description = "The only address range allowed to SSH in, e.g. your current public IP as x.x.x.x/32."
  type        = string
}

variable "ssh_public_key_path" {
  description = "Public key used for SSH login. Password login is disabled."
  type        = string
  default     = "~/.ssh/id_ed25519.pub"
}

variable "location" {
  description = "East Asia: the nearest region the Azure for Students subscription allows these VM sizes in."
  type        = string
  default     = "eastasia"
}

variable "vm_size" {
  description = "Non-burstable so CPU throttling cannot distort Benchmark timings (ADR 0008). Azure for Students grants 4 vCPUs for this family and 0 for the ARM Dpsv5 family."
  type        = string
  default     = "Standard_D4as_v4"
}

variable "os_disk_gb" {
  type    = number
  default = 64
}

variable "shutdown_time" {
  description = "Daily auto-shutdown, 24h HHMM in Malaysia time."
  type        = string
  default     = "2300"
}
