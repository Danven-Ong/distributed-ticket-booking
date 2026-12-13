variable "subscription_id" {
  description = "Azure subscription to deploy into (az account show --query id -o tsv)."
  type        = string
}

variable "admin_ip" {
  description = "Your public IPv4 address; the only source allowed to SSH in (e.g. from https://ifconfig.me)."
  type        = string
  validation {
    condition     = can(regex("^\\d{1,3}(\\.\\d{1,3}){3}$", var.admin_ip))
    error_message = "admin_ip must be a single IPv4 address, such as 203.0.113.7."
  }
}

variable "ssh_public_key_path" {
  description = "Public half of your SSH key; the private half never leaves your machine."
  type        = string
  default     = "~/.ssh/id_ed25519.pub"
}

variable "location" {
  description = "Azure region."
  type        = string
  default     = "eastasia"
}

variable "vm_size" {
  description = "VM size. B4as_v2 (4 vCPU, 16 GB) fits the app and the observability stack."
  type        = string
  default     = "Standard_B4as_v2"
}

variable "name" {
  description = "Prefix for every resource name."
  type        = string
  default     = "ticketing-dev"
}
