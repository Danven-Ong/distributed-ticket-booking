terraform {
  required_version = ">= 1.9"
  required_providers {
    azurerm = {
      source = "hashicorp/azurerm"
      # 4.x on purpose; moving to 5.x is a separate, deliberate upgrade.
      version = "~> 4.81"
    }
  }
}

provider "azurerm" {
  features {}
  # From `az account show --query id -o tsv`; Terraform signs in with your `az login` session.
  subscription_id = var.subscription_id
}
