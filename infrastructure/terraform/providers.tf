terraform {
  required_version = ">= 1.10" # backend use_lockfile

  required_providers {
    aws = {
      source = "hashicorp/aws"
    }
    random = {
      source = "hashicorp/random"
    }
  }
}

# Región de origen de la cuenta: la SCP del plan gratuito bloquea los servicios regionales
# fuera de ella. Budgets e IAM son globales y funcionan desde aquí igual.
provider "aws" {
  region = var.region
}
