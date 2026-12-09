variable "environment" {
  description = "Deployment environment: dev (branch dev) or prod (branch main)"
  type        = string

  validation {
    condition     = contains(["dev", "prod"], var.environment)
    error_message = "environment must be \"dev\" or \"prod\"."
  }
}

# Set only in CI apply, from the GitHub environment secret NEON_DB_CREDENTIALS (JSON).
# Ephemeral + write-only: the value is never stored in plan or state.
variable "neon_db_credentials" {
  description = "Neon credentials JSON: {\"host\",\"port\",\"dbname\",\"username\",\"password\"}"
  type        = string
  default     = null # PR plans run without it
  sensitive   = true
  ephemeral   = true

  validation {
    condition     = var.neon_db_credentials == null || can(jsondecode(var.neon_db_credentials))
    error_message = "neon_db_credentials must be valid JSON (is the NEON_DB_CREDENTIALS secret set?)."
  }
}

# Built by CI from the Neon credentials (not in tfvars: the repo is public).
# Sensitive so the host stays out of plan output and the PR plan comment.
variable "neon_jdbc_url" {
  description = "jdbc:postgresql://<host>:<port>/<dbname>?sslmode=require"
  type        = string
  sensitive   = true

  validation {
    condition     = can(regex("^jdbc:postgresql://[^:/]+:[0-9]+/[^?/]+\\?sslmode=require$", var.neon_jdbc_url))
    error_message = "neon_jdbc_url must be jdbc:postgresql://<host>:<port>/<dbname>?sslmode=require (does the Neon secret have host, port and dbname?)."
  }
}

# Neon project 2 (the dw that load_serving fills and the API reads). Same shape and handling as the
# project 1 variables above, from the GitHub environment secret NEON_DW_CREDENTIALS.
variable "neon_dw_credentials" {
  description = "Neon dw (project 2) credentials JSON: {\"host\",\"port\",\"dbname\",\"username\",\"password\"}"
  type        = string
  default     = null # PR plans run without it
  sensitive   = true
  ephemeral   = true

  validation {
    # "" is an unset GitHub secret: the secret then holds "{}" (coalesce) until NEON_DW_CREDENTIALS exists
    condition     = var.neon_dw_credentials == null || var.neon_dw_credentials == "" || can(jsondecode(var.neon_dw_credentials))
    error_message = "neon_dw_credentials must be valid JSON (is the NEON_DW_CREDENTIALS secret set?)."
  }
}

variable "neon_dw_jdbc_url" {
  description = "jdbc:postgresql://<host>:<port>/<dbname>?sslmode=require of the dw (project 2)"
  type        = string
  sensitive   = true

  validation {
    condition     = can(regex("^jdbc:postgresql://[^:/]+:[0-9]+/[^?/]+\\?sslmode=require$", var.neon_dw_jdbc_url))
    error_message = "neon_dw_jdbc_url must be jdbc:postgresql://<host>:<port>/<dbname>?sslmode=require (does the Neon dw secret have host, port and dbname?)."
  }
}

# Read-only role api_lectura of the dw (docs/neon_dw.md), for the api_kpis Lambda. From the GitHub
# environment secret NEON_DW_API_CREDENTIALS; same JSON shape as the other Neon secrets.
variable "neon_dw_api_credentials" {
  description = "Neon dw read-only credentials JSON: {\"host\",\"port\",\"dbname\",\"username\",\"password\"}"
  type        = string
  default     = null # PR plans run without it
  sensitive   = true
  ephemeral   = true

  validation {
    condition     = var.neon_dw_api_credentials == null || var.neon_dw_api_credentials == "" || can(jsondecode(var.neon_dw_api_credentials))
    error_message = "neon_dw_api_credentials must be valid JSON (is the NEON_DW_API_CREDENTIALS secret set?)."
  }
}

# Set only in CI apply, from the GitHub environment secret GCP_SERVICE_ACCOUNT_KEY (key file JSON).
variable "gcp_service_account_key" {
  description = "Google Cloud service account key file (JSON)"
  type        = string
  default     = null # PR plans run without it
  sensitive   = true
  ephemeral   = true

  validation {
    condition     = var.gcp_service_account_key == null || try(jsondecode(var.gcp_service_account_key).type == "service_account", false)
    error_message = "gcp_service_account_key must be a service account key JSON (is the GCP_SERVICE_ACCOUNT_KEY secret set?)."
  }
}

# La cuenta (plan gratuito con "proyectos") solo permite servicios regionales en su región de origen.
variable "region" {
  description = "Región de AWS del proyecto"
  type        = string
  default     = "us-east-2"
}

# Correo de las alertas de presupuesto. No se escribe en el repo (es público):
# llega desde la variable de repositorio ALERT_EMAIL como TF_VAR_alert_email.
# Varios correos: separados por coma, p. ej. "a@x.com, b@y.com" (Budgets admite hasta 10).
variable "alert_email" {
  description = "Correo(s) que reciben las alertas de presupuesto (10 y 20 USD), separados por coma"
  type        = string
  sensitive   = true # el plan se publica como comentario en los PR de un repo público
}

# Network for the Glue connection "Test connection" (network.tf). Billed while true:
# NAT Gateway + public IPv4 ~0.05 USD/h. Keep false except while demonstrating the test.
variable "enable_glue_vpc" {
  description = "Create the VPC + NAT so the Glue connection test can run (costs ~0.05 USD/h while true)"
  type        = bool
  default     = false
}

# CORS for the dashboard API. Only these origins can call it from a browser; never "*".
# An origin is scheme + host (no path, no trailing slash). Override per environment in terraform.tfvars
# if prod gets its own dashboard domain.
variable "api_allowed_origins" {
  description = "Origins allowed to call the dashboard API from a browser"
  type        = list(string)
  default = [
    "http://localhost:3000",                         # local development
    "https://ceiba-zeta.vercel.app",                 # dashboard on Vercel (previous)
    "https://lakehouse-retail-aws-front.vercel.app", # dashboard on Vercel (repo-connected project)
  ]
}
