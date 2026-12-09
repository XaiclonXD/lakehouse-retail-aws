variable "environment" {
  description = "dev or prod"
  type        = string
}

variable "lambda_zip" {
  description = "Path to the api_kpis Lambda package built by scripts/package.sh"
  type        = string
}

variable "dw_secret_id" {
  description = "Secrets Manager secret with the read-only credentials of the Neon dw (role api_lectura)"
  type        = string
}

variable "allowed_origins" {
  description = "Origins allowed by CORS (the dashboard on Vercel, plus localhost for development)"
  type        = list(string)

  validation {
    condition     = length(var.allowed_origins) > 0 && !contains(var.allowed_origins, "*")
    error_message = "allowed_origins must list the dashboard origins explicitly; \"*\" is not allowed."
  }
}

variable "routes" {
  description = "GET paths exposed by the API (see docs/openapi.yaml)"
  type        = list(string)
}

variable "throttling_burst_limit" {
  description = "Max concurrent requests the stage accepts in a burst"
  type        = number
  default     = 20
}

variable "throttling_rate_limit" {
  description = "Steady-state requests per second for the stage"
  type        = number
  default     = 10
}

variable "tags" {
  description = "Tags applied to every resource"
  type        = map(string)
}
