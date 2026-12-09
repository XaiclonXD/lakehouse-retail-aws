variable "environment" {
  description = "dev or prod"
  type        = string
}

variable "role_arn" {
  description = "IAM role used by the crawlers and jobs"
  type        = string
}

variable "scripts_bucket" {
  description = "Bucket holding job scripts under glue/jobs/"
  type        = string
}

variable "lakehouse_bucket" {
  description = "Bucket holding the landing/bronze/silver/gold layers"
  type        = string
}

variable "neon_connection" {
  description = "Glue JDBC connection name for the extract_neon job"
  type        = string
}

variable "dw_connection" {
  description = "Glue JDBC connection name of the Neon dw (project 2), for the load_serving job"
  type        = string
}

variable "state_table" {
  description = "DynamoDB pipeline state table (extract_neon records its TASK_RUN there)"
  type        = string
}

variable "tags" {
  description = "Tags applied to every resource"
  type        = map(string)
}
