variable "environment" {
  description = "dev or prod"
  type        = string
}

variable "glue_job_arns" {
  description = "Glue jobs the state machines may run"
  type        = list(string)
}

variable "landing_crawler_arn" {
  description = "Landing crawler the pipeline runs before to_bronze"
  type        = string
}

variable "ingest_drive_arn" {
  description = "ingest_drive Lambda the pipeline invokes"
  type        = string
}

variable "state_table_arn" {
  description = "DynamoDB pipeline state table the state machines read and write"
  type        = string
}

variable "state_table_name" {
  description = "Name of the same table, for the DynamoDB tasks"
  type        = string
}

variable "tags" {
  description = "Tags applied to every resource"
  type        = map(string)
}
