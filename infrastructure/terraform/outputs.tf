output "scripts_bucket" {
  description = "Bucket the CI pipeline uploads Glue scripts and Lambda zips to"
  value       = module.s3.bucket_names.scripts
}

output "api_url" {
  description = "Base URL of the dashboard API (servers.url in docs/openapi.yaml)"
  value       = module.api.api_endpoint
}

output "pipeline_alerts_topic_arn" {
  description = "SNS topic that emails when the pipeline or a Glue job fails"
  value       = aws_sns_topic.pipeline_alerts.arn
}
