output "job_arns" {
  value = { for k, job in aws_glue_job.job : k => job.arn }
}
