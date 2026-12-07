output "job_arns" {
  value = { for k, job in aws_glue_job.job : k => job.arn }
}

output "crawler_arns" {
  value = { for k, crawler in aws_glue_crawler.layer : k => crawler.arn }
}
