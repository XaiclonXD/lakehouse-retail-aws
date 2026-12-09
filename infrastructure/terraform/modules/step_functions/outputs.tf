output "role_arn" {
  description = "Role the state machines run as"
  value       = aws_iam_role.step_functions.arn
}

output "state_machine_arn" {
  description = "ARN of the lakehouse pipeline (CloudWatch dashboard)"
  value       = aws_sfn_state_machine.lakehouse_pipeline.arn
}
