output "api_endpoint" {
  description = "Base URL of the dashboard API (HTTPS)"
  value       = aws_apigatewayv2_api.http.api_endpoint
}

output "lambda_function_name" {
  description = "Name of the api_kpis Lambda"
  value       = aws_lambda_function.api.function_name
}

output "lambda_role_name" {
  description = "Role of the api_kpis Lambda (api.tf grants it the Neon dw read-only secret)"
  value       = aws_iam_role.api.name
}

output "api_id" {
  description = "Id of the HTTP API (CloudWatch dashboard: AWS/ApiGateway ApiId dimension)"
  value       = aws_apigatewayv2_api.http.id
}
