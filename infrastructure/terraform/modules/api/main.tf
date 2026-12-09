# Dashboard API: HTTP API (API Gateway v2) -> Lambda api_kpis.
#
# The only public entry point of the architecture (course slide 9: "sin VPC: la única puerta
# pública es API Gateway"). Security per slide 15:
#   - HTTPS only (API Gateway endpoints are HTTPS).
#   - CORS limited to the dashboard origins (never "*").
#   - Throttling on the stage, so a public endpoint cannot be flooded.
#   - The Lambda can only be invoked by this API (aws_lambda_permission scoped to its ARN).
#   - Its own role with logs only, plus read access to the Neon dw read-only secret
#     (lakehouse-retail/<env>/neon-dw-api, granted in api.tf; docs/neon_dw.md). No VPC.
# Contract: docs/openapi.yaml.

locals {
  name = "api_kpis_${var.environment}"
}

# --- Lambda --------------------------------------------------------------------------------

data "aws_iam_policy_document" "lambda_assume" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

# Dedicated role: the public API must not share the ingestion Lambdas' S3 and secret access
resource "aws_iam_role" "api" {
  name               = "api-kpis-role-${var.environment}"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
  tags               = var.tags
}

resource "aws_iam_role_policy_attachment" "api_logs" {
  role       = aws_iam_role.api.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

# Created before the function so Terraform owns it (7-day retention; AWS would create it with none)
resource "aws_cloudwatch_log_group" "lambda" {
  name              = "/aws/lambda/${local.name}"
  retention_in_days = 7
  tags              = var.tags
}

resource "aws_lambda_function" "api" {
  function_name    = local.name
  role             = aws_iam_role.api.arn
  runtime          = "python3.13"
  handler          = "handler.handler"
  filename         = var.lambda_zip
  source_code_hash = filebase64sha256(var.lambda_zip)
  timeout          = 15 # a suspended Neon compute takes a few seconds to wake up on the first query
  memory_size      = 256

  environment {
    variables = {
      ENVIRONMENT  = var.environment
      DW_SECRET_ID = var.dw_secret_id # read at run time, never in the code or the environment
    }
  }

  tags       = var.tags
  depends_on = [aws_cloudwatch_log_group.lambda, aws_iam_role_policy_attachment.api_logs]
}

# --- HTTP API ------------------------------------------------------------------------------

resource "aws_apigatewayv2_api" "http" {
  name          = "lakehouse-api-${var.environment}"
  protocol_type = "HTTP"
  description   = "KPIs del tablero (${var.environment}); contrato en docs/openapi.yaml"

  cors_configuration {
    allow_origins = var.allowed_origins
    allow_methods = ["GET", "OPTIONS"]
    allow_headers = ["content-type"]
    # Browsers hide non-standard response headers from JavaScript unless they are exposed: the dashboard
    # reads this one to show a "datos de ejemplo" notice. The API answers from the dw and no longer
    # sends it; it stays exposed so a test deployment with example figures can still flag them
    expose_headers = ["x-datos-de-ejemplo"]
    max_age        = 3600
  }

  tags = var.tags
}

resource "aws_apigatewayv2_integration" "lambda" {
  api_id                 = aws_apigatewayv2_api.http.id
  integration_type       = "AWS_PROXY"
  integration_uri        = aws_lambda_function.api.invoke_arn
  payload_format_version = "2.0"
}

resource "aws_apigatewayv2_route" "routes" {
  for_each = toset(var.routes)

  api_id    = aws_apigatewayv2_api.http.id
  route_key = "GET ${each.value}"
  target    = "integrations/${aws_apigatewayv2_integration.lambda.id}"
}

resource "aws_cloudwatch_log_group" "access" {
  name              = "/aws/apigateway/lakehouse-api-${var.environment}"
  retention_in_days = 7
  tags              = var.tags
}

resource "aws_apigatewayv2_stage" "default" {
  api_id      = aws_apigatewayv2_api.http.id
  name        = "$default"
  auto_deploy = true

  # Throttling for every route: a request over the limit gets 429 (in the contract)
  default_route_settings {
    throttling_burst_limit = var.throttling_burst_limit
    throttling_rate_limit  = var.throttling_rate_limit
  }

  access_log_settings {
    destination_arn = aws_cloudwatch_log_group.access.arn
    format = jsonencode({
      requestId = "$context.requestId"
      time      = "$context.requestTime"
      route     = "$context.routeKey"
      status    = "$context.status"
      latencyMs = "$context.responseLatency"
      sourceIp  = "$context.identity.sourceIp"
    })
  }

  tags = var.tags
}

# Only this API can invoke the function, on its own routes
resource "aws_lambda_permission" "api" {
  statement_id  = "AllowInvokeFromHttpApi"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.api.function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_apigatewayv2_api.http.execution_arn}/*/*"
}
