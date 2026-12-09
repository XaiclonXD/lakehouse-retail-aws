# Dashboard API (module "api", course slide 13). Contract: docs/openapi.yaml.
module "api" {
  source = "./modules/api"

  environment     = var.environment
  lambda_zip      = "${local.lambda_dist}/api_kpis.zip"
  allowed_origins = var.api_allowed_origins
  dw_secret_id    = aws_secretsmanager_secret.neon_dw_api.name
  # All the contract's endpoints (docs/openapi.yaml), answered from the Neon dw
  routes = ["/health", "/kpis/ventas", "/kpis/tiendas", "/kpis/territorio", "/kpis/canales-pagos", "/kpis/horas-pico", "/kpis/productos"]
  tags   = local.tags
}

# Read-only credentials of the Neon dw (role api_lectura, docs/neon_dw.md). Only the api_kpis
# Lambda can read them: the public API never gets the ingestion secrets, nor they this one.
resource "aws_secretsmanager_secret" "neon_dw_api" {
  name        = "lakehouse-retail/${var.environment}/neon-dw-api"
  description = "Neon dw read-only role (api_lectura) for the ${var.environment} api_kpis Lambda"

  # Delete at once on destroy; otherwise the name stays reserved and the next apply fails
  recovery_window_in_days = 0

  tags = local.tags
}

resource "aws_secretsmanager_secret_version" "neon_dw_api" {
  secret_id = aws_secretsmanager_secret.neon_dw_api.id
  # "{}" until NEON_DW_API_CREDENTIALS is set (PR plans have no secrets)
  secret_string_wo         = coalesce(var.neon_dw_api_credentials, "{}")
  secret_string_wo_version = 8 # bump to push a changed NEON_DW_API_CREDENTIALS
}

data "aws_iam_policy_document" "api_dw_secret" {
  statement {
    sid       = "ReadDwReadOnlySecret"
    effect    = "Allow"
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [aws_secretsmanager_secret.neon_dw_api.arn]
  }
}

resource "aws_iam_policy" "api_dw_secret" {
  name   = "api-dw-secret-${var.environment}"
  policy = data.aws_iam_policy_document.api_dw_secret.json

  tags = local.tags
}

resource "aws_iam_role_policy_attachment" "api_dw_secret" {
  role       = module.api.lambda_role_name
  policy_arn = aws_iam_policy.api_dw_secret.arn
}
