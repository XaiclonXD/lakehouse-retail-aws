# Dashboard API (module "api", course slide 13). Contract: docs/openapi.yaml.
module "api" {
  source = "./modules/api"

  environment     = var.environment
  lambda_zip      = "${local.lambda_dist}/api_kpis.zip"
  allowed_origins = var.api_allowed_origins
  # Avance 2 endpoints; the rest of the contract is added as the Lambda implements them
  routes = ["/health", "/kpis/ventas", "/kpis/tiendas", "/kpis/territorio", "/kpis/canales-pagos", "/kpis/horas-pico", "/kpis/productos"]
  tags   = local.tags
}
