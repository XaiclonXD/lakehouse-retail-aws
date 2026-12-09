resource "aws_budgets_budget" "budget_alerts" {
  name         = "lakehouse-retail-${var.environment}-monthly-budget"
  budget_type  = "COST"
  limit_amount = "20"
  limit_unit   = "USD"
  time_unit    = "MONTHLY"
  metrics      = ["UnblendedCost"] # required by filter_expression

  # Only costs tagged Project = lakehouse-retail AND this environment,
  # so the dev and prod budgets (same AWS account) don't count each other's spend.
  filter_expression {
    and {
      tags {
        key    = "Project"
        values = [local.tags.Project]
      }
    }
    and {
      tags {
        key    = "Environment"
        values = [var.environment]
      }
    }
  }

  # Alert 1: actual spend > 10 USD
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 10
    threshold_type             = "ABSOLUTE_VALUE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = local.alert_emails
  }

  # Alert 2: actual spend > 20 USD
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 20
    threshold_type             = "ABSOLUTE_VALUE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = local.alert_emails
  }

  tags = local.tags
}

# IAM names are account-wide and dev/prod share one account, hence the environment suffix
resource "aws_iam_role" "glue_role" {
  name               = "glue-role-${var.environment}"
  assume_role_policy = data.aws_iam_policy_document.glue_assume_role.json

  tags = local.tags
}

resource "aws_iam_policy" "glue_s3_access" {
  name   = "glue-s3-access-${var.environment}"
  policy = data.aws_iam_policy_document.glue_s3_access.json

  tags = local.tags
}

resource "aws_iam_policy" "glue_metrics" {
  name   = "glue-metrics-${var.environment}"
  policy = data.aws_iam_policy_document.glue_metrics.json

  tags = local.tags
}

resource "aws_iam_role_policy_attachment" "glue_metrics" {
  role       = aws_iam_role.glue_role.name
  policy_arn = aws_iam_policy.glue_metrics.arn
}

resource "aws_iam_policy" "glue_secrets_access" {
  name   = "glue-secrets-access-${var.environment}"
  policy = data.aws_iam_policy_document.glue_secrets_access.json

  tags = local.tags
}

resource "aws_iam_role_policy_attachment" "glue_secrets_access" {
  role       = aws_iam_role.glue_role.name
  policy_arn = aws_iam_policy.glue_secrets_access.arn
}

resource "aws_iam_role_policy_attachment" "glue_service_role" {
  role       = aws_iam_role.glue_role.name
  policy_arn = data.aws_iam_policy.glue_service_role.arn
}

resource "aws_iam_role_policy_attachment" "glue_s3_access" {
  role       = aws_iam_role.glue_role.name
  policy_arn = aws_iam_policy.glue_s3_access.arn
}

module "s3" {
  source = "./modules/s3"

  bucket_names   = local.bucket_names
  bucket_folders = local.bucket_folders
  tags           = local.tags
}

module "glue" {
  source = "./modules/glue"

  environment      = var.environment
  role_arn         = aws_iam_role.glue_role.arn
  scripts_bucket   = module.s3.bucket_names.scripts
  lakehouse_bucket = module.s3.bucket_names.lakehouse
  neon_connection  = aws_glue_connection.neon.name
  dw_connection    = aws_glue_connection.neon_dw.name
  state_table      = aws_dynamodb_table.pipeline_state.name
  tags             = local.tags
}

module "step_functions" {
  source = "./modules/step_functions"

  environment      = var.environment
  glue_job_arns    = values(module.glue.job_arns)
  ingest_drive_arn = aws_lambda_function.ingest_drive.arn
  state_table_arn  = aws_dynamodb_table.pipeline_state.arn
  state_table_name = aws_dynamodb_table.pipeline_state.name
  tags             = local.tags
}

resource "aws_athena_workgroup" "lakehouse" {
  name          = "lakehouse-${var.environment}"
  state         = "ENABLED"
  force_destroy = true # destroy even when saved queries exist

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = 1073741824 # 1 GiB per query

    result_configuration {
      output_location = "s3://${module.s3.bucket_names.lakehouse}/athena-results/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }

  tags = local.tags
}

resource "aws_secretsmanager_secret" "neon_db" {
  name        = "lakehouse-retail/${var.environment}/neon-db"
  description = "Neon Postgres credentials for the ${var.environment} lakehouse"

  # Delete at once on destroy; otherwise the name stays reserved and the next apply fails
  recovery_window_in_days = 0

  tags = local.tags
}

resource "aws_secretsmanager_secret_version" "neon_db" {
  secret_id = aws_secretsmanager_secret.neon_db.id
  # "{}" only lets PR plans (no secret) pass; CI apply always sends the real value
  secret_string_wo         = coalesce(var.neon_db_credentials, "{}")
  secret_string_wo_version = 3 # bump to push a changed NEON_DB_CREDENTIALS
}

# JDBC connection for the extract_neon job; Glue reads username/password from the secret
resource "aws_glue_connection" "neon" {
  name            = "neon_${var.environment}"
  connection_type = "JDBC"

  connection_properties = {
    JDBC_CONNECTION_URL = var.neon_jdbc_url
    JDBC_ENFORCE_SSL    = "true"
    SECRET_ID           = aws_secretsmanager_secret.neon_db.name
  }

  # Only while enable_glue_vpc = true (see network.tf): gives the connection a subnet so the
  # console "Test connection" can run. The jobs do not attach the connection, so they are unaffected.
  dynamic "physical_connection_requirements" {
    for_each = var.enable_glue_vpc ? [1] : []
    content {
      availability_zone      = aws_subnet.glue_private[0].availability_zone
      subnet_id              = aws_subnet.glue_private[0].id
      security_group_id_list = [aws_security_group.glue[0].id]
    }
  }

  tags = local.tags
}

resource "aws_iam_policy" "glue_neon_connection" {
  name   = "glue-neon-connection-${var.environment}"
  policy = data.aws_iam_policy_document.glue_neon_connection.json

  tags = local.tags
}

resource "aws_iam_role_policy_attachment" "glue_neon_connection" {
  role       = aws_iam_role.glue_role.name
  policy_arn = aws_iam_policy.glue_neon_connection.arn
}

# Neon project 2: the dw that load_serving rebuilds after every to_gold and the API reads
resource "aws_secretsmanager_secret" "neon_dw" {
  name        = "lakehouse-retail/${var.environment}/neon-dw"
  description = "Neon dw (project 2) credentials for the ${var.environment} lakehouse; owner role, used by load_serving"

  # Delete at once on destroy; otherwise the name stays reserved and the next apply fails
  recovery_window_in_days = 0

  tags = local.tags
}

resource "aws_secretsmanager_secret_version" "neon_dw" {
  secret_id = aws_secretsmanager_secret.neon_dw.id
  # "{}" until NEON_DW_CREDENTIALS is set: the apply passes and load_serving fails saying so
  secret_string_wo         = coalesce(var.neon_dw_credentials, "{}")
  secret_string_wo_version = 6 # bump to push a changed NEON_DW_CREDENTIALS
}

# Read by load_serving through the API, like extract_neon's: no VPC, so no physical requirements
resource "aws_glue_connection" "neon_dw" {
  name            = "neon_dw_${var.environment}"
  connection_type = "JDBC"

  connection_properties = {
    JDBC_CONNECTION_URL = var.neon_dw_jdbc_url
    JDBC_ENFORCE_SSL    = "true"
    SECRET_ID           = aws_secretsmanager_secret.neon_dw.name
  }

  tags = local.tags
}

resource "aws_secretsmanager_secret" "gcp_service_account" {
  name        = "lakehouse-retail/${var.environment}/gcp-service-account"
  description = "Google Cloud service account key for the ${var.environment} lakehouse"

  # Same as neon_db
  recovery_window_in_days = 0

  tags = local.tags
}

resource "aws_secretsmanager_secret_version" "gcp_service_account" {
  secret_id = aws_secretsmanager_secret.gcp_service_account.id
  # "{}" only lets PR plans (no secret) pass; CI apply always sends the real value
  secret_string_wo         = coalesce(var.gcp_service_account_key, "{}")
  secret_string_wo_version = 1 # bump to push a changed GCP_SERVICE_ACCOUNT_KEY
}

resource "aws_iam_role" "lambda_role" {
  name               = "lambda-role-${var.environment}"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume_role.json

  tags = local.tags
}

resource "aws_iam_policy" "lambda_secrets_access" {
  name   = "lambda-secrets-access-${var.environment}"
  policy = data.aws_iam_policy_document.lambda_secrets_access.json

  tags = local.tags
}

resource "aws_iam_role_policy_attachment" "lambda_secrets_access" {
  role       = aws_iam_role.lambda_role.name
  policy_arn = aws_iam_policy.lambda_secrets_access.arn
}

# CloudWatch Logs, so the function can write its logs
resource "aws_iam_role_policy_attachment" "lambda_basic_execution" {
  role       = aws_iam_role.lambda_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}
