locals {
  lambda_dist = "${path.module}/../../dist/lambdas" # built by scripts/package.sh

  drive_folders = {
    catalogos = "1LX8z5W8KgeqY3rJDFPMi_yTK33GpPDO0" # lakehouse-datos/catalogos (Drive del equipo)
    lotes     = "1JTlYB4g6pZKoXTR_-M_pEyi6vE-0lr_s" # lakehouse-datos/lotes
  }
}

resource "aws_iam_policy" "lambda_s3_access" {
  name   = "lambda-s3-access-${var.environment}"
  policy = data.aws_iam_policy_document.lambda_s3_access.json

  tags = local.tags
}

resource "aws_iam_role_policy_attachment" "lambda_s3_access" {
  role       = aws_iam_role.lambda_role.name
  policy_arn = aws_iam_policy.lambda_s3_access.arn
}

# Google Drive (catalogos + selected lotes) -> landing/
resource "aws_lambda_function" "ingest_drive" {
  function_name    = "ingest_drive_${var.environment}"
  role             = aws_iam_role.lambda_role.arn
  runtime          = "python3.13"
  handler          = "handler.handler"
  filename         = "${local.lambda_dist}/ingest_drive.zip"
  source_code_hash = filebase64sha256("${local.lambda_dist}/ingest_drive.zip")
  timeout          = 300
  memory_size      = 512

  environment {
    variables = {
      BUCKET            = module.s3.bucket_names.lakehouse
      GCP_SECRET_ID     = aws_secretsmanager_secret.gcp_service_account.name
      STATE_TABLE       = aws_dynamodb_table.pipeline_state.name
      CATALOG_FOLDER_ID = local.drive_folders.catalogos
      LOTES_FOLDER_ID   = local.drive_folders.lotes
      LOTES             = "lote_01,lote_02,lote_03" # comma-separated; lote_03 only exists in Drive on demo day and is skipped until then
    }
  }

  tags = local.tags
}

# landing/**.xlsx -> CSV next to it
resource "aws_lambda_function" "xlsx_to_csv" {
  function_name    = "xlsx_to_csv_${var.environment}"
  role             = aws_iam_role.lambda_role.arn
  runtime          = "python3.13"
  handler          = "handler.handler"
  filename         = "${local.lambda_dist}/xlsx_to_csv.zip"
  source_code_hash = filebase64sha256("${local.lambda_dist}/xlsx_to_csv.zip")
  timeout          = 120
  memory_size      = 512

  tags = local.tags
}

resource "aws_lambda_permission" "s3_invoke_xlsx_to_csv" {
  statement_id  = "AllowLakehouseBucket"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.xlsx_to_csv.function_name
  principal     = "s3.amazonaws.com"
  source_arn    = local.bucket_arns.lakehouse
}

# Suffix filter: the CSVs it writes don't trigger it again
resource "aws_s3_bucket_notification" "lakehouse" {
  bucket = module.s3.bucket_names.lakehouse

  lambda_function {
    lambda_function_arn = aws_lambda_function.xlsx_to_csv.arn
    events              = ["s3:ObjectCreated:*"]
    filter_prefix       = "landing/"
    filter_suffix       = ".xlsx"
  }

  depends_on = [aws_lambda_permission.s3_invoke_xlsx_to_csv]
}
