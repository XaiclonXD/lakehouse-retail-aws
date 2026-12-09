# Trust policy: only the AWS Glue service of THIS account can assume the role.
# sts:TagSession: newer Glue features (e.g. the connection "Test connection") tag the session
# when they assume the role. aws:SourceAccount guards against the confused-deputy problem.
data "aws_caller_identity" "current" {}

data "aws_iam_policy_document" "glue_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole", "sts:TagSession"]

    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

# AWS managed policy: Glue catalog, CloudWatch logs, etc.
data "aws_iam_policy" "glue_service_role" {
  arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

# Access to the project buckets: read job scripts, read/write the lakehouse layers
data "aws_iam_policy_document" "glue_s3_access" {
  statement {
    sid       = "ListBuckets"
    effect    = "Allow"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = values(local.bucket_arns)
  }

  statement {
    sid       = "ReadScripts"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${local.bucket_arns.scripts}/*"]
  }

  statement {
    sid       = "ReadWriteLakehouse"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${local.bucket_arns.lakehouse}/*"]
  }
}

# Read the Neon and Google Cloud credentials from Secrets Manager
data "aws_iam_policy_document" "glue_secrets_access" {
  statement {
    sid       = "ReadProjectSecrets"
    effect    = "Allow"
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [aws_secretsmanager_secret.neon_db.arn, aws_secretsmanager_secret.gcp_service_account.arn]
  }
}

data "aws_region" "current" {}

# The Glue jobs publish their duration and row counts for the CloudWatch dashboard (dashboard.tf),
# only under the Lakehouse namespace
data "aws_iam_policy_document" "glue_metrics" {
  statement {
    sid       = "PublishPipelineMetrics"
    effect    = "Allow"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"] # PutMetricData has no resource ARN; the condition scopes it

    condition {
      test     = "StringEquals"
      variable = "cloudwatch:namespace"
      values   = ["Lakehouse"]
    }
  }
}

# extract_neon and load_serving: read their Neon Glue connection and the secret it points to
data "aws_iam_policy_document" "glue_neon_connection" {
  statement {
    sid     = "GetNeonConnection"
    effect  = "Allow"
    actions = ["glue:GetConnection"]
    # Glue checks GetConnection against the catalog as well as the connection
    resources = [
      "arn:aws:glue:${data.aws_region.current.region}:${aws_glue_connection.neon.catalog_id}:catalog",
      aws_glue_connection.neon.arn,
      aws_glue_connection.neon_dw.arn,
    ]
  }

  statement {
    sid       = "ReadNeonSecret"
    effect    = "Allow"
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [aws_secretsmanager_secret.neon_db.arn, aws_secretsmanager_secret.neon_dw.arn]
  }
}

# Trust policy: only the AWS Lambda service can assume the role
data "aws_iam_policy_document" "lambda_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

# Lambda read access to the project secrets
data "aws_iam_policy_document" "lambda_secrets_access" {
  statement {
    effect    = "Allow"
    actions   = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
    resources = [aws_secretsmanager_secret.neon_db.arn, aws_secretsmanager_secret.gcp_service_account.arn]
  }
}

# Lambda S3 access: ingest_drive writes to landing/, xlsx_to_csv reads and writes there.
# No delete: landing is immutable
data "aws_iam_policy_document" "lambda_s3_access" {
  statement {
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:PutObject"]
    resources = ["${local.bucket_arns.lakehouse}/landing/*"]
  }
}
