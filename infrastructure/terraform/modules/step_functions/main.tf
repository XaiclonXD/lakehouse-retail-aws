data "aws_caller_identity" "current" {}

# Trust policy: only Step Functions in this account can assume the role (blocks confused deputy)
data "aws_iam_policy_document" "assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["states.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

# Run the Glue jobs (Get/BatchStop are what the .sync integration polls and cancels with), run the landing crawler and invoke ingest_drive
data "aws_iam_policy_document" "pipeline" {
  statement {
    sid       = "RunGlueJobs"
    effect    = "Allow"
    actions   = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:BatchStopJobRun"]
    resources = var.glue_job_arns
  }

  # No .sync integration for crawlers: the pipeline starts it and polls GetCrawler until it is READY
  statement {
    sid       = "RunLandingCrawler"
    effect    = "Allow"
    actions   = ["glue:StartCrawler", "glue:GetCrawler"]
    resources = [var.landing_crawler_arn]
  }

  statement {
    sid       = "InvokeIngestDrive"
    effect    = "Allow"
    actions   = ["lambda:InvokeFunction"]
    resources = [var.ingest_drive_arn, "${var.ingest_drive_arn}:*"]
  }
}

# IAM names are account-wide and dev/prod share one account, hence the environment suffix
resource "aws_iam_role" "step_functions" {
  name               = "step-functions-role-${var.environment}"
  assume_role_policy = data.aws_iam_policy_document.assume_role.json

  tags = var.tags
}

resource "aws_iam_policy" "pipeline" {
  name   = "step-functions-pipeline-${var.environment}"
  policy = data.aws_iam_policy_document.pipeline.json

  tags = var.tags
}

resource "aws_iam_role_policy_attachment" "pipeline" {
  role       = aws_iam_role.step_functions.name
  policy_arn = aws_iam_policy.pipeline.arn
}

# Read/write PIPELINE_RUN and TASK_RUN items in the pipeline state table
data "aws_iam_policy_document" "state_table" {
  statement {
    sid       = "PipelineStateItems"
    effect    = "Allow"
    actions   = ["dynamodb:PutItem", "dynamodb:GetItem", "dynamodb:UpdateItem"]
    resources = [var.state_table_arn]
  }
}

resource "aws_iam_policy" "state_table" {
  name   = "step-functions-state-table-${var.environment}"
  policy = data.aws_iam_policy_document.state_table.json

  tags = var.tags
}

resource "aws_iam_role_policy_attachment" "state_table" {
  role       = aws_iam_role.step_functions.name
  policy_arn = aws_iam_policy.state_table.arn
}

resource "aws_sfn_state_machine" "lakehouse_pipeline" {
  name     = "lakehouse-pipeline-${var.environment}"
  role_arn = aws_iam_role.step_functions.arn
  definition = templatefile("${path.root}/../../orchestration/step-functions/definitions/lakehouse_pipeline.asl.json", {
    environment      = var.environment
    ingest_drive_arn = var.ingest_drive_arn
    state_table      = var.state_table_name
  })

  tags = var.tags

  # Step Functions checks the role's permissions on create, so attach the policies first
  depends_on = [aws_iam_role_policy_attachment.pipeline, aws_iam_role_policy_attachment.state_table]
}
