# Alertas de fallos del pipeline: un tema SNS que manda correo cuando falla una ejecución de Step
# Functions o un job de Glue. EventBridge no cobra por regla y SNS da 1000 correos gratis al mes.
# Cada correo de ALERT_EMAIL recibe una invitación de AWS y debe aceptarla para empezar a recibir.

locals {
  glue_job_names = [for k in keys(module.glue.job_arns) : "${k}_${var.environment}"]
}

resource "aws_sns_topic" "pipeline_alerts" {
  name = "pipeline-alerts-${var.environment}"
  tags = local.tags
}

resource "aws_sns_topic_subscription" "pipeline_alerts_email" {
  # nonsensitive: solo se cuenta cuántos correos hay; count no admite valores sensibles
  count     = nonsensitive(length(local.alert_emails))
  topic_arn = aws_sns_topic.pipeline_alerts.arn
  protocol  = "email"
  endpoint  = local.alert_emails[count.index]
}

# Solo EventBridge puede publicar en el tema, y únicamente las reglas de esta cuenta
data "aws_iam_policy_document" "pipeline_alerts_publish" {
  statement {
    sid       = "EventBridgePublish"
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.pipeline_alerts.arn]

    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com"]
    }

    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values = [
        aws_cloudwatch_event_rule.pipeline_failed.arn,
        aws_cloudwatch_event_rule.glue_job_failed.arn,
      ]
    }
  }

  # Las alarmas de CloudWatch (API, abajo) publican con otro servicio
  statement {
    sid       = "CloudWatchAlarmsPublish"
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.pipeline_alerts.arn]

    principals {
      type        = "Service"
      identifiers = ["cloudwatch.amazonaws.com"]
    }

    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values = [
        aws_cloudwatch_metric_alarm.api_lambda_errors.arn,
        aws_cloudwatch_metric_alarm.api_gateway_5xx.arn,
      ]
    }
  }
}

resource "aws_sns_topic_policy" "pipeline_alerts" {
  arn    = aws_sns_topic.pipeline_alerts.arn
  policy = data.aws_iam_policy_document.pipeline_alerts_publish.json
}

# La ejecución completa del pipeline terminó mal (cubre ingesta, bronze, silver, gold y carga)
resource "aws_cloudwatch_event_rule" "pipeline_failed" {
  name        = "pipeline-failed-${var.environment}"
  description = "Una ejecución de Step Functions del pipeline ${var.environment} falló, expiró o se abortó"

  event_pattern = jsonencode({
    source        = ["aws.states"]
    "detail-type" = ["Step Functions Execution Status Change"]
    detail = {
      status          = ["FAILED", "TIMED_OUT", "ABORTED"]
      stateMachineArn = [module.step_functions.state_machine_arn]
    }
  })

  tags = local.tags
}

resource "aws_cloudwatch_event_target" "pipeline_failed" {
  rule = aws_cloudwatch_event_rule.pipeline_failed.name
  arn  = aws_sns_topic.pipeline_alerts.arn

  input_transformer {
    input_paths = {
      status = "$.detail.status"
      name   = "$.detail.name"
      error  = "$.detail.error"
      cause  = "$.detail.cause"
    }
    input_template = "\"[${var.environment}] El pipeline terminó en <status>. Ejecución: <name>. Error: <error>. Causa: <cause>\""
  }
}

# Un job de Glue falló aunque se haya lanzado a mano o fuera del pipeline
resource "aws_cloudwatch_event_rule" "glue_job_failed" {
  name        = "glue-job-failed-${var.environment}"
  description = "Un job de Glue de ${var.environment} terminó en FAILED, TIMEOUT o ERROR"

  event_pattern = jsonencode({
    source        = ["aws.glue"]
    "detail-type" = ["Glue Job State Change"]
    detail = {
      state   = ["FAILED", "TIMEOUT", "ERROR"]
      jobName = local.glue_job_names
    }
  })

  tags = local.tags
}

resource "aws_cloudwatch_event_target" "glue_job_failed" {
  rule = aws_cloudwatch_event_rule.glue_job_failed.name
  arn  = aws_sns_topic.pipeline_alerts.arn

  input_transformer {
    input_paths = {
      job   = "$.detail.jobName"
      state = "$.detail.state"
      run   = "$.detail.jobRunId"
      msg   = "$.detail.message"
    }
    input_template = "\"[${var.environment}] El job de Glue <job> terminó en <state>. Ejecución: <run>. Mensaje: <msg>\""
  }
}

# Alarmas de la API del tablero. Sin datos (nadie la llama) no es fallo: notBreaching.
resource "aws_cloudwatch_metric_alarm" "api_lambda_errors" {
  alarm_name          = "api-lambda-errors-${var.environment}"
  alarm_description   = "La Lambda api_kpis lanzó errores (¿falló la conexión al dw de Neon o hay un bug?)"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = module.api.lambda_function_name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.pipeline_alerts.arn]
  ok_actions          = [aws_sns_topic.pipeline_alerts.arn]
  tags                = local.tags
}

resource "aws_cloudwatch_metric_alarm" "api_gateway_5xx" {
  alarm_name          = "api-gateway-5xx-${var.environment}"
  alarm_description   = "La API del tablero devolvió respuestas 5xx: el dashboard puede estar sin datos"
  namespace           = "AWS/ApiGateway"
  metric_name         = "5xx"
  dimensions          = { ApiId = module.api.api_id }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.pipeline_alerts.arn]
  ok_actions          = [aws_sns_topic.pipeline_alerts.arn]
  tags                = local.tags
}
