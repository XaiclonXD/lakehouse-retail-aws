# CloudWatch dashboard of the whole application: pipeline, Glue jobs, data quality per layer, Neon
# dw, ingestion Lambdas and the public API, plus recent errors from the logs.
#
# Sources:
#   - AWS/States, AWS/Lambda, AWS/ApiGateway, AWS/S3: published by AWS.
#   - Glue (observability metrics, --enable-observability-metrics): worker utilization, memory, errors.
#   - Lakehouse (custom, published by the jobs themselves, see publish_metrics in src/jobs/*):
#       DuracionSegundos per job; FilasBronze, Rechazadas, DuplicadosExactos, VersionesDescartadas,
#       FilasSilver per silver table; Filas per gold table; FilasDw per dw table and TamanoBaseMB.
#   - Logs Insights over the jobs' output log and the Lambdas' logs.
# Custom metrics are billed per hour in which they are sent, so a pipeline run costs cents.

locals {
  dashboard_jobs = ["extract_neon", "to_bronze", "to_silver", "to_gold", "load_serving"]
  sfn_arn        = module.step_functions.state_machine_arn

  # A SEARCH over the custom metrics of one job, one line per table
  lakehouse_search = {
    for key, spec in {
      silver_filas = ["FilasSilver", "to_silver"]
      rechazadas   = ["Rechazadas", "to_silver"]
      duplicados   = ["DuplicadosExactos", "to_silver"]
      versiones    = ["VersionesDescartadas", "to_silver"]
      gold_filas   = ["Filas", "to_gold"]
      dw_filas     = ["FilasDw", "load_serving"]
    } : key => "SEARCH('{Lakehouse,Job,Tabla} MetricName=\"${spec[0]}\" Job=\"${spec[1]}_${var.environment}\"', 'Maximum', 3600)"
  }

  # Glue observability metrics of this environment's jobs, by exact name. JobRunId is not filtered:
  # Glue publishes the run id or "ALL" depending on the metric
  glue_jobs = "(${join(" OR ", [for job in local.dashboard_jobs : "JobName=\"${job}_${var.environment}\""])})"
  glue_search = {
    for key, spec in {
      utilization   = ["glue.driver.workerUtilization", "Average"]
      heap_driver   = ["glue.driver.memory.heap.used.percentage", "Maximum"]
      heap_executor = ["glue.ALL.memory.heap.used.percentage", "Maximum"]
      errors        = ["glue.error.ALL", "Sum"]
      succeeded     = ["glue.succeed.ALL", "Sum"]
    } : key => "SEARCH('{Glue,JobName,JobRunId,ObservabilityGroup,Type} MetricName=\"${spec[0]}\" ${local.glue_jobs}', '${spec[1]}', 300)"
  }

  dashboard_widgets = [
    {
      type = "text", x = 0, y = 0, width = 24, height = 3
      properties = {
        markdown = join("\n", [
          "# Lakehouse retail · ${var.environment}",
          "De arriba abajo: **pipeline** (Step Functions) → **duración de cada job** → **uso de Glue** → **calidad en silver** → **gold y Neon dw** → **ingesta y API** → **errores recientes**.",
          "Para decidir si un job necesita más workers, mira *Uso de los workers*: por debajo de ~50 % sobran workers y el tiempo se va en otra cosa (arranque, JDBC, escrituras al catálogo). Las barras toman el máximo del rango de tiempo: pon el rango en 1 día para ver solo la última corrida, que cuadra con `silver_${var.environment}.control_calidad` en Athena.",
        ])
      }
    },

    # --- Pipeline ------------------------------------------------------------------------------
    {
      type = "metric", x = 0, y = 3, width = 8, height = 6
      properties = {
        title                = "Ejecuciones del pipeline", region = var.region, view = "singleValue", stat = "Sum"
        setPeriodToTimeRange = true
        metrics = [
          ["AWS/States", "ExecutionsStarted", "StateMachineArn", local.sfn_arn, { label = "Iniciadas" }],
          [".", "ExecutionsSucceeded", ".", ".", { label = "Exitosas", color = "#2ca02c" }],
          [".", "ExecutionsFailed", ".", ".", { label = "Fallidas", color = "#d62728" }],
          [".", "ExecutionsTimedOut", ".", ".", { label = "Tiempo agotado" }],
        ]
      }
    },
    {
      type = "metric", x = 8, y = 3, width = 16, height = 6
      properties = {
        title  = "Duración de cada ejecución del pipeline (minutos)", region = var.region, view = "timeSeries"
        period = 300, stat = "Maximum"
        metrics = [
          [{ expression = "m1 / 60000", label = "Duración (min)", id = "e1" }],
          ["AWS/States", "ExecutionTime", "StateMachineArn", local.sfn_arn, { id = "m1", visible = false }],
        ]
        yAxis = { left = { min = 0, label = "min", showUnits = false } }
      }
    },

    # --- Duration per job --------------------------------------------------------------------
    {
      type = "metric", x = 0, y = 9, width = 8, height = 6
      properties = {
        title  = "Última corrida de cada job (segundos)", region = var.region, view = "singleValue"
        period = 300, stat = "Maximum"
        metrics = [for job in local.dashboard_jobs :
        ["Lakehouse", "DuracionSegundos", "Job", "${job}_${var.environment}", { label = job }]]
      }
    },
    {
      type = "metric", x = 8, y = 9, width = 16, height = 6
      properties = {
        title  = "Duración de cada job por corrida (segundos)", region = var.region, view = "timeSeries"
        period = 300, stat = "Maximum", stacked = false
        metrics = [for job in local.dashboard_jobs :
        ["Lakehouse", "DuracionSegundos", "Job", "${job}_${var.environment}", { label = job }]]
        yAxis = { left = { min = 0, showUnits = false } }
      }
    },

    # --- Glue ----------------------------------------------------------------------------------
    {
      type = "metric", x = 0, y = 15, width = 12, height = 6
      properties = {
        title       = "Uso de los workers de Glue (%)", region = var.region, view = "timeSeries"
        metrics     = [[{ expression = local.glue_search.utilization, id = "e1", label = "$${PROP('Dim.JobName')}" }]]
        yAxis       = { left = { min = 0, max = 100, showUnits = false } }
        annotations = { horizontal = [{ value = 50, label = "por debajo, más workers no ayudan" }] }
      }
    },
    {
      type = "metric", x = 12, y = 15, width = 12, height = 6
      properties = {
        title = "Memoria de Glue: heap usado (%)", region = var.region, view = "timeSeries"
        metrics = [
          [{ expression = local.glue_search.heap_driver, id = "e1", label = "driver $${PROP('Dim.JobName')}" }],
          [{ expression = local.glue_search.heap_executor, id = "e2", label = "executors $${PROP('Dim.JobName')}" }],
        ]
        yAxis       = { left = { min = 0, max = 100, showUnits = false } }
        annotations = { horizontal = [{ value = 90, label = "riesgo de quedarse sin memoria", color = "#d62728" }] }
      }
    },

    # --- Data quality in silver --------------------------------------------------------------
    {
      type = "metric", x = 0, y = 21, width = 12, height = 7
      properties = {
        title                = "Silver: filas por tabla (máximo del rango)", region = var.region, view = "bar"
        setPeriodToTimeRange = true
        metrics              = [[{ expression = local.lakehouse_search.silver_filas, id = "e1", label = "$${PROP('Dim.Tabla')}" }]]
      }
    },
    {
      type = "metric", x = 12, y = 21, width = 12, height = 7
      properties = {
        title                = "Silver: filas descartadas por tabla (máximo del rango)", region = var.region, view = "bar"
        setPeriodToTimeRange = true
        metrics = [
          [{ expression = local.lakehouse_search.rechazadas, id = "e1", label = "rechazadas $${PROP('Dim.Tabla')}" }],
          [{ expression = local.lakehouse_search.duplicados, id = "e2", label = "duplicados $${PROP('Dim.Tabla')}" }],
          [{ expression = local.lakehouse_search.versiones, id = "e3", label = "versiones $${PROP('Dim.Tabla')}" }],
        ]
      }
    },

    # --- Gold and Neon dw --------------------------------------------------------------------
    {
      type = "metric", x = 0, y = 28, width = 10, height = 7
      properties = {
        title   = "Gold: filas por tabla (máximo del rango)", region = var.region, view = "bar", setPeriodToTimeRange = true
        metrics = [[{ expression = local.lakehouse_search.gold_filas, id = "e1", label = "$${PROP('Dim.Tabla')}" }]]
      }
    },
    {
      type = "metric", x = 10, y = 28, width = 10, height = 7
      properties = {
        title   = "Neon dw: filas por tabla (máximo del rango)", region = var.region, view = "bar", setPeriodToTimeRange = true
        metrics = [[{ expression = local.lakehouse_search.dw_filas, id = "e1", label = "$${PROP('Dim.Tabla')}" }]]
      }
    },
    {
      type = "metric", x = 20, y = 28, width = 4, height = 7
      properties = {
        title   = "Neon: tamaño de la base (MB)", region = var.region, view = "singleValue", sparkline = true
        period  = 300, stat = "Maximum"
        metrics = [["Lakehouse", "TamanoBaseMB", "Job", "load_serving_${var.environment}", { label = "pico de la carga (límite 1024)" }]]
      }
    },

    # --- Ingestion and API -------------------------------------------------------------------
    {
      type = "metric", x = 0, y = 35, width = 8, height = 6
      properties = {
        title = "Lambdas de ingesta", region = var.region, view = "timeSeries", period = 300, stat = "Sum"
        metrics = [
          ["AWS/Lambda", "Invocations", "FunctionName", aws_lambda_function.ingest_drive.function_name, { label = "ingest_drive: invocaciones" }],
          [".", "Errors", ".", ".", { label = "ingest_drive: errores", color = "#d62728" }],
          [".", "Invocations", ".", aws_lambda_function.xlsx_to_csv.function_name, { label = "xlsx_to_csv: invocaciones" }],
          [".", "Errors", ".", ".", { label = "xlsx_to_csv: errores", color = "#ff7f0e" }],
        ]
      }
    },
    {
      type = "metric", x = 8, y = 35, width = 8, height = 6
      properties = {
        title = "API: peticiones y errores", region = var.region, view = "timeSeries", period = 300, stat = "Sum"
        metrics = [
          ["AWS/ApiGateway", "Count", "ApiId", module.api.api_id, "Stage", "$default", { label = "peticiones" }],
          [".", "4xx", ".", ".", ".", ".", { label = "4xx (incluye 429 por throttling)", color = "#ff7f0e" }],
          [".", "5xx", ".", ".", ".", ".", { label = "5xx", color = "#d62728" }],
        ]
      }
    },
    {
      type = "metric", x = 16, y = 35, width = 8, height = 6
      properties = {
        title = "API: latencia (ms)", region = var.region, view = "timeSeries", period = 300
        metrics = [
          ["AWS/ApiGateway", "Latency", "ApiId", module.api.api_id, "Stage", "$default", { stat = "p95", label = "API Gateway p95" }],
          ["AWS/Lambda", "Duration", "FunctionName", module.api.lambda_function_name, { stat = "p95", label = "Lambda api_kpis p95" }],
        ]
        yAxis = { left = { min = 0, showUnits = false } }
      }
    },
    {
      type = "metric", x = 0, y = 41, width = 8, height = 6
      properties = {
        title = "Glue: corridas exitosas y errores", region = var.region, view = "timeSeries", period = 300
        metrics = [
          [{ expression = local.glue_search.succeeded, id = "e1", label = "exitosas $${PROP('Dim.JobName')}" }],
          [{ expression = local.glue_search.errors, id = "e2", label = "errores $${PROP('Dim.JobName')}" }],
        ]
      }
    },
    {
      type = "metric", x = 8, y = 41, width = 8, height = 6
      properties = {
        title  = "Lakehouse en S3 (GB, diario)", region = var.region, view = "singleValue", sparkline = true
        period = 86400, stat = "Average"
        metrics = [
          [{ expression = "m1 / 1073741824", label = "GB en el bucket", id = "e1" }],
          ["AWS/S3", "BucketSizeBytes", "BucketName", module.s3.bucket_names.lakehouse, "StorageType", "StandardStorage", { id = "m1", visible = false }],
        ]
      }
    },
    {
      type = "metric", x = 16, y = 41, width = 8, height = 6
      properties = {
        title = "API: throttling y errores de la Lambda", region = var.region, view = "timeSeries", period = 300, stat = "Sum"
        metrics = [
          ["AWS/Lambda", "Errors", "FunctionName", module.api.lambda_function_name, { label = "errores", color = "#d62728" }],
          [".", "Throttles", ".", ".", { label = "throttles" }],
        ]
      }
    },

    # --- Logs ----------------------------------------------------------------------------------
    {
      type = "log", x = 0, y = 47, width = 24, height = 8
      properties = {
        title = "Errores y avisos recientes (jobs y Lambdas)", region = var.region, view = "table"
        query = join(" ", [
          "SOURCE '/aws-glue/jobs/output'",
          "| SOURCE '/aws-glue/jobs/error'",
          "| SOURCE '/aws/lambda/${aws_lambda_function.ingest_drive.function_name}'",
          "| SOURCE '/aws/lambda/${module.api.lambda_function_name}'",
          "| fields @timestamp, @log, @message",
          "| filter @message like /( ERROR | WARNING |Traceback|Error:|Task timed out)/",
          "| sort @timestamp desc | limit 50",
        ])
      }
    },
    {
      type = "log", x = 0, y = 55, width = 24, height = 8
      properties = {
        title = "Silver por tabla, del log de to_silver (bronze → descartes → silver)", region = var.region, view = "table"
        query = join(" ", [
          "SOURCE '/aws-glue/jobs/output'",
          "| filter @message like /to_silver: \\w+: bronze \\d+/",
          "| parse @message /to_silver: (?<tabla>\\w+): bronze (?<bronze>\\d+), rechazadas (?<rechazadas>\\d+), duplicados (?<duplicados>\\d+), versiones (?<versiones>\\d+) -> silver (?<silver>\\d+) ?(?<nota>.*)/",
          "| display @timestamp, tabla, bronze, rechazadas, duplicados, versiones, silver, nota",
          "| sort @timestamp desc | limit 40",
        ])
      }
    },
  ]
}

resource "aws_cloudwatch_dashboard" "lakehouse" {
  dashboard_name = "lakehouse-${var.environment}"
  dashboard_body = jsonencode({ start = "-P7D", widgets = local.dashboard_widgets })
}

output "dashboard_url" {
  description = "CloudWatch dashboard of the pipeline, the data quality and the API"
  value       = "https://${var.region}.console.aws.amazon.com/cloudwatch/home?region=${var.region}#dashboards/dashboard/${aws_cloudwatch_dashboard.lakehouse.dashboard_name}"
}
