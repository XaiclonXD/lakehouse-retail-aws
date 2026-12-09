locals {
  layers = ["landing", "bronze", "silver", "gold"]
  jobs   = ["extract_neon", "to_bronze", "to_silver", "to_gold", "load_serving"]

  # Extra arguments per job, on top of the shared ones.
  # extract_neon reads the neon connection by API instead of attaching it: an attached JDBC
  # connection must sit in a VPC, and reaching Neon from a VPC needs a NAT gateway (~32 USD/month).
  job_arguments = {
    extract_neon = {
      "--neon_connection"  = var.neon_connection
      "--lakehouse_bucket" = var.lakehouse_bucket
      "--schema"           = "retail"
      "--state_table"      = var.state_table
      # Driver uploaded by CI (scripts/package.sh); user jars first so it wins over any bundled one
      "--extra-jars"      = "s3://${var.scripts_bucket}/glue/jars/postgresql.jar"
      "--user-jars-first" = "true"
    }
    to_bronze = {
      "--lakehouse_bucket" = var.lakehouse_bucket
      "--bronze_database"  = aws_glue_catalog_database.layer["bronze"].name
      "--datalake-formats" = "iceberg"
      # Glue takes a single --conf key, so the other Spark properties ride inside its value
      "--conf" = join(" --conf ", [
        "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.glue_catalog.warehouse=s3://${var.lakehouse_bucket}/bronze/",
        "spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
        "spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
      ])
    }
    to_silver = {
      "--bronze_database"  = aws_glue_catalog_database.layer["bronze"].name
      "--silver_database"  = aws_glue_catalog_database.layer["silver"].name
      "--datalake-formats" = "iceberg"
      # Same catalog as to_bronze; new tables land under silver/ (silver_<env>.db/<table>)
      "--conf" = join(" --conf ", [
        "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.glue_catalog.warehouse=s3://${var.lakehouse_bucket}/silver/",
        "spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
        "spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
      ])
    }
    to_gold = {
      "--silver_database"  = aws_glue_catalog_database.layer["silver"].name
      "--gold_database"    = aws_glue_catalog_database.layer["gold"].name
      "--datalake-formats" = "iceberg"
      # Same catalog again; the star schema lands under gold/ (gold_<env>.db/<table>)
      "--conf" = join(" --conf ", [
        "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.glue_catalog.warehouse=s3://${var.lakehouse_bucket}/gold/",
        "spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
        "spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
      ])
    }
    load_serving = {
      "--gold_database"  = aws_glue_catalog_database.layer["gold"].name
      "--dw_connection"  = var.dw_connection
      "--dw_reader_role" = "api_lectura" # read-only role of the API, created once by hand (docs/neon_dw.md)
      # Same driver as extract_neon
      "--extra-jars"       = "s3://${var.scripts_bucket}/glue/jars/postgresql.jar"
      "--user-jars-first"  = "true"
      "--datalake-formats" = "iceberg"
      "--conf" = join(" --conf ", [
        "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.glue_catalog.warehouse=s3://${var.lakehouse_bucket}/gold/",
        "spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
        "spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
      ])
    }
  }
}

# Catalog database and crawler names are account-wide, hence the environment suffix
resource "aws_glue_catalog_database" "layer" {
  for_each = toset(local.layers)

  name = "${each.key}_${var.environment}"
  tags = var.tags
}

resource "aws_glue_crawler" "layer" {
  for_each = toset(local.layers)

  name          = "${each.key}_crawler_${var.environment}"
  role          = var.role_arn
  database_name = aws_glue_catalog_database.layer[each.key].name

  s3_target {
    path = "s3://${var.lakehouse_bucket}/${each.key}/"
  }

  tags = var.tags
}

resource "aws_glue_job" "job" {
  for_each = toset(local.jobs)

  name              = "${each.key}_${var.environment}"
  role_arn          = var.role_arn
  glue_version      = "6.0"
  worker_type       = "G.1X"
  number_of_workers = 2
  max_retries       = 0  # retried by Step Functions: a .sync task only follows the first Glue run
  timeout           = 30 # minutos; un job colgado no puede quemar más de 2 DPU x 30 min

  command {
    script_location = "s3://${var.scripts_bucket}/glue/jobs/${each.key}.py"
    python_version  = "3"
  }

  execution_property {
    max_concurrent_runs = 1
  }

  default_arguments = merge({
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    # Worker utilization, memory, errors and records read/written per job (dashboard.tf)
    "--enable-observability-metrics" = "true"
  }, lookup(local.job_arguments, each.key, {}))

  tags = var.tags
}
