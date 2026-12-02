locals {
  tags = {
    Project     = "lakehouse-retail"
    Environment = var.environment
    Owner       = "equipo-ceiba"
    ManagedBy   = "Terraform"
    Application = "lakehouse-retail-ceiba"
  }

  # ALERT_EMAIL (variable del repositorio en GitHub) admite varios correos separados por coma
  alert_emails = [for e in split(",", var.alert_email) : trimspace(e) if trimspace(e) != ""]

  bucket_names = {
    scripts   = "bucket-scripts-${random_id.bucket_suffix.hex}"
    lakehouse = "bucket-lakehouse-${random_id.bucket_suffix.hex}"
  }

  # Folder prefixes to create inside each bucket
  bucket_folders = {
    scripts   = ["glue/jobs/", "athena/queries/"]
    lakehouse = ["landing/", "bronze/", "silver/", "gold/", "athena-results/"]
  }

  bucket_arns = { for k, name in local.bucket_names : k => "arn:aws:s3:::${name}" }
}

# S3 bucket names are global; the suffix keeps them unique (one per environment state)
resource "random_id" "bucket_suffix" {
  byte_length = 4
}
