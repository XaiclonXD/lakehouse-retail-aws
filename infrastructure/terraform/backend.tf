terraform {
  # `key` is per environment: terraform init -backend-config=environments/<env>/backend.hcl
  backend "s3" {
    bucket       = "lakehouse-retail-tfstate-696397267454" # creado por infrastructure/bootstrap
    region       = "us-east-2"
    encrypt      = true
    use_lockfile = true # S3-native state locking (Terraform >= 1.10), no DynamoDB table needed
  }
}
