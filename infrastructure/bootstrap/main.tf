# Bootstrap: lo que debe existir ANTES del primer pipeline.
#   1. Bucket S3 para el estado remoto de Terraform (backend compartido por el equipo y CI).
#   2. Proveedor OIDC de GitHub, para que GitHub Actions entre a AWS sin llaves permanentes.
#   3. Rol IAM que GitHub Actions asume, limitado a este repositorio.
#
# Se aplica UNA sola vez, desde el PC del dueño de la cuenta, con estado LOCAL
# (no puede guardar su estado en un bucket que él mismo crea).
# El terraform.tfstate de esta carpeta NO va a Git (.gitignore) pero hay que conservarlo:
# sin él, este bootstrap no se puede destruir con Terraform al final del proyecto.

terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  region  = var.region
  profile = var.aws_profile

  default_tags {
    tags = {
      Proyecto  = var.project
      Entorno   = "academico"
      ManagedBy = "Terraform"
      Stack     = "bootstrap"
    }
  }
}

data "aws_caller_identity" "current" {}

locals {
  state_bucket = "${var.project}-tfstate-${data.aws_caller_identity.current.account_id}"
  github_repo  = "${var.github_owner}/${var.github_repo}"

  # GitHub firma el claim "sub" con los IDs inmutables del dueño y del repo
  # (repo:Dueño@ID/Repo@ID:...). Se acepta también el formato clásico (repo:Dueño/Repo:...).
  github_subject_prefixes = [
    "repo:${var.github_owner}@${var.github_owner_id}/${var.github_repo}@${var.github_repo_id}",
    "repo:${local.github_repo}",
  ]
  github_subject_suffixes = [
    "environment:dev",
    "environment:prod",
    "pull_request",
    "ref:refs/heads/main",
    "ref:refs/heads/dev",
  ]
  github_subjects = [
    for pair in setproduct(local.github_subject_prefixes, local.github_subject_suffixes) : "${pair[0]}:${pair[1]}"
  ]
}

# ---------------------------------------------------------------------------
# 1. Bucket del estado remoto
# ---------------------------------------------------------------------------
resource "aws_s3_bucket" "tfstate" {
  bucket = local.state_bucket

  # Permite borrarlo al final del proyecto aunque tenga versiones del estado.
  force_destroy = true
}

# Versionado: si un apply corrompe el estado, se puede volver a la versión anterior.
resource "aws_s3_bucket_versioning" "tfstate" {
  bucket = aws_s3_bucket.tfstate.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "tfstate" {
  bucket = aws_s3_bucket.tfstate.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "tfstate" {
  bucket                  = aws_s3_bucket.tfstate.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Las versiones viejas del estado se borran a los 30 días para no acumular costo.
resource "aws_s3_bucket_lifecycle_configuration" "tfstate" {
  bucket     = aws_s3_bucket.tfstate.id
  depends_on = [aws_s3_bucket_versioning.tfstate]

  rule {
    id     = "expirar-versiones-viejas"
    status = "Enabled"
    filter {}

    noncurrent_version_expiration {
      noncurrent_days = 30
    }
  }
}

# ---------------------------------------------------------------------------
# 2. Proveedor OIDC de GitHub Actions
# ---------------------------------------------------------------------------
# AWS valida el token de GitHub contra este emisor. No se guarda ninguna llave en GitHub.
resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

# ---------------------------------------------------------------------------
# 3. Rol que asume GitHub Actions
# ---------------------------------------------------------------------------
data "aws_iam_policy_document" "github_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.github.arn]
    }

    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }

    # Solo este repo. Cualquier otro repo de GitHub es rechazado.
    #   - environment:dev / environment:prod -> jobs de apply que declaran `environment:`
    #     (cuando un job usa un environment, GitHub firma el token con ese "sub").
    #   - pull_request -> jobs de plan en los PR.
    #   - ref main / dev -> jobs sin environment en esas ramas.
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values   = local.github_subjects
    }
  }
}

resource "aws_iam_role" "github_actions" {
  name                 = "${var.project}-github-actions"
  description          = "Rol que asume GitHub Actions (${local.github_repo}) para terraform plan/apply"
  assume_role_policy   = data.aws_iam_policy_document.github_trust.json
  max_session_duration = 3600
}

# Terraform crea roles IAM, buckets, Glue, Lambda, Step Functions, etc., así que necesita
# permisos amplios. Para un proyecto académico de una sola cuenta se acepta AdministratorAccess;
# el control real está en la trust policy de arriba (solo este repo, solo main o PR).
resource "aws_iam_role_policy_attachment" "github_actions_admin" {
  role       = aws_iam_role.github_actions.name
  policy_arn = "arn:aws:iam::aws:policy/AdministratorAccess"
}
