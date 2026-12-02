output "state_bucket" {
  description = "Bucket del estado remoto: va en el backend de terraform/envs"
  value       = aws_s3_bucket.tfstate.bucket
}

# Para ver una sola persona:
#   terraform output -json credenciales_equipo | ConvertFrom-Json | Select-Object -ExpandProperty didier.parody
# Entregar por chat PRIVADO. Nunca en el grupo, en capturas ni en Git.
output "credenciales_equipo" {
  description = "Access key de cada integrante"
  sensitive   = true
  value = {
    for u, k in aws_iam_access_key.equipo : u => {
      aws_access_key_id     = k.id
      aws_secret_access_key = k.secret
      region                = var.region
    }
  }
}

output "github_actions_role_arn" {
  description = "ARN que usa aws-actions/configure-aws-credentials en los workflows"
  value       = aws_iam_role.github_actions.arn
}
