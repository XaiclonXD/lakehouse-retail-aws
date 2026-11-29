variable "region" {
  # La cuenta (plan gratuito, "nueva experiencia" con proyectos) solo permite servicios
  # regionales en su región de origen: us-east-2. El docente usa us-east-1, pero aquí
  # us-east-1 está bloqueada. Neon también se crea en us-east-2 para estar cerca.
  description = "Región del proyecto en AWS (región de origen de la cuenta)"
  type        = string
  default     = "us-east-2"
}

variable "aws_profile" {
  description = "Perfil local de AWS CLI (creado con aws login)"
  type        = string
  default     = "lakehouse"
}

variable "project" {
  description = "Prefijo de nombres de recursos"
  type        = string
  default     = "lakehouse-retail"
}

variable "github_owner" {
  description = "Dueño del repositorio en GitHub"
  type        = string
  default     = "XaiclonXD"
}

variable "team_members" {
  description = "Usuarios IAM de los integrantes (en terraform.tfvars, que no se sube a Git)"
  type        = list(string)
  default     = []
}

variable "github_repo" {
  description = "Nombre del repositorio en GitHub"
  type        = string
  default     = "lakehouse-retail-aws"
}
