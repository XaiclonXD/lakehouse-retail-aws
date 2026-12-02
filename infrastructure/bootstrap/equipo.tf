# Usuarios IAM del equipo, para trabajar desde la terminal de cada PC (AWS CLI, Terraform, Glue).
#
# Restricciones de esta cuenta (plan gratuito con "proyectos"): una SCP de AWS prohíbe
# iam:CreateGroup, iam:CreateLoginProfile e iam:DeleteLoginProfile. Por eso:
#   - Sin grupo: la política va pegada directamente a cada usuario.
#   - Sin contraseña de consola: para la consola se usa la invitación al proyecto.
#   - force_destroy = false: con true, Terraform intentaría DeleteLoginProfile al destruir
#     y la SCP lo bloquea. Las llaves y la política las retira Terraform antes del usuario.
#
# La access key la crea Terraform para que `terraform destroy` pueda borrar todo al final.
# La clave secreta queda en el estado LOCAL del bootstrap (no va a Git) y en la salida
# sensible `credenciales_equipo`. Cada integrante recibe SOLO la suya, por chat privado.

resource "aws_iam_user" "equipo" {
  for_each = toset(var.team_members)

  name          = each.value
  force_destroy = false
}

resource "aws_iam_user_policy_attachment" "equipo_admin" {
  for_each = aws_iam_user.equipo

  user       = each.value.name
  policy_arn = "arn:aws:iam::aws:policy/AdministratorAccess"
}

resource "aws_iam_access_key" "equipo" {
  for_each = aws_iam_user.equipo

  user = each.value.name
}
