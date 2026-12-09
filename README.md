<div align="center">

<img src="assets/logo.png" alt="Logo de CEIBA" width="220">

# Lakehouse retail en AWS

**De una base transaccional de 9 millones de registros a un tablero público de KPIs de ventas, con Glue, Step Functions, API Gateway y Terraform.**

Proyecto de **CEIBA** para **Fundamentos de Computación Paralela y Distribuida** (Universidad de Pamplona).

</div>

---

Un lakehouse retail en AWS que parte de una base transaccional de unos 9 millones de registros y de lotes incrementales en varios formatos, y los convierte en un tablero público de KPIs de ventas. El proyecto se despliega y se destruye por completo con Terraform.

## Descripción

Una cadena de tiendas en Colombia necesita saber qué tiendas venden más, dónde, cómo y a qué hora. El sistema extrae los datos, los aterriza en S3, los limpia y modela con Spark (AWS Glue), los expone mediante una API y los muestra en un tablero.

El tablero responde ocho preguntas de negocio:

- Ventas y ticket: venta neta, facturas, ticket promedio y unidades por ticket.
- Ranking de tiendas, total y por m² de área de venta.
- Mapa de calor por departamento y municipio.
- Tiendas abiertas según el día y la hora.
- Mezcla de canal de venta y medio de pago.
- Horas pico por día, con festivos frente a días normales.
- Cumplimiento de la meta mensual por tienda.
- Top de categorías y marcas, y peso de la marca propia.

Todo con filtros de periodo, zona, departamento, formato de tienda y canal.

## Arquitectura

```
Neon (OLTP, ~9 M filas) ──┐
                          ├─► landing ─► bronze ─► silver ─► gold ─► Neon (dw) ─► API Gateway + Lambda ─► Tablero
Google Drive (lotes y     │   (S3)       (Iceberg)  (Parquet)  (estrella)
catálogos .xlsx/.csv/.json)┘

Orquestación: Step Functions · Estado y auditoría: DynamoDB · Infraestructura: Terraform
```

| Capa | Responsabilidad | Formato |
|---|---|---|
| landing | Guarda el dato tal como llega, inmutable y por fecha de ingesta: es desde donde se reprocesa | Parquet (Neon), archivos originales (Drive) y el CSV de cada `.xlsx` |
| bronze | Carga incremental por día, agrega columnas de control | Iceberg (datos en Parquet), particionado por `_fecha_ingesta` |
| silver | Tipa, estandariza, deduplica y cruza con DIVIPOLA | Parquet |
| gold | Modelo estrella con llaves sustitutas | Parquet |

Columnas de control de bronze: `_origen`, `_fuente`, `_lote`, `_fecha_ingesta` y `_hash_registro`.

Landing no se sobrescribe ni se borra: cada copia va a la carpeta `ingest_date=<día>/` de su ingesta.
`to_bronze` lee solo las carpetas del día de la ejecución y reemplaza esa partición en bronze, así
que reintentar no duplica filas. Para reprocesar se corre con `--reprocesar_desde <fecha>`. Las
tablas de bronze salen de las rutas: `neon_<tabla>`, `lotes_<archivo>` y `catalogos_<archivo>`.

No hay VPC: la única puerta pública es API Gateway.

## Estado del proyecto

| Componente | Estado |
|---|---|
| Base transaccional en Neon: las 14 tablas del esquema `retail` se extraen a landing | Listo |
| Terraform: buckets S3, catálogo y crawlers de Glue, 5 jobs de Glue, workgroup de Athena | Listo y aplicado en dev |
| Terraform: Secrets Manager, roles IAM, Budgets, tabla DynamoDB, Step Functions | Listo y aplicado en dev |
| Bootstrap: bucket del estado, proveedor OIDC de GitHub, rol de CI | Listo |
| CI/CD: `terraform plan` en pull requests y `apply` al hacer push | Listo |
| Ingesta a landing: `extract_neon`, `ingest_drive`, `xlsx_to_csv` | Listo |
| Step Functions: ingesta en paralelo con auditoría en DynamoDB | Listo |
| Job `to_bronze`: carga incremental a Iceberg con reprocesamiento | Listo; falta desplegar y migrar landing (ver `docs/operacion_lotes.md`) |
| Jobs `to_silver`, `to_gold`, `load_serving` | Declarados en Terraform; scripts pendientes |
| API (API Gateway y Lambda): los 6 endpoints de KPIs consultan el `dw` de Neon | Lista (ver `docs/neon_dw.md`) |
| Tablero | Prototipo en `docs/mockups/` |
| Monitoreo: dashboard de CloudWatch y métricas de los jobs | Listo (ver `docs/monitoreo.md`) |

## Evidencias de ejecución

Capturas del 29 de noviembre de 2026, tomadas en el entorno dev de la cuenta del grupo (us-east-2).

### Pipeline en Step Functions

La máquina de estados `lakehouse-pipeline-dev` terminó correctamente en 2 min 55 s. Los estados en verde son el registro de inicio, la ingesta en paralelo y el registro de éxito; los estados de falla no se usaron.

<p align="center">
  <img src="docs/img/01-pipeline-grafo.png" alt="Grafo de la ejecución del pipeline en Step Functions" width="820"><br>
  <sub>Grafo de la ejecución del pipeline en Step Functions.</sub>
</p>

Cada estado con su recurso y duración: la Lambda `IngestDrive` tardó 2,1 s y el job de Glue `ExtractNeon`, 2 min 55 s.

<p align="center">
  <img src="docs/img/02-pipeline-estados.png" alt="Estados de la ejecución con su recurso y duración" width="820"><br>
  <sub>Estados de la ejecución con su recurso y duración.</sub>
</p>

### Datos en landing

Una carpeta en `landing/neon/` por cada una de las 14 tablas del esquema `retail`, en Parquet (unos 119 MB).

<p align="center">
  <img src="docs/img/03-landing-tablas-neon.png" alt="Tablas de Neon en landing/neon/ del bucket lakehouse" width="820"><br>
  <sub>Tablas de Neon en landing/neon/ del bucket lakehouse.</sub>
</p>

### Jobs de Glue

Los 5 jobs creados por Terraform, con Glue 6.0.

<p align="center">
  <img src="docs/img/04-glue-jobs-terraform.png" alt="Los 5 jobs de Glue creados por Terraform" width="820"><br>
  <sub>Los 5 jobs de Glue creados por Terraform.</sub>
</p>

Corrida de `extract_neon_dev`: exitosa, 2 min 17 s, 2 DPU con workers G.1X y 0,076 DPU-horas. A 0,44 USD por DPU-hora, una extracción completa cuesta unos 0,03 USD.

<p align="center">
  <img src="docs/img/05-glue-corrida-extract-neon.png" alt="Corrida de extract_neon_dev: exitosa, 2 min 17 s, 0,076 DPU-horas" width="820"><br>
  <sub>Corrida de extract_neon_dev: exitosa, 2 min 17 s, 0,076 DPU-horas.</sub>
</p>

### Auditoría en DynamoDB

La tabla `lakehouse-pipeline-state-dev` guarda cada corrida (`RUN#`), el estado de cada tarea (`TASK#`) y el cursor de cambios de Google Drive.

<p align="center">
  <img src="docs/img/06-dynamodb-auditoria.png" alt="Tabla lakehouse-pipeline-state-dev en DynamoDB" width="820"><br>
  <sub>Tabla lakehouse-pipeline-state-dev en DynamoDB.</sub>
</p>

### Despliegue con GitHub Actions

Los dos despliegues del workflow `terraform-apply` sobre la rama `dev` terminaron correctamente, sin intervención manual en la consola.

<p align="center">
  <img src="docs/img/07-github-actions-apply.png" alt="Ejecuciones del workflow terraform-apply en la rama dev" width="820"><br>
  <sub>Ejecuciones del workflow terraform-apply en la rama dev.</sub>
</p>

### Control de costos

Dos presupuestos activos: `lakehouse-retail-dev-monthly-budget` (20 USD, creado por Terraform con alertas en 10 y 20 USD) y `lakehouse-alerta` (10 USD, alerta temprana).

<p align="center">
  <img src="docs/img/08-alarmas-presupuesto.png" alt="Presupuestos de AWS Budgets: 20 USD (Terraform) y 10 USD (alerta)" width="820"><br>
  <sub>Presupuestos de AWS Budgets: 20 USD (Terraform) y 10 USD (alerta).</sub>
</p>

### Decisión de diseño: región us-east-2

El enunciado usa us-east-1, pero la cuenta del grupo es del plan gratuito de AWS y una política de organización (SCP) niega los servicios regionales fuera de su región de origen, us-east-2. Por eso toda la infraestructura se desplegó en us-east-2. La base de Neon sigue en us-east-1: está fuera de AWS y se conecta por internet con TLS, así que la región no la afecta.

## Estructura del repositorio

```
.
├── assets/logo.png           # Logo de CEIBA
├── infrastructure/
│   ├── bootstrap/            # Se aplica una sola vez: estado remoto, OIDC de GitHub y usuarios del equipo
│   └── terraform/
│       ├── modules/          # s3, glue y step_functions
│       ├── environments/     # dev y prod: backend.hcl y terraform.tfvars
│       └── *.tf              # Secretos, roles IAM, DynamoDB, Lambdas, Athena y Budgets
├── src/
│   ├── jobs/extract_neon/    # Job de Glue: Neon a landing
│   └── lambdas/              # ingest_drive y xlsx_to_csv
├── orchestration/step-functions/definitions/   # Máquina de estados (ASL)
├── scripts/package.sh        # Empaqueta jobs, Lambdas y el driver JDBC en dist/
├── tests/unit/               # Pruebas unitarias
├── docs/
│   ├── mockups/              # Mockups del tablero (escritorio y celular)
│   └── img/                  # Capturas de ejecución del README
└── .github/workflows/        # terraform-plan y terraform-apply
```

## Tecnologías

AWS (S3, Glue con Spark, Step Functions, Lambda, DynamoDB, Athena, Secrets Manager, IAM, Budgets), Terraform, Python, Neon (PostgreSQL), Google Drive API y GitHub Actions.

## Despliegue

El despliegue lo hace GitHub Actions con credenciales temporales por OIDC; no hay llaves de AWS guardadas en el repositorio.

| Rama | Entorno | Qué ocurre |
|---|---|---|
| Pull request | n/a | `terraform plan`, comentado en el PR |
| `dev` | dev | `terraform apply` y subida de scripts de Glue |
| `main` | prod | `terraform apply` y subida de scripts de Glue |

### Configuración inicial

1. Aplicar `infrastructure/bootstrap` una vez con una cuenta administradora. Copia `terraform.tfvars.example` a `terraform.tfvars` y completa `team_members`. Crea el bucket del estado, el proveedor OIDC y el rol que usa el CI.
2. En GitHub, crear los entornos `dev` y `prod` y cargar en cada uno estos secrets:
   - `NEON_DB_CREDENTIALS`: JSON con `host`, `port`, `dbname`, `username` y `password`.
   - `GCP_SERVICE_ACCOUNT_KEY`: el JSON completo de la cuenta de servicio con acceso a la API de Drive.
3. Crear la variable de repositorio `ALERT_EMAIL` con uno o varios correos separados por coma, para las alertas de presupuesto.
4. Compartir las carpetas de Drive con el correo de la cuenta de servicio.

Los valores de los secrets nunca se suben al repositorio.

### Desplegar y destruir desde local (opcional)

```bash
cd infrastructure/terraform
terraform init -backend-config=environments/dev/backend.hcl
bash ../../scripts/package.sh
terraform apply -var-file=environments/dev/terraform.tfvars
# ...
terraform destroy -var-file=environments/dev/terraform.tfvars
```

Las variables sensibles (`neon_db_credentials`, `neon_jdbc_url`, `gcp_service_account_key` y `alert_email`) se pasan como variables de entorno `TF_VAR_...`.

## Desarrollo

Para empaquetar los jobs de Glue y las Lambdas:

```bash
bash scripts/package.sh
```

Genera `dist/` con los scripts de Glue, el driver JDBC de Postgres (con su suma de verificación) y un zip por Lambda.

Para correr las pruebas unitarias:

```bash
python -m pytest tests/unit
```

### Flujo de trabajo del equipo

- Una rama por tarea (`feat/...`, `infra/...`, `front/...`) y un pull request con revisión de otro integrante.
- Los merges van a `dev`; `main` recibe el pull request de `dev` cuando se va a producción.
- Commits con el formato `tipo: descripción` (feat, fix, docs, infra, refactor).
- Nunca se suben `.env`, `*.tfvars`, dumps, claves ni datos.

## Seguridad

- Neon con TLS obligatorio en la conexión JDBC.
- Credenciales en Secrets Manager, leídas en ejecución y nunca en el código.
- Buckets con acceso público bloqueado y versionado.
- Un rol IAM por servicio (Glue y Lambda).
- Resultados de Athena cifrados con SSE-S3 y tope de 1 GiB escaneado por consulta.

## Costos

- Alertas de AWS Budgets a 10 y 20 USD, filtradas por las etiquetas `Project` y `Environment`.
- Jobs de Glue con 2 workers G.1X y un límite de 30 minutos.
- Ciclos de vida en S3: landing pasa a Glacier Instant Retrieval a los 30 días (Glue lo sigue leyendo para reprocesar), las demás capas a Standard-IA, y los resultados de Athena se borran a los 7 días.
- Costo estimado hasta el Avance 1: unos 0,07 USD en dos corridas de Glue, menos de 0,01 USD al mes de S3 (~140 MB) y unos 0,80 USD al mes de Secrets Manager (30 días gratis por secreto nuevo). Lambda, Step Functions, DynamoDB y Athena están dentro del nivel gratuito.
- Todo se apaga con `terraform destroy`.

## Entregas

| Entrega | Fecha |
|---|---|
| Avance 1 | 30 de noviembre de 2026 |
| Avance 2 | 2 de diciembre de 2026 |
| Sustentación final | 9 de diciembre de 2026 |

## Equipo

Jhoan Araque, Didier Parody y Danna Bautista.

Docente: Juan Alejandro Carrillo Jaimes.

## Créditos

El repositorio parte de un fork de [didier-lakehouse-101](https://github.com/DidierParody/didier-lakehouse-101), un proyecto anterior de Didier.
