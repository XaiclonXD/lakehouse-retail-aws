# Monitoreo: dashboard de CloudWatch

Terraform crea un dashboard por entorno, **`lakehouse-dev`** y **`lakehouse-prod`**
(`infrastructure/terraform/dashboard.tf`). La URL sale en el output `dashboard_url` del apply.
Su rango por defecto es de 7 días.

## Qué muestra, fila por fila

| Fila | Widgets | Fuente |
|---|---|---|
| Pipeline | Ejecuciones iniciadas, exitosas, fallidas y con tiempo agotado; duración de cada ejecución en minutos | `AWS/States` |
| Duración por job | Última corrida de cada job (en segundos) e histórico por corrida | `Lakehouse` · `DuracionSegundos` |
| Uso de Glue | Uso de los workers (%), con una línea guía en 50 %; heap del driver y de los executors (%), con una línea en 90 % | `Glue` (métricas de observabilidad) |
| Calidad en silver | Filas por tabla; filas rechazadas, duplicados exactos y versiones descartadas por tabla | `Lakehouse` · `FilasSilver`, `Rechazadas`, `DuplicadosExactos`, `VersionesDescartadas` |
| Gold y Neon | Filas por tabla de gold y del dw; tamaño de la base de Neon (límite del plan: 1024 MB) | `Lakehouse` · `Filas`, `FilasDw`, `TamanoBaseMB` |
| Ingesta y API | Invocaciones y errores de `ingest_drive` y `xlsx_to_csv`; peticiones, 4xx y 5xx de la API; latencia p95 de API Gateway y de la Lambda; throttles de la Lambda | `AWS/Lambda`, `AWS/ApiGateway` |
| Glue y S3 | Corridas exitosas y errores de Glue; tamaño del bucket lakehouse (GB, se actualiza una vez al día) | `Glue`, `AWS/S3` |
| Logs | Errores y avisos recientes de los jobs y las Lambdas; conteos de silver por tabla sacados del log de `to_silver` | Logs Insights |

Los widgets de barras toman el **máximo del rango de tiempo** elegido. Para ver solo la última
corrida, pon el rango en 1 día. Las cifras de silver cuadran con `silver_<entorno>.control_calidad`
en Athena.

## De dónde salen las métricas `Lakehouse`

Cada job publica sus propias métricas con `publish_metrics` (en `src/jobs/*`) en el namespace
`Lakehouse`, con la dimensión `Job` (por ejemplo `to_silver_dev`) y, en las métricas por tabla,
también `Tabla`:

| Job | Métricas |
|---|---|
| todos | `DuracionSegundos` (se publica también si el job falla) |
| `to_silver` | `FilasBronze`, `Rechazadas`, `DuplicadosExactos`, `VersionesDescartadas`, `FilasSilver` por tabla |
| `to_gold` | `Filas` por tabla |
| `load_serving` | `FilasDw` por tabla y `TamanoBaseMB` (`pg_database_size` después del swap) |

Si CloudWatch rechaza el envío, el job solo deja un aviso en el log y no falla. El rol de Glue tiene
permiso `cloudwatch:PutMetricData` únicamente para el namespace `Lakehouse` (política
`glue_metrics`).

Las métricas de observabilidad de Glue (`glue.driver.workerUtilization`, uso de memoria, errores)
se activan con `--enable-observability-metrics` en los argumentos por defecto de los jobs.

## Cómo leerlo

- **¿Faltan workers?** Mira *Uso de los workers de Glue*. Si un job está por debajo de ~50 %, más
  workers no lo aceleran: el tiempo se va en el arranque, en JDBC o en escribir al catálogo. Si un job
  se mantiene cerca de 100 % y el heap pasa de 90 %, ahí sí conviene revisar su tamaño. El presupuesto
  es de 20 USD.
- **¿Qué job demora?** Mira *Duración de cada job por corrida*. La suma no da la duración del
  pipeline porque los pasos de ingesta corren en paralelo.
- **¿Se perdieron datos?** Mira *Silver: filas descartadas*: los rechazos tienen su motivo en
  `silver_<entorno>.rechazos`. Si gold y el dw muestran el mismo número de filas por tabla, la
  carga a Neon cuadró (`load_serving` además lo verifica y falla si no).
- **¿La API sufre?** Un 4xx alto incluye los 429 del throttling. Los 5xx y los errores de la Lambda
  indican que el dw no responde o que hay un fallo en el código.

## Costo

Las métricas personalizadas se cobran por cada hora en que se envían. Una corrida del pipeline
publica unas 120 y cuesta centavos. Un dashboard cuesta 3 USD al mes, salvo que entre en la capa gratuita
(3 dashboards de hasta 50 métricas). Las
consultas de Logs Insights de los widgets cobran por GB escaneado cada vez que se abre el dashboard,
y con estos volúmenes de log son fracciones de centavo.

## Si un widget sale vacío o con error

- Las métricas `Lakehouse` aparecen después de la primera corrida de cada job con este código.
- `TamanoBaseMB` y `FilasDw` requieren que `load_serving` haya terminado.
- Los widgets de logs fallan si un grupo de logs aún no existe. Por ejemplo,
  `/aws/lambda/ingest_drive_prod` no existe antes de la primera ejecución en prod.
- El tamaño del bucket lo publica S3 una vez al día.
