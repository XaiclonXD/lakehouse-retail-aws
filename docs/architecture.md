# Arquitectura

Lakehouse de ventas retail en AWS. Junta las ventas de la base operativa (Neon) y los lotes que
llegan por Google Drive, los limpia y modela en capas sobre S3, y publica los indicadores en un dw
de Postgres que lee la API del tablero.

Documentos relacionados:

| Tema | Documento |
|---|---|
| Tablas del `dw`, sus columnas y de qué tabla sale cada campo de la API | [contrato_datos.md](contrato_datos.md) |
| El dw en Neon: puesta en marcha, dev y prod, contraseñas, cómo carga | [neon_dw.md](neon_dw.md) |
| Lotes, reprocesos y entradas del pipeline | [operacion_lotes.md](operacion_lotes.md) |
| Tablero de CloudWatch | [monitoreo.md](monitoreo.md) |
| Contrato HTTP de la API | [openapi.yaml](openapi.yaml) |

Los bloques SQL de este documento **explican** lo que hace cada job: los jobs están escritos en
PySpark y no ejecutan ese SQL. El SQL de `load_serving` sí es casi el mismo que el job envía a Postgres.

---

## 1. Vista general

```mermaid
flowchart LR
    subgraph fuentes["Fuentes"]
        drive["Google Drive<br/>lotes y catálogos"]
        oltp[("Neon proyecto 1<br/>OLTP retail")]
    end
    subgraph aws["AWS us-east-2"]
        subgraph ingesta["Ingesta"]
            ing["ingest_drive<br/>Lambda"]
            ext["extract_neon<br/>Glue"]
        end
        subgraph lake["Lakehouse en S3 (Iceberg)"]
            landing[/"landing<br/>crudo, por día"/]
            bronze[/"bronze<br/>texto + control"/]
            silver[/"silver<br/>tipado y limpio"/]
            gold[/"gold<br/>modelo estrella"/]
        end
        ls["load_serving<br/>Glue"]
        api["API Gateway + api_kpis<br/>Lambda"]
        athena["Athena"]
    end
    dw[("Neon proyecto 2<br/>dw")]
    front["Tablero<br/>Vercel"]

    drive --> ing --> landing
    oltp --> ext --> landing
    landing -->|to_bronze| bronze -->|to_silver| silver -->|to_gold| gold
    gold --> ls --> dw
    gold -.-> athena
    front -->|HTTPS| api -->|solo lectura| dw
```

| Pregunta | Respuesta corta |
|---|---|
| ¿Qué entra? | Las tablas del esquema `retail` de Neon (copia completa) y los archivos de Drive: lotes de ventas (CSV, JSON Lines, CSV regional), novedades y catálogos (DIVIPOLA, festivos, metas; algunos en `.xlsx`). |
| ¿Dónde se procesa? | En Glue 6.0 (Spark 4.1), orquestado por Step Functions. |
| ¿Dónde vive la historia? | En S3. `landing` es inmutable y está separado por día, así que todo lo demás se puede reconstruir desde ahí. |
| ¿Qué lee el tablero? | El `dw` en Neon: dimensiones, metas y agregados. Los hechos línea a línea (`fact_ventas`, `fact_pagos`) se quedan en gold y se consultan con Athena. |
| ¿Cómo se despliega? | Todo con Terraform, desde GitHub Actions: un push a `dev` despliega dev y un push a `main` despliega prod. |

## 2. Infraestructura

![Infraestructura del lakehouse](img/arquitectura-infraestructura.png)

El diagrama usa los íconos oficiales de AWS (*AWS Architecture Icons*), más los de GitHub Actions,
Terraform, PostgreSQL y Vercel. Google Drive va sin logo. Para regenerarlo:
`python3 scripts/diagrama_infraestructura.py` (requiere `pip install diagrams pillow`).

Cada recurso lleva el sufijo del ambiente (`_dev`, `-prod`…). Un ambiente tiene:

| Servicio | Recurso | Para qué |
|---|---|---|
| S3 | `bucket-lakehouse-<sufijo>` | `landing/`, `bronze/`, `silver/`, `gold/`. Versionado; las versiones viejas se borran a los 90 días. |
| S3 | `bucket-scripts-<sufijo>` | Scripts de los jobs de Glue y el JAR del driver de Postgres. Los sube CI. |
| Glue | 5 jobs: `extract_neon`, `to_bronze`, `to_silver`, `to_gold`, `load_serving` | Glue 6.0, 2 workers G.1X, 30 min de límite, una corrida a la vez. Los reintentos los hace Step Functions. |
| Glue Data Catalog | `bronze_<env>`, `silver_<env>`, `gold_<env>` | Catálogo de las tablas Iceberg, que leen Spark y Athena. Hay un crawler por capa, sin horario. |
| Lambda | `ingest_drive` | Copia de Drive a `landing` lo que cambió desde la última corrida (300 s, 512 MB). |
| Lambda | `xlsx_to_csv` | Convierte cada `.xlsx` que llega a `landing/` en un CSV por hoja (evento de S3). |
| Lambda + API Gateway | `api_kpis`, `lakehouse-api-<env>` | API HTTP de solo lectura sobre el `dw`. CORS solo para los orígenes del tablero, y throttling de 10 peticiones/s con ráfagas de 20. |
| Step Functions | `lakehouse-pipeline-<env>` | Orquesta todo el flujo y registra cada corrida. |
| DynamoDB | `lakehouse-pipeline-state-<env>` | Estado de corridas y tareas, y cursor de Drive. |
| Secrets Manager | `lakehouse-retail/<env>/neon-db`, `neon-dw`, `neon-dw-api`, `gcp-service-account` | Credenciales. Terraform las escribe sin guardarlas en su estado. |
| Athena | workgroup `lakehouse-<env>` | Consultas sobre las capas, sobre todo `fact_ventas` y `fact_pagos`. |
| CloudWatch | logs, métricas `Lakehouse` y `Glue`, tablero `lakehouse-<env>` | Ver [monitoreo.md](monitoreo.md). |
| Budgets | `lakehouse-retail-<env>-monthly-budget` | Avisos por correo a 10 y 20 USD al mes. |
| VPC (apagada) | red de Glue | Solo para el *Test connection* de Glue. Está apagada (`enable_glue_vpc = false`) porque el NAT cuesta unos 32 USD/mes. |

## 3. Capas de datos

| Capa | Ruta | Formato | Cómo se escribe | Contenido |
|---|---|---|---|---|
| landing | `landing/neon/<tabla>/ingest_date=<D>/`<br/>`landing/lotes/lote=<L>/ingest_date=<D>/`<br/>`landing/catalogos/ingest_date=<D>/` | Parquet (Neon), CSV, JSON Lines, xlsx | Solo se agrega. Cada día va en su carpeta. | Los archivos tal como llegaron. |
| bronze | `bronze/` → `bronze_<env>.<origen>_<archivo>` | Iceberg, partición `_fecha_ingesta` | Reemplaza solo los días leídos | Todo como texto, con columnas de control. Una tabla por carpeta o archivo. |
| silver | `silver/` → `silver_<env>.<entidad>` | Iceberg; las ventas, por `anio`/`mes` | Se reconstruye completa en cada corrida | Una tabla por entidad del modelo OLTP: tipada, estandarizada, sin duplicados y cruzada con DIVIPOLA. Además, `rechazos` y `control_calidad`. |
| gold | `gold/` → `gold_<env>.<tabla>` | Iceberg; los hechos, por `anio`/`mes` | Se reconstruye completa en cada corrida | Modelo estrella con llaves sustitutas, agregados y `control_carga`. |
| dw | Neon, esquema `dw` | Postgres | Se reemplaza completo en una transacción | Dimensiones, `fact_metas` y agregados. Es lo que lee la API. |

Por ejemplo, los clientes llegan por dos caminos y terminan en una sola tabla:

```mermaid
flowchart LR
    a["landing/neon/cliente/…/part-*.parquet"] --> ba["bronze.neon_cliente"]
    b["landing/lotes/lote=lote_03/…/CLIENTES_SEP2026.csv<br/>; y Windows-1252"] --> bb["bronze.lotes_clientes_sep2026"]
    ba --> s["silver.cliente<br/>una fila por documento"]
    bb --> s
    s --> g["gold.dim_cliente<br/>sin datos personales"]
    g --> d["dw.dim_cliente"]
```

## 4. Orquestación

### 4.1 La máquina de estados

`lakehouse-pipeline-<env>` está escrita en JSONata
([definición](../orchestration/step-functions/definitions/lakehouse_pipeline.asl.json)). La entrada
`desde` permite empezar en cualquier paso:

```mermaid
flowchart TD
    start([Inicio]) --> run["RecordRunStarted<br/>DynamoDB: RUN#id / META"]
    run --> choice{"desde"}
    choice -->|sin desde| ingest
    choice -->|bronze| tb
    choice -->|silver| ts
    choice -->|gold| tg
    choice -->|serving| ls
    choice -->|otro valor| fail

    subgraph ingest["Ingest (en paralelo)"]
        direction LR
        id["ingest_drive<br/>Lambda"]
        en["extract_neon<br/>Glue"]
    end
    ingest --> tb["to_bronze"] --> ts["to_silver"] --> tg["to_gold"] --> ls["load_serving"]
    ls --> ok["RecordRunSucceeded"] --> done([Fin])

    ingest -. error .-> fail["RecordRunFailed<br/>tipo y causa del error"]
    tb -. error .-> fail
    ts -. error .-> fail
    tg -. error .-> fail
    ls -. error .-> fail
    fail --> failed([PipelineFailed])
```

- Cada job de Glue corre con `.sync`: Step Functions espera a que termine. Si falla, lo reintenta
  dos veces más.
- `ingest_drive`, `extract_neon` y `to_bronze` reciben la fecha de inicio de la ejecución como
  `ingest_date`. Así, una corrida que cruza la medianoche escribe y lee una sola carpeta de día.

### 4.2 Una corrida completa

```mermaid
sequenceDiagram
    autonumber
    participant SF as Step Functions
    participant DDB as DynamoDB
    participant ID as ingest_drive
    participant EN as extract_neon
    participant G as Glue (bronze → gold)
    participant LS as load_serving
    participant DW as Neon dw

    SF->>DDB: RUN#id META = RUNNING
    par Drive
        SF->>ID: run_id, ingest_date, lotes
        ID->>DDB: lee el cursor de Drive
        ID->>ID: copia a landing lo que cambió
        ID->>DDB: guarda el cursor nuevo
    and Neon
        SF->>EN: --ingest_date
        EN->>DDB: ¿ya se extrajo en esta corrida?
        EN->>EN: copia cada tabla de retail a landing
        EN->>DDB: TASK#GLUE#EXTRACT_NEON = SUCCEEDED
    end
    SF->>G: to_bronze (días de landing)
    SF->>G: to_silver (todo bronze)
    SF->>G: to_gold (todo silver)
    SF->>LS: load_serving
    LS->>DW: crea dw_carga, copia y valida
    LS->>DW: swap: dw_carga pasa a ser dw
    SF->>DDB: RUN#id META = SUCCEEDED
```

### 4.3 Qué guarda DynamoDB

| PK | SK | Qué es |
|---|---|---|
| `RUN#<ejecución>` | `META` | Una corrida: estado, inicio, fin y, si falló, tipo y causa del error. |
| `RUN#<ejecución>` | `TASK#LAMBDA#INGEST_DRIVE`, `TASK#GLUE#EXTRACT_NEON` | Cada tarea de la ingesta. `extract_neon` la consulta para no extraer dos veces en la misma corrida. |
| `SOURCE#GOOGLE_DRIVE` | `STATE#RETAIL_FILES` | Cursor de cambios de Drive y lotes ya sincronizados. |

### 4.4 Entradas de una ejecución

| Entrada | Qué hace |
|---|---|
| `{}` | Corrida completa: ingesta, bronze del día, silver, gold y dw. |
| `{"desde": "bronze" \| "silver" \| "gold" \| "serving"}` | Empieza en ese paso, sin ingerir. |
| `{"desde": "bronze", "reprocesar_desde": "2026-12-02"}` | Bronze vuelve a cargar todos los días de landing desde esa fecha. |
| `{"lotes": ["lote_01"]}` | Reemplaza la lista de lotes por defecto. Cada lote debe existir en Drive. |
| `{"full_refresh": true}` | Copia de nuevo los lotes y catálogos completos, sin mover el cursor. |

Más detalle en [operacion_lotes.md](operacion_lotes.md#entradas-de-la-ejecución).

## 5. Los jobs, uno por uno

### 5.1 `ingest_drive` (Lambda): Drive → landing

```mermaid
flowchart TD
    a["Lee el cursor de Drive en DynamoDB"] --> b{"¿Hay cursor?"}
    b -->|no, primera vez| c["Copia todo y toma el cursor actual"]
    b -->|sí| d["Pide a Drive los cambios desde el cursor"]
    d --> e["Se queda con los archivos de la carpeta de catálogos<br/>y de los lotes pedidos"]
    c --> f
    e --> f["Copia cada archivo a S3, en streaming<br/>landing/…/ingest_date=D/archivo"]
    f --> g["Guarda el cursor nuevo<br/>solo si todas las copias salieron bien"]
```

- Un lote por defecto que todavía no existe en Drive se omite y se informa en `skipped_lotes`. Así
  pasó con `lote_03` hasta el día en que se subió.
- Los archivos nativos de Google (Docs, Sheets) no se copian: no tienen un binario que descargar.
- El cursor es uno solo para todas las carpetas. Por eso cada corrida revisa todos los lotes, y no
  solo el que cambió.

### 5.2 `xlsx_to_csv` (Lambda): un CSV por hoja

Se dispara con cada `.xlsx` nuevo en `landing/` y deja al lado un CSV por hoja
(`<archivo>__<hoja>.csv`, o `<archivo>.csv` si hay una sola). El `.xlsx` original se queda en
landing. Bronze espera a que exista el CSV: si un `.xlsx` no tiene su CSV todavía, falla y Step
Functions reintenta.

### 5.3 `extract_neon` (Glue): Neon → landing

Copia completa de cada tabla del esquema `retail`, por JDBC con TLS. Lee las credenciales de la
conexión de Glue y de su secreto, y nunca las recibe como argumento.

```sql
-- Por cada tabla de retail (la lista sale de information_schema.tables):
SELECT * FROM retail.factura;
-- → s3://bucket-lakehouse/landing/neon/factura/ingest_date=2026-12-09/part-*.parquet
--   (sobrescribe la carpeta de ese día: reintentar el mismo día no duplica)
```

Si alguna tabla falla, sigue con las demás. Al final falla con la lista de tablas y la causa de
cada una.

### 5.4 `to_bronze` (Glue): landing → bronze

Una tabla de bronze por carpeta de Neon o por nombre de archivo. Así, un lote nuevo crea su tabla
solo, sin cambiar código. Todo queda como texto: el tipado es trabajo de silver.

```sql
-- Equivalente para un archivo de lote (Spark SQL, sobrescritura dinámica de particiones)
INSERT OVERWRITE bronze_dev.lotes_clientes_sep2026 PARTITION (_fecha_ingesta)
SELECT
    c.*,                                                   -- columnas del CSV, en minúsculas y como texto
    'lotes'                                  AS _origen,
    's3://…/lote=lote_03/ingest_date=2026-12-09/CLIENTES_SEP2026.csv' AS _fuente,
    'lote_03'                                AS _lote,
    DATE '2026-12-09'                        AS _fecha_ingesta,
    sha2(to_json(struct(c.*)), 256)          AS _hash_registro   -- columnas ordenadas por nombre
FROM csv.`s3://…/CLIENTES_SEP2026.csv` AS c;               -- separador y codificación detectados
```

| Detalle | Cómo lo resuelve |
|---|---|
| Separador | El que más aparece en el encabezado: `;` o `,`. |
| Codificación | Si el archivo completo es UTF-8 válido, UTF-8. Si no, Windows-1252: Spark 4 lo lee como ISO-8859-1 y después corrige los 27 caracteres en que difieren (€, comillas tipográficas…). |
| Columnas en otro orden entre lotes | Se unen por nombre (`unionByName`), no por posición. |
| Columna nueva | Se agrega a la tabla (`mergeSchema`). |
| Reproceso | Solo se reemplazan los días leídos. Con `reprocesar_desde`, todos desde esa fecha. |

### 5.5 `to_silver` (Glue): bronze → silver

Cada entidad junta **todas** las tablas de bronze que la traen. Por ejemplo, `factura` sale de
`neon_factura`, `lotes_facturas` (lote_01), `lotes_ventas` (lote_02) y `lotes_ventas_sep2026`
(lote_03). Después aplica las reglas de calidad en este orden:

```mermaid
flowchart LR
    u["Unión de las fuentes<br/>Neon: solo el último día<br/>lotes: todos los días"] --> t["Nombres al estándar de Neon<br/>y tipos: números, fechas, horas,<br/>banderas en cualquier formato"]
    t --> r{"¿Llave nula, valor que no se pudo tipar<br/>o línea sin factura?"}
    r -->|sí| rej[("silver.rechazos<br/>motivo + registro crudo")]
    r -->|no| dup{"¿Copia exacta<br/>de otro registro?"}
    dup -->|sí| x1["se descarta: queda<br/>la primera que llegó"]
    dup -->|no| ver{"¿Otra versión<br/>de la misma llave?"}
    ver -->|más vieja| x2["se descarta"]
    ver -->|la más reciente| ok[("silver.entidad")]
```

Equivalente para `factura`:

```sql
CREATE OR REPLACE TABLE silver_dev.factura USING iceberg PARTITIONED BY (anio, mes) AS
WITH fuentes AS (                                         -- mismas columnas, nombres de Neon
    SELECT * FROM bronze_dev.neon_factura
     WHERE _fecha_ingesta = (SELECT max(_fecha_ingesta) FROM bronze_dev.neon_factura)  -- Neon es una foto completa
    UNION ALL BY NAME SELECT * FROM bronze_dev.lotes_facturas                          -- los lotes son incrementales
    UNION ALL BY NAME SELECT * FROM bronze_dev.lotes_ventas
    UNION ALL BY NAME SELECT * FROM bronze_dev.lotes_ventas_sep2026
),
tipada AS (
    SELECT cod_tienda, prefijo, numero,
           to_timestamp(fecha_hora_texto)                           AS fecha_hora,     -- acepta varios formatos
           CAST(replace(total_texto, ',', '.') AS DECIMAL(14,2))    AS total,          -- 88360,00 → 88360.00
           CASE upper(estado) WHEN 'ANULADA' THEN 'A' WHEN 'EMITIDA' THEN 'E' ELSE upper(estado) END AS estado,
           NULLIF(cliente_num_doc, '222222222222')                  AS cliente_num_doc, -- consumidor final
           updated_at, _origen, _fuente, _lote, _fecha_ingesta
           /* , … el resto de columnas, y la lista de valores que no se pudieron tipar (_errores) */
      FROM fuentes
),
marcada AS (
    SELECT *,
           CASE WHEN size(_errores) > 0 THEN 'tipo_invalido'
                WHEN cod_tienda IS NULL OR prefijo IS NULL OR numero IS NULL THEN 'nulo' END AS _motivo,
           row_number() OVER (PARTITION BY sha2(to_json(struct(*)), 256)            -- copia exacta
                              ORDER BY _fecha_ingesta, _lote NULLS FIRST)         AS n_copia
      FROM tipada
),
versionada AS (
    SELECT *,
           row_number() OVER (PARTITION BY cod_tienda, prefijo, numero              -- la versión más reciente gana
                              ORDER BY updated_at DESC NULLS LAST, _fecha_ingesta DESC,
                                       _lote DESC NULLS LAST, _fuente DESC)       AS n_version
      FROM marcada
     WHERE _motivo IS NULL AND n_copia = 1
)
SELECT *,
       estado = 'A'                                                    AS es_anulada,
       cliente_num_doc IS NULL                                         AS es_consumidor_final,
       to_date(from_utc_timestamp(fecha_hora, 'America/Bogota'))       AS fecha,   -- día y hora de Colombia
       hour(from_utc_timestamp(fecha_hora, 'America/Bogota'))          AS hora,
       year(fecha)  AS anio,
       month(fecha) AS mes
  FROM versionada
 WHERE n_version = 1;

-- Lo que no pasó la regla 1 queda en silver_dev.rechazos (tabla, motivo, registro crudo)
-- y los conteos de cada entidad se agregan a silver_dev.control_calidad.
```

Otras reglas por entidad:

| Entidad | Regla |
|---|---|
| `detalle_factura`, `pago_factura` | Una línea o un pago cuya factura no está en silver se rechaza con `factura_inexistente`. |
| `tienda`, `cliente` | `LEFT JOIN divipola USING (cod_municipio_dane)` agrega municipio y departamento; a tienda, también región. |
| `cliente` | `cliente_hash = sha2(tipo_documento \|\| '\|' \|\| numero_documento, 256)`. Gold usa este hash en lugar del documento. |
| `festivo` | La llave es `(fecha, nombre)`: dos festivos pueden caer el mismo día. |

### 5.6 `to_gold` (Glue): silver → gold

Construye el modelo estrella y lo reescribe completo en cada corrida (SCD tipo 1).

**Dimensiones.** Llave sustituta numerada en el orden de la llave natural, más un miembro
`-1 DESCONOCIDO`, para que ningún hecho pierda su fila en un join:

```sql
CREATE OR REPLACE TABLE gold_dev.dim_tienda AS
SELECT -1 AS tienda_sk, 'DESCONOCIDO' AS cod_tienda, 'DESCONOCIDO' AS nombre /* , … */
UNION ALL
SELECT row_number() OVER (ORDER BY t.cod_tienda)        AS tienda_sk,
       t.cod_tienda, t.nombre, t.formato, t.estado,
       coalesce(z.nombre, 'SIN ZONA')                   AS zona,
       coalesce(z.gerente_zona, 'SIN ASIGNAR')          AS gerente_zona,
       c.num_cajas,
       coalesce(t.municipio, 'DESCONOCIDO')             AS municipio,     -- ya cruzado en silver
       coalesce(t.departamento, 'DESCONOCIDO')          AS departamento
       /* , … */
  FROM silver_dev.tienda t
  LEFT JOIN silver_dev.zona_comercial z USING (cod_zona)
  LEFT JOIN (SELECT cod_tienda, count(*) AS num_cajas
               FROM silver_dev.caja WHERE coalesce(activa, true) GROUP BY cod_tienda) c USING (cod_tienda);
```

| Dimensión | Cómo se arma |
|---|---|
| `dim_fecha` | Se genera: todos los días de los años con ventas o metas (`sequence(fecha_ini, fecha_fin)`), con el festivo del día. `fecha_sk = aaaammdd`. |
| `dim_hora` | Las 24 horas, con franja: madrugada, mañana, tarde, noche. |
| `dim_producto` | Producto + subcategoría (nivel 2) + categoría (nivel 1) + marca. |
| `dim_cliente` | Sin documento: solo `cliente_hash`, rango de edad, género y municipio. `-1` = consumidor final y `-2` = documento que no está en cliente. |
| `dim_tienda_horario` | El horario vigente hoy por tienda y día de la semana. |
| `dim_canal`, `dim_medio_pago` | El catálogo con su `-1`. |

**Hechos.** Cada línea toma el contexto de su factura y busca sus llaves por código natural:

```sql
CREATE OR REPLACE TABLE gold_dev.fact_ventas PARTITIONED BY (anio, mes) AS
SELECT CAST(date_format(f.fecha, 'yyyyMMdd') AS INT)       AS fecha_sk,
       f.hora                                              AS hora_sk,
       coalesce(t.tienda_sk, -1)                           AS tienda_sk,
       coalesce(p.producto_sk, -1)                         AS producto_sk,
       CASE WHEN f.es_consumidor_final THEN -1
            ELSE coalesce(cl.cliente_sk, -2) END           AS cliente_sk,
       coalesce(ca.canal_sk, -1)                           AS canal_sk,
       concat_ws('-', d.cod_tienda, d.prefijo, d.numero)   AS factura_id,
       d.linea,
       d.cantidad,
       d.cantidad * d.precio_unitario                      AS valor_bruto,   -- el precio ya incluye IVA
       coalesce(d.descuento_linea, 0)                      AS descuento,
       coalesce(d.iva_linea, 0)                            AS iva,
       d.total_linea                                       AS valor_neto,    -- bruto − descuento
       f.es_anulada, f.anio, f.mes
  FROM silver_dev.detalle_factura d
  JOIN silver_dev.factura f       USING (cod_tienda, prefijo, numero)
  LEFT JOIN gold_dev.dim_tienda t   ON t.cod_tienda = f.cod_tienda AND t.tienda_sk > 0
  LEFT JOIN gold_dev.dim_producto p ON p.sku = d.sku AND p.producto_sk > 0
  LEFT JOIN gold_dev.dim_canal ca   ON ca.cod_canal = f.cod_canal AND ca.canal_sk > 0
  LEFT JOIN gold_dev.dim_cliente cl
         ON cl.cliente_hash = sha2(concat_ws('|', f.cliente_tipo_doc, f.cliente_num_doc), 256);
```

`fact_pagos` sigue la misma lógica con `pago_factura` y `dim_medio_pago`. `fact_metas` es tienda ×
mes, con `fecha_sk` igual al día 1 del mes.

**Agregados para la API.** Dejan fuera las facturas anuladas, y los pagos usan la misma regla, así
que la mezcla de pagos suma la venta neta:

```sql
CREATE OR REPLACE TABLE gold_dev.agg_ventas_dia AS
SELECT fecha_sk, tienda_sk, canal_sk,
       sum(valor_neto)            AS venta_neta,
       count(DISTINCT factura_id) AS num_facturas,
       sum(cantidad)              AS unidades
  FROM gold_dev.fact_ventas
 WHERE NOT es_anulada
 GROUP BY fecha_sk, tienda_sk, canal_sk;

-- agg_ventas_hora:      GROUP BY fecha_sk, hora_sk, tienda_sk
-- agg_ventas_categoria: JOIN dim_producto, GROUP BY fecha_sk, tienda_sk, canal_sk, categoria
-- agg_ventas_marca:     JOIN dim_producto, GROUP BY fecha_sk, tienda_sk, canal_sk, marca, es_marca_propia
-- agg_pagos_dia:        sum(valor) FROM fact_pagos WHERE NOT es_anulada GROUP BY fecha_sk, tienda_sk, medio_pago_sk
```

Los conteos de cada tabla, y los hechos que no encontraron su dimensión, se agregan a
`gold_<env>.control_carga`.

### 5.7 `load_serving` (Glue): gold → Neon dw

Copia a Postgres lo que lee la API: todas las dimensiones, `fact_metas` y los agregados. La API
nunca ve un `dw` a medias:

```mermaid
sequenceDiagram
    participant LS as load_serving
    participant PG as Neon (Postgres)
    participant API as api_kpis
    LS->>PG: DROP + CREATE SCHEMA dw_carga, CREATE TABLE …
    LS->>PG: INSERT de cada tabla de gold (JDBC) y conteo contra gold
    LS->>PG: ALTER TABLE … ADD PRIMARY KEY / FOREIGN KEY
    Note over LS,PG: si una llave falla: DROP dw_carga, el dw anterior queda intacto
    API->>PG: SELECT … FROM dw.agg_ventas_dia (sigue leyendo el dw anterior)
    LS->>PG: BEGIN → DROP SCHEMA dw → RENAME dw_carga TO dw → GRANT → COMMIT
    API->>PG: SELECT … (espera el COMMIT y ve el dw nuevo)
```

```sql
-- 1. Copia nueva, sin restricciones, para que los INSERT sean rápidos
DROP SCHEMA IF EXISTS dw_carga CASCADE;
CREATE SCHEMA dw_carga;
CREATE TABLE dw_carga.dim_tienda (tienda_sk INTEGER NOT NULL, cod_tienda VARCHAR(20) NOT NULL, /* … */);
-- … una tabla por cada una del contrato, con sus tipos (SMALLINT, TIME, NUMERIC(p,s))

-- 2. Spark hace INSERT de cada tabla de gold y compara las filas con las leídas de gold

-- 3. Llaves: un duplicado o un agregado sin su dimensión falla aquí
ALTER TABLE dw_carga.dim_tienda ADD PRIMARY KEY (tienda_sk);
ALTER TABLE dw_carga.agg_ventas_dia
  ADD FOREIGN KEY (tienda_sk) REFERENCES dw_carga.dim_tienda (tienda_sk);

-- 4. Swap atómico
BEGIN;
DROP SCHEMA IF EXISTS dw CASCADE;
ALTER SCHEMA dw_carga RENAME TO dw;
GRANT USAGE ON SCHEMA dw TO api_lectura;
GRANT SELECT ON ALL TABLES IN SCHEMA dw TO api_lectura;
COMMIT;
```

`fact_ventas` y `fact_pagos` no van al dw: no cabrían en el plan de Neon y la API solo necesita los
agregados.

## 6. Modelo dimensional

El de gold, y el del dw sin los dos hechos grandes. Columnas completas en
[contrato_datos.md](contrato_datos.md):

```mermaid
erDiagram
    dim_fecha ||--o{ fact_ventas : fecha_sk
    dim_hora ||--o{ fact_ventas : hora_sk
    dim_tienda ||--o{ fact_ventas : tienda_sk
    dim_producto ||--o{ fact_ventas : producto_sk
    dim_cliente ||--o{ fact_ventas : cliente_sk
    dim_canal ||--o{ fact_ventas : canal_sk
    dim_fecha ||--o{ fact_pagos : fecha_sk
    dim_tienda ||--o{ fact_pagos : tienda_sk
    dim_medio_pago ||--o{ fact_pagos : medio_pago_sk
    dim_fecha ||--o{ fact_metas : fecha_sk
    dim_tienda ||--o{ fact_metas : tienda_sk
    dim_tienda ||--o{ dim_tienda_horario : tienda_sk

    fact_ventas {
        int fecha_sk FK
        int hora_sk FK
        int tienda_sk FK
        int producto_sk FK
        int cliente_sk FK
        int canal_sk FK
        string factura_id
        int linea
        decimal cantidad
        decimal valor_bruto
        decimal descuento
        decimal iva
        decimal valor_neto
        boolean es_anulada
    }
    fact_pagos {
        int fecha_sk FK
        int tienda_sk FK
        int medio_pago_sk FK
        string factura_id
        int secuencia
        decimal valor
        int cuotas
        boolean es_anulada
    }
    fact_metas {
        int fecha_sk FK
        int tienda_sk FK
        decimal meta_venta
    }
    dim_fecha {
        int fecha_sk PK
        date fecha
        boolean es_festivo
    }
    dim_hora {
        int hora_sk PK
        string franja
    }
    dim_tienda {
        int tienda_sk PK
        string cod_tienda
        string formato
        string zona
        string departamento
    }
    dim_tienda_horario {
        int tienda_sk FK
        int dia_semana
        string hora_apertura
        string hora_cierre
    }
    dim_producto {
        int producto_sk PK
        string sku
        string categoria
        string marca
    }
    dim_cliente {
        int cliente_sk PK
        string cliente_hash
        string rango_edad
    }
    dim_canal {
        int canal_sk PK
        string cod_canal
    }
    dim_medio_pago {
        int medio_pago_sk PK
        string cod_medio_pago
    }
```

Los agregados (`agg_ventas_dia`, `agg_ventas_hora`, `agg_ventas_categoria`, `agg_ventas_marca`,
`agg_pagos_dia`) usan las mismas llaves `fecha_sk`, `tienda_sk`, `canal_sk`, `hora_sk` y
`medio_pago_sk`.

Las llaves sustitutas se renumeran en cada corrida. Por eso la API filtra siempre por código
natural (`cod_tienda`, `cod_canal`…) y nunca guarda un `_sk`.

## 7. API y tablero

```mermaid
sequenceDiagram
    participant U as Navegador (tablero en Vercel)
    participant GW as API Gateway (HTTP API)
    participant L as api_kpis (Lambda)
    participant SM as Secrets Manager
    participant DW as Neon dw (rol api_lectura)
    U->>GW: GET /kpis/ventas?desde=…&hasta=…&zona=…
    Note over GW: CORS: solo los orígenes del tablero<br/>throttling: 10 rps, ráfaga 20
    GW->>L: evento
    alt primera petición de esta Lambda
        L->>SM: neon-dw-api
        L->>DW: conexión TLS, certificado verificado
    end
    L->>DW: SELECT parametrizado sobre agregados y dimensiones
    DW-->>L: filas
    L-->>GW: 200 JSON (o 400 por parámetros, 500 sin detalles)
    GW-->>U: respuesta
```

| Endpoint | Lee |
|---|---|
| `GET /health` | Nada: responde que la API está viva. |
| `GET /kpis/ventas` | `agg_ventas_dia` y `fact_metas` |
| `GET /kpis/tiendas` | `agg_ventas_dia`, `fact_metas`, `dim_tienda`, `dim_tienda_horario` |
| `GET /kpis/territorio` | `agg_ventas_dia` × `dim_tienda` (municipio, departamento) |
| `GET /kpis/canales-pagos` | `agg_ventas_dia` por canal y `agg_pagos_dia` por medio de pago |
| `GET /kpis/horas-pico` | `agg_ventas_hora` × `dim_fecha` (día de la semana, festivos) |
| `GET /kpis/productos` | `agg_ventas_categoria` y `agg_ventas_marca` |

Ejemplo de lo que responde `/kpis/ventas`, simplificado:

```sql
SELECT f.fecha, sum(a.venta_neta) AS venta, sum(a.num_facturas) AS facturas, sum(a.unidades) AS unidades
  FROM dw.agg_ventas_dia a
  JOIN dw.dim_fecha f USING (fecha_sk)
 WHERE a.fecha_sk BETWEEN :desde AND :hasta
   AND a.tienda_sk IN (SELECT tienda_sk FROM dw.dim_tienda WHERE zona = :zona)        -- filtros por código o nombre,
   AND a.canal_sk  IN (SELECT canal_sk  FROM dw.dim_canal  WHERE cod_canal = :canal)  -- nunca por _sk
 GROUP BY f.fecha
 ORDER BY f.fecha;
```

Parámetros, respuestas y la trazabilidad de cada campo:
[openapi.yaml](openapi.yaml) y [contrato_datos.md § 6](contrato_datos.md#6-trazabilidad-campo-de-la-api--tabla-del-dw).

## 8. Ambientes y despliegue

```mermaid
flowchart LR
    pr["Pull request<br/>a dev o main"] --> plan["terraform-plan<br/>validate + plan"]
    dev_branch["push a dev"] --> apply_dev["terraform-apply<br/>environment dev"]
    main_branch["push a main<br/>(PR dev → main)"] --> apply_prod["terraform-apply<br/>environment prod"]
    apply_dev --> aws_dev["AWS: recursos _dev / -dev"]
    apply_prod --> aws_prod["AWS: recursos _prod / -prod"]
    aws_dev --> neon_dev[("Neon proyecto 2<br/>rama dev")]
    aws_prod --> neon_main[("Neon proyecto 3<br/>dw de prod")]
```

Cada apply:
1. Entra a AWS por OIDC, sin llaves guardadas en GitHub.
2. Empaqueta los Lambdas y los jobs (`scripts/package.sh`).
3. Corre `terraform apply` con el `.tfvars` del ambiente.
4. Sube los scripts de Glue a `bucket-scripts`.

Los secretos de Neon y de GCP salen de los *environments* de GitHub (`dev`, `prod`). Terraform los
escribe en Secrets Manager como valores de escritura única: no quedan en el estado de Terraform y
solo se vuelven a enviar cuando sube `secret_string_wo_version`.

El estado de Terraform vive en `lakehouse-retail-tfstate-<cuenta>`, creado por
`infrastructure/bootstrap`.

## 9. Seguridad

```mermaid
flowchart LR
    gh["GitHub environments<br/>NEON_DB_CREDENTIALS<br/>NEON_DW_CREDENTIALS<br/>NEON_DW_API_CREDENTIALS<br/>GCP_SERVICE_ACCOUNT_KEY"] -->|apply, escritura única| sm["Secrets Manager"]
    sm -->|neon-db| ext["extract_neon"]
    sm -->|neon-dw, rol dueño| ls["load_serving"]
    sm -->|neon-dw-api, solo lectura| api["api_kpis"]
    sm -->|gcp-service-account| ing["ingest_drive"]
```

- **Mínimo privilegio.** Cada servicio tiene su rol de IAM y solo puede leer su propio secreto. La
  API usa `api_lectura`: sesión de solo lectura y 10 s como máximo por consulta.
- **TLS en todas las conexiones a Neon.** Los jobs exigen `sslmode=require`, y la Lambda además
  verifica el certificado.
- **Sin datos personales en gold ni en el dw.** El documento del cliente solo existe como
  `cliente_hash`.
- **Buckets privados.** S3 bloquea el acceso público, y el bloqueo está fijado en el código.
- **API acotada.** CORS sin `*`, throttling, solo `GET`, y errores 500 sin detalles internos.
- **Credenciales fuera del repositorio.** Cambiarlas: [neon_dw.md § Cambiar las contraseñas](neon_dw.md#cambiar-las-contraseñas).

## 10. Observabilidad y costos

```mermaid
flowchart LR
    jobs["Jobs de Glue"] -->|DuracionSegundos, Filas*| m1["Métricas Lakehouse"]
    jobs -->|observabilidad de Glue| m2["Métricas Glue"]
    jobs -->|stdout| l1["/aws-glue/jobs/output"]
    api["API Gateway + Lambda"] --> m3["Métricas AWS/ApiGateway, AWS/Lambda"]
    m1 --> dash["Tablero lakehouse-env"]
    m2 --> dash
    m3 --> dash
    l1 --> dash
    sf["Step Functions"] --> ddb[("DynamoDB: estado de corridas")]
    bud["Budgets"] -->|10 y 20 USD| mail["Correo"]
```

- Detalle del tablero: [monitoreo.md](monitoreo.md).
- Cuando una tabla falla, el error final de bronze y de `extract_neon` dice cuál y por qué. Lo
  muestran Step Functions y DynamoDB.
- **Costos.** Glue cobra por DPU-hora: cada job usa 2 workers G.1X y se corta a los 30 minutos.
  Lambda, API Gateway, DynamoDB (bajo demanda) y Step Functions cobran por uso. Neon está en el
  plan gratuito. La red de Glue con NAT queda apagada salvo para demostraciones.

## 11. Decisiones de diseño

| Decisión | Por qué | Alternativa descartada |
|---|---|---|
| Landing inmutable y separado por día | Se puede reconstruir bronze de cualquier día, y un archivo corregido en Drive llega al lado del anterior, sin pisarlo | Sobrescribir landing: se pierde la historia |
| Iceberg en bronze, silver y gold | Escrituras atómicas, cambios de esquema y reemplazo de particiones sin duplicar | Parquet suelto: un reintento a medias deja datos repetidos |
| Silver y gold se reconstruyen completos | Una regla nueva o una anulación tardía se aplica a toda la historia, y un reintento da el mismo resultado | Incremental con *merge*: más barato a gran escala, pero más frágil; con este volumen no hace falta |
| SCD tipo 1 | El tablero muestra el estado actual de tiendas y productos. Las versiones viejas siguen en landing | SCD tipo 2: más tablas y joins por fecha, sin una pregunta del negocio que los pida |
| Hechos grandes en gold y agregados en Neon | El plan gratuito de Neon no tiene espacio para las líneas de venta, y la API solo consulta agregados | Todo en Neon: no cabe |
| Swap de esquema en `load_serving` | La API nunca ve tablas vacías ni a medias, y una carga mala deja el dw anterior | `TRUNCATE` + `INSERT`: la API vería tablas vacías durante la carga |
| Glue lee Neon por la API de conexiones, sin VPC | Evita un NAT de unos 32 USD/mes | Conexión de Glue adjunta: exige VPC y NAT |
| Step Functions reintenta, y no Glue | Una tarea `.sync` solo sigue la primera corrida de Glue | Reintentos de Glue: Step Functions no los vería |
| Dev y prod en ramas distintas de Neon | Una carga de dev no toca los datos de prod, y cada rama tiene contraseñas propias | Una sola base para los dos ambientes |
