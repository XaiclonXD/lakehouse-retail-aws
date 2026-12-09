# Neon dw (proyecto 2)

El esquema `dw` vive en un proyecto de Neon aparte del OLTP (proyecto 1). Lo llena el job
`load_serving` después de cada `to_gold`, y la API (`api_kpis`) solo lo lee. Tiene todas las
dimensiones, `fact_metas` y los agregados de [contrato_datos.md](contrato_datos.md).
`fact_ventas` y `fact_pagos` se quedan en gold y se consultan con Athena, porque no caben en Neon.
En qué se aparta del modelo estrella del PDF, y por qué: [contrato_datos.md § 1.1](contrato_datos.md#11-diferencias-con-el-modelo-estrella-del-pdf).

## Puesta en marcha (una sola vez por ambiente)

1. **Crear el proyecto 2 en Neon**, en la región AWS US East 2 (Ohio), la misma de la cuenta. La
   base por defecto (`neondb`) sirve.
2. **Guardar sus credenciales en GitHub**: *Settings → Environments → dev* (y después *prod*) →
   secreto **`NEON_DW_CREDENTIALS`**, con el mismo formato que `NEON_DB_CREDENTIALS`:
   ```json
   {"host": "ep-xxxx.us-east-2.aws.neon.tech", "port": 5432, "dbname": "neondb",
    "username": "neondb_owner", "password": "..."}
   ```
   Es el rol dueño: `load_serving` crea y borra esquemas. El próximo `terraform apply` lo guarda en
   Secrets Manager (`lakehouse-retail/<env>/neon-dw`) y crea la conexión de Glue `neon_dw_<env>`.
   Mientras el secreto no exista, el apply igual pasa (avisa con un *warning*) y `load_serving`
   falla diciendo que falta.
3. **Crear el rol de solo lectura de la API**, en el SQL Editor de Neon del proyecto 2:
   ```sql
   -- Reemplazar el texto por una contraseña aleatoria de 30 o más caracteres; no copiarlo tal cual
   CREATE ROLE api_lectura LOGIN PASSWORD 'REEMPLAZAR_POR_CONTRASENA_ALEATORIA';
   GRANT CONNECT ON DATABASE neondb TO api_lectura;
   ALTER ROLE api_lectura SET default_transaction_read_only = on;  -- toda sesión, de solo lectura
   ALTER ROLE api_lectura SET statement_timeout = '10s';            -- ninguna consulta se queda colgada
   ```
   Los permisos sobre `dw` (`USAGE` y `SELECT`) los vuelve a dar cada carga. Si el rol no existe,
   la carga funciona igual y deja un aviso en el log.

   Sus credenciales van en el secreto **`NEON_DW_API_CREDENTIALS`** del environment (mismo formato
   JSON, con `"username": "api_lectura"`). El apply las guarda en Secrets Manager como
   `lakehouse-retail/<env>/neon-dw-api`, y solo el rol de la Lambda `api_kpis` puede leerlas.
4. **Correr la carga**: iniciar el pipeline con `{"desde": "serving"}` (o completo, con `{}`).

## Cambiar las contraseñas

Por ejemplo, si una contraseña quedó expuesta o antes de la sustentación. Se cambian las dos a la
vez con un script, sin que pasen por la pantalla ni por el portapapeles:

```bash
python3 scripts/rotar_credenciales_dw.py --env dev
```

1. El script pide el host del proyecto 2 y deja en un archivo temporal el SQL que cambia las
   contraseñas de `neondb_owner` y `api_lectura`.
2. Ese SQL se pega y se ejecuta en el SQL Editor de Neon.
3. El script prueba los dos roles (si hay Docker) y guarda `NEON_DW_CREDENTIALS` y
   `NEON_DW_API_CREDENTIALS` en el environment de GitHub. La API queda con el host `-pooler`.
4. Después hay que **subir `secret_string_wo_version`** de `neon_dw` (`main.tf`) y de `neon_dw_api`
   (`api.tf`) y desplegar. Sin ese cambio, el apply no vuelve a enviar los valores a Secrets Manager,
   y Glue y la API siguen con la contraseña anterior, que ya no sirve.

Entre el paso 2 y el despliegue, `load_serving` y la API fallan, así que conviene hacerlo cuando no
corra el pipeline.

## Cómo carga

1. Crea el esquema `dw_carga` desde cero con las tablas del contrato y sus tipos (`SMALLINT`,
   `TIME`, `VARCHAR(n)`, `NUMERIC(p,s)`).
2. Copia cada tabla de gold y compara las filas en Postgres con las filas leídas de gold.
3. Agrega llaves primarias y foráneas. Si hay una llave repetida o un agregado que apunta a una
   dimensión que no existe, la carga falla en este paso, borra `dw_carga` y deja el `dw` anterior
   intacto. El error dice qué restricción falló.
4. En una sola transacción borra `dw`, renombra `dw_carga` a `dw` y le da lectura a `api_lectura`.
   Las consultas de la API que llegan mientras tanto esperan el *commit*: nunca ven tablas vacías ni
   a medias.

`dw` es de `load_serving`: cualquier vista o tabla que se cree a mano ahí desaparece en la próxima
carga. Lo que la API necesite aparte va en otro esquema.

Todas las conexiones usan TLS (`sslmode=require`); el job se niega a conectar sin él.

## Espacio

Mientras corre hay dos copias (`dw` y `dw_carga`), así que el pico es el doble del tamaño del `dw`.
El log del job (`/aws-glue/jobs/output`) trae el tamaño de cada tabla y de la base. Con la muestra
del laboratorio (6 tiendas con ventas) el `dw` pesó 54 MB; las más grandes fueron `dim_cliente`
(19 MB) y `agg_ventas_marca` (15 MB). Con los datos completos hay que revisar ese log en la primera
carga: si se acerca al límite del plan, `agg_ventas_marca` es la primera candidata a reducir (por
ejemplo a grano mensual).

## Revisar una carga

En el SQL Editor de Neon:
```sql
SELECT relname AS tabla, n_live_tup AS filas, pg_size_pretty(pg_total_relation_size(relid)) AS tamano
FROM pg_stat_user_tables WHERE schemaname = 'dw' ORDER BY pg_total_relation_size(relid) DESC;

-- debe dar la misma venta neta que gold_dev.agg_ventas_dia en Athena
SELECT sum(venta_neta), sum(num_facturas) FROM dw.agg_ventas_dia;
```

## Cómo lo lee la API

La Lambda `api_kpis` (`src/lambdas/api_kpis/handler.py`) consulta el `dw` en cada petición:

- **Credenciales.** Lee el secreto `lakehouse-retail/<env>/neon-dw-api`, cuyo nombre recibe en la
  variable `DW_SECRET_ID`, al abrir la conexión, nunca antes. Se conecta con `api_lectura` por TLS y
  verifica el certificado de Neon. El driver es `pg8000`, escrito en Python puro.
- **Conexión.** La conexión se reutiliza mientras la Lambda está caliente. Si Neon la cerró, porque
  suspende el cómputo tras unos minutos sin uso, la consulta se reintenta una vez con una conexión
  nueva. Despertar el cómputo tarda unos segundos, y por eso la Lambda tiene 15 s de timeout.
  Cada consulta tiene un límite de 8 s.
- **Durante una carga.** Mientras `load_serving` reemplaza el `dw`, las consultas esperan el
  *commit* del swap y siguen respondiendo. En el laboratorio, 549 peticiones hechas durante una
  recarga completa respondieron todas 200, y la más lenta tardó 318 ms.
- **Consultas.** Son parametrizadas y solo leen agregados y dimensiones (detalle en
  [contrato_datos.md](contrato_datos.md), sección 6). Los filtros usan los códigos naturales y nunca
  una llave sustituta. Un fallo de la base devuelve el 500 del contrato, sin detalles; el detalle
  queda en el log de la Lambda.
- **Host del secreto.** Conviene usar el host con `-pooler` que da Neon en *Connect*, para que
  varias Lambdas en paralelo no agoten las conexiones.

**Probar la API contra un dw real.** Los tests de integración corren contra cualquier Postgres con
el `dw` cargado (por ejemplo, el del laboratorio cargado con `load_serving`). Verifican que todos los
endpoints sumen el mismo total y que los filtros cuadren entre endpoints:
```bash
DW_TEST_URL=postgresql://api_lectura:<contraseña>@127.0.0.1:55432/dw_test pytest tests/integration
```
Sin `DW_TEST_URL` se saltan.
