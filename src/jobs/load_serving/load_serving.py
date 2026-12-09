"""Glue job: gold -> Neon dw (project 2). Loads what the API reads: every dimension, fact_metas and the
aggregates. fact_ventas and fact_pagos stay in gold (Athena): they would not fit in Neon's storage.

The load never leaves the API with half a dw:
  1. Schema dw_carga is created from scratch with the tables of DW (types of docs/contrato_datos.md:
     SMALLINT, TIME, VARCHAR(n), NUMERIC(p,s)), without constraints so the inserts are fast.
  2. Spark appends each gold table into dw_carga over JDBC; the rows in Postgres are counted against
     the rows read from gold.
  3. Primary and foreign keys are added to dw_carga. A duplicated key or an aggregate that points to
     a missing dimension fails here, and the dw of the last good load stays as it was.
  4. One transaction drops dw and renames dw_carga to dw, then grants read access to the API's role.
     Queries that arrive meanwhile wait for the commit; they never see an empty or partial table.
While it runs the database holds two copies (dw and dw_carga): the sizes of each table are logged.

dw is owned by this job: anything else created in it (a view, a table) is dropped by the next load.

The JDBC URL and the user/password come from the Glue connection --dw_connection and its secret, as
in extract_neon; the connection URL has sslmode=require (TLS). --dw_reader_role is the read-only
role of the API (created once by hand, docs/neon_dw.md); if it does not exist yet the grant is skipped.

Job arguments: --gold_database  --dw_connection  [--dw_reader_role]
The Iceberg catalog (glue_catalog) is configured by --datalake-formats and --conf in Terraform, and
the Postgres driver comes from --extra-jars.
"""
import json
import logging
import re
import sys
import time

logger = logging.getLogger("load_serving")

SCHEMA = "dw"
STAGING = "dw_carga"

# Table -> columns (name, Postgres type, nullable), primary key, foreign keys (columns -> table).
# Dimensions first: the foreign keys of the others point to them.
DIM_FECHA = ("fecha_sk", "dim_fecha")
DIM_TIENDA = ("tienda_sk", "dim_tienda")
DW = {
    "dim_fecha": {
        "columns": [("fecha_sk", "INTEGER", False), ("fecha", "DATE", False), ("anio", "SMALLINT", False),
                    ("trimestre", "SMALLINT", False), ("mes", "SMALLINT", False),
                    ("nombre_mes", "VARCHAR(12)", False), ("semana_iso", "SMALLINT", False),
                    ("dia_semana", "SMALLINT", False), ("nombre_dia", "VARCHAR(12)", False),
                    ("es_fin_semana", "BOOLEAN", False), ("es_festivo", "BOOLEAN", False),
                    ("nombre_festivo", "VARCHAR(120)", True)],
        "pk": ["fecha_sk"],
    },
    "dim_hora": {
        "columns": [("hora_sk", "SMALLINT", False), ("hora_etiqueta", "CHAR(5)", False),
                    ("franja", "VARCHAR(10)", False)],
        "pk": ["hora_sk"],
    },
    "dim_tienda": {
        "columns": [("tienda_sk", "INTEGER", False), ("cod_tienda", "VARCHAR(20)", False),
                    ("nombre", "VARCHAR", False), ("formato", "VARCHAR", False), ("estado", "VARCHAR", False),
                    ("fecha_apertura", "DATE", True), ("fecha_cierre", "DATE", True),
                    ("area_venta_m2", "NUMERIC(8,2)", True), ("num_cajas", "SMALLINT", True),
                    ("cod_zona", "VARCHAR", False), ("zona", "VARCHAR", False), ("gerente_zona", "VARCHAR", False),
                    ("cod_municipio_dane", "VARCHAR(5)", False), ("municipio", "VARCHAR", False),
                    ("departamento", "VARCHAR", False), ("region", "VARCHAR", False),
                    ("latitud", "NUMERIC(9,6)", True), ("longitud", "NUMERIC(9,6)", True)],
        "pk": ["tienda_sk"],
    },
    "dim_tienda_horario": {
        "columns": [("tienda_sk", "INTEGER", False), ("dia_semana", "SMALLINT", False),
                    ("hora_apertura", "TIME", True), ("hora_cierre", "TIME", True), ("es_24h", "BOOLEAN", False)],
        "pk": ["tienda_sk", "dia_semana"],
        "fks": [DIM_TIENDA],
    },
    "dim_producto": {
        "columns": [("producto_sk", "INTEGER", False), ("sku", "VARCHAR(20)", False), ("ean13", "VARCHAR(20)", True),
                    ("descripcion", "VARCHAR", False), ("categoria", "VARCHAR(60)", False),
                    ("subcategoria", "VARCHAR(60)", False), ("marca", "VARCHAR", False),
                    ("es_marca_propia", "BOOLEAN", False), ("unidad_medida", "VARCHAR", False),
                    ("es_granel", "BOOLEAN", False), ("tarifa_iva", "NUMERIC(4,2)", False)],
        "pk": ["producto_sk"],
    },
    "dim_cliente": {
        "columns": [("cliente_sk", "INTEGER", False), ("cliente_hash", "VARCHAR(64)", False),
                    ("tipo_documento", "VARCHAR", False), ("tipo_persona", "VARCHAR", False),
                    ("genero", "VARCHAR", True), ("rango_edad", "VARCHAR", True), ("municipio", "VARCHAR", True),
                    ("departamento", "VARCHAR", True), ("autoriza_datos", "BOOLEAN", False)],
        "pk": ["cliente_sk"],
    },
    "dim_canal": {
        "columns": [("canal_sk", "SMALLINT", False), ("cod_canal", "VARCHAR(20)", False), ("nombre", "VARCHAR", False),
                    ("es_digital", "BOOLEAN", False)],
        "pk": ["canal_sk"],
    },
    "dim_medio_pago": {
        "columns": [("medio_pago_sk", "SMALLINT", False), ("cod_medio_pago", "VARCHAR(20)", False),
                    ("nombre", "VARCHAR", False), ("tipo", "VARCHAR(12)", False)],
        "pk": ["medio_pago_sk"],
    },
    "fact_metas": {
        "columns": [("fecha_sk", "INTEGER", False), ("tienda_sk", "INTEGER", False),
                    ("meta_venta", "NUMERIC(16,2)", False)],
        "pk": ["fecha_sk", "tienda_sk"],
        "fks": [DIM_FECHA, DIM_TIENDA],
    },
    "agg_ventas_dia": {
        "columns": [("fecha_sk", "INTEGER", False), ("tienda_sk", "INTEGER", False), ("canal_sk", "SMALLINT", False),
                    ("venta_neta", "NUMERIC(18,2)", False), ("num_facturas", "INTEGER", False),
                    ("unidades", "NUMERIC(14,3)", False)],
        "pk": ["fecha_sk", "tienda_sk", "canal_sk"],
        "fks": [DIM_FECHA, DIM_TIENDA, ("canal_sk", "dim_canal")],
    },
    "agg_ventas_hora": {
        "columns": [("fecha_sk", "INTEGER", False), ("hora_sk", "SMALLINT", False), ("tienda_sk", "INTEGER", False),
                    ("venta_neta", "NUMERIC(18,2)", False)],
        "pk": ["fecha_sk", "hora_sk", "tienda_sk"],
        "fks": [DIM_FECHA, ("hora_sk", "dim_hora"), DIM_TIENDA],
    },
    "agg_ventas_categoria": {
        "columns": [("fecha_sk", "INTEGER", False), ("tienda_sk", "INTEGER", False), ("canal_sk", "SMALLINT", False),
                    ("categoria", "VARCHAR(60)", False), ("venta_neta", "NUMERIC(18,2)", False),
                    ("unidades", "NUMERIC(14,3)", False)],
        "pk": ["fecha_sk", "tienda_sk", "canal_sk", "categoria"],
        "fks": [DIM_FECHA, DIM_TIENDA, ("canal_sk", "dim_canal")],
    },
    "agg_ventas_marca": {
        "columns": [("fecha_sk", "INTEGER", False), ("tienda_sk", "INTEGER", False), ("canal_sk", "SMALLINT", False),
                    ("marca", "VARCHAR", False), ("es_marca_propia", "BOOLEAN", False),
                    ("venta_neta", "NUMERIC(18,2)", False), ("unidades", "NUMERIC(14,3)", False)],
        "pk": ["fecha_sk", "tienda_sk", "canal_sk", "marca"],
        "fks": [DIM_FECHA, DIM_TIENDA, ("canal_sk", "dim_canal")],
    },
    "agg_pagos_dia": {
        "columns": [("fecha_sk", "INTEGER", False), ("tienda_sk", "INTEGER", False),
                    ("medio_pago_sk", "SMALLINT", False), ("valor", "NUMERIC(18,2)", False)],
        "pk": ["fecha_sk", "tienda_sk", "medio_pago_sk"],
        "fks": [DIM_FECHA, DIM_TIENDA, ("medio_pago_sk", "dim_medio_pago")],
    },
}

IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")


# --------------------------------------------------------------------------------- the SQL --

def ident(name):
    """Identifiers here are ours or a role name from a job argument: only plain lowercase names."""
    if not IDENT.match(name or ""):
        raise ValueError(f"not a plain identifier: {name!r}")
    return name


def create_staging():
    """Statements that leave an empty dw_carga with every table of DW, without constraints."""
    statements = [f"DROP SCHEMA IF EXISTS {STAGING} CASCADE", f"CREATE SCHEMA {STAGING}"]
    for table, spec in DW.items():
        columns = ", ".join(f"{name} {kind}{'' if nullable else ' NOT NULL'}"
                            for name, kind, nullable in spec["columns"])
        statements.append(f"CREATE TABLE {STAGING}.{table} ({columns})")
    return statements


def add_constraints():
    """Primary keys first (a foreign key needs the referenced key), then foreign keys."""
    pks = [f"ALTER TABLE {STAGING}.{t} ADD CONSTRAINT {t}_pk PRIMARY KEY ({', '.join(s['pk'])})"
           for t, s in DW.items()]
    fks = [f"ALTER TABLE {STAGING}.{t} ADD CONSTRAINT {t}_{column}_fk FOREIGN KEY ({column}) "
           f"REFERENCES {STAGING}.{ref} ({column})"
           for t, s in DW.items() for column, ref in s.get("fks", [])]
    return pks + fks


def swap(reader_role=None):
    """One transaction: the new dw replaces the old one, and the API's role can read it."""
    statements = [f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE", f"ALTER SCHEMA {STAGING} RENAME TO {SCHEMA}"]
    if reader_role:
        role = ident(reader_role)
        statements += [f"GRANT USAGE ON SCHEMA {SCHEMA} TO {role}",
                       f"GRANT SELECT ON ALL TABLES IN SCHEMA {SCHEMA} TO {role}"]
    return statements


def jdbc_url(url):
    """The connection URL plus what the bulk insert needs: TIME columns take the 'HH:mm:ss' text of
    gold (stringtype=unspecified lets Postgres cast it) and batches go as multi-row inserts."""
    if "sslmode=require" not in url:
        raise ValueError("the dw JDBC URL must have sslmode=require")
    return url + "&stringtype=unspecified&reWriteBatchedInserts=true"


# ------------------------------------------------------------------------------- Postgres --

class Postgres:
    """A JDBC connection through the driver already in the JVM (no Python driver in Glue)."""

    def __init__(self, spark, url, user, password):
        jvm = spark.sparkContext._gateway.jvm
        # The driver jar (--extra-jars, spark.jars.packages) is in Spark's class loader, which neither
        # Class.forName from py4j nor DriverManager look in: load it there and connect through it
        driver = jvm.org.apache.spark.util.Utils.classForName("org.postgresql.Driver", True, False).newInstance()
        props = jvm.java.util.Properties()
        props.setProperty("user", user)
        props.setProperty("password", password)
        self.conn = driver.connect(url, props)

    def execute(self, statements, transaction=False):
        self.conn.setAutoCommit(not transaction)
        stmt = self.conn.createStatement()
        try:
            for sql in statements:
                try:
                    stmt.execute(sql)
                except Exception as e:  # py4j hides Postgres' message inside the Java exception
                    java = getattr(e, "java_exception", None)
                    raise RuntimeError(f"{sql[:150]}: {java.getMessage() if java else e}") from None
            if transaction:
                self.conn.commit()
        except Exception:
            if transaction:
                self.conn.rollback()
            raise
        finally:
            stmt.close()
            self.conn.setAutoCommit(True)

    def query(self, sql):
        stmt = self.conn.createStatement()
        try:
            rs = stmt.executeQuery(sql)
            columns = rs.getMetaData().getColumnCount()
            rows = []
            while rs.next():
                rows.append(tuple(rs.getString(i + 1) for i in range(columns)))
            return rows
        finally:
            stmt.close()

    def close(self):
        self.conn.close()


# ------------------------------------------------------------------------------------- run --

def gold_frame(spark, gold_db, table):
    """The gold table with the columns of DW, in order. Types are left to Postgres (assignment casts:
    int -> smallint, text -> time)."""
    return spark.table(f"glue_catalog.{gold_db}.{table}").select(*[c for c, _, _ in DW[table]["columns"]])


def load(spark, gold_db, url, user, password, reader_role=None, partitions=4):
    """Rebuilds dw from gold. Returns ({table: rows}, MB of the database with both copies)."""
    url = jdbc_url(url)
    db = Postgres(spark, url, user, password)
    try:
        db.execute(create_staging())
        loaded = {}
        for table in DW:
            df = gold_frame(spark, gold_db, table)
            rows = df.count()
            (df.repartition(partitions).write.format("jdbc")
               .option("url", url).option("dbtable", f"{STAGING}.{table}")
               .option("user", user).option("password", password).option("driver", "org.postgresql.Driver")
               .option("batchsize", 10000).mode("append").save())
            in_db = int(db.query(f"SELECT count(*) FROM {STAGING}.{table}")[0][0])
            if in_db != rows:
                raise RuntimeError(f"{table}: {rows} rows in gold, {in_db} in {STAGING}")
            loaded[table] = rows
            logger.info("%s: %d filas", table, rows)

        db.execute(add_constraints())
        for table, size in db.query(
                "SELECT c.relname, pg_size_pretty(pg_total_relation_size(c.oid)) FROM pg_class c "
                f"JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = '{STAGING}' AND c.relkind = 'r' "
                "ORDER BY pg_total_relation_size(c.oid) DESC"):
            logger.info("tamaño %s: %s", table, size)
        size_mb = int(db.query("SELECT pg_database_size(current_database())")[0][0]) / 2 ** 20
        logger.info("base de datos: %.0f MB (dw y dw_carga)", size_mb)

        role = reader_role
        if role and not db.query(f"SELECT 1 FROM pg_roles WHERE rolname = '{ident(role)}'"):
            logger.warning("role %s does not exist: dw loaded without the read grant (docs/neon_dw.md)", role)
            role = None
        db.execute(swap(role), transaction=True)
        db.execute([f"ANALYZE {SCHEMA}.{t}" for t in DW])
        logger.info("dw reemplazado: %d tablas", len(loaded))
        return loaded, size_mb
    except Exception:
        # the dw of the last good load is untouched; free the space of the half-made copy
        try:
            db.execute([f"DROP SCHEMA IF EXISTS {STAGING} CASCADE"])
        except Exception:
            logger.exception("could not drop %s", STAGING)
        raise
    finally:
        db.close()



# ------------------------------------------------------------------------ CloudWatch metrics --

def publish_metrics(metrics):
    """Sends [(name, tabla or None, value, unit)] to CloudWatch, namespace Lakehouse, dimension Job =
    the Glue job name (to_silver_dev...), for the pipeline dashboard (infrastructure/terraform/
    dashboard.tf). A metric that does not get through must not fail the run: errors are only logged."""
    job = sys.argv[sys.argv.index("--JOB_NAME") + 1] if "--JOB_NAME" in sys.argv else logger.name
    data = [{"MetricName": name, "Value": float(value), "Unit": unit,
             "Dimensions": [{"Name": "Job", "Value": job}] + ([{"Name": "Tabla", "Value": tabla}] if tabla else [])}
            for name, tabla, value, unit in metrics]
    try:
        import boto3
        client = boto3.client("cloudwatch")
        for i in range(0, len(data), 500):
            client.put_metric_data(Namespace="Lakehouse", MetricData=data[i:i + 500])
    except Exception:
        logger.warning("could not publish %d metrics to CloudWatch", len(data), exc_info=True)


def main():
    import boto3
    from awsglue.context import GlueContext
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    # Glue does not configure Python logging; stdout lands in the job's output log group
    logging.basicConfig(level=logging.INFO, stream=sys.stdout, force=True,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = getResolvedOptions(sys.argv, ["JOB_NAME", "gold_database", "dw_connection"])
    reader = getResolvedOptions(sys.argv, ["dw_reader_role"])["dw_reader_role"] if "--dw_reader_role" in sys.argv else None

    connection = boto3.client("glue").get_connection(Name=args["dw_connection"], HidePassword=False)["Connection"]
    secret_id = connection["ConnectionProperties"]["SECRET_ID"]
    secret = json.loads(boto3.client("secretsmanager").get_secret_value(SecretId=secret_id)["SecretString"])
    if not {"username", "password"} <= secret.keys():
        raise RuntimeError(f"secret {secret_id} has no username/password: is the NEON_DW_CREDENTIALS secret set?")

    spark = GlueContext(SparkContext.getOrCreate()).spark_session
    loaded, size_mb = load(spark, args["gold_database"], connection["ConnectionProperties"]["JDBC_CONNECTION_URL"],
                           secret["username"], secret["password"], reader)
    publish_metrics([("FilasDw", table, rows, "Count") for table, rows in loaded.items()]
                    + [("TamanoBaseMB", None, size_mb, "Megabytes")])


if __name__ == "__main__":
    _started = time.monotonic()
    try:
        main()
    finally:  # also for a failed run: the dashboard shows how long it ran before failing
        publish_metrics([("DuracionSegundos", None, time.monotonic() - _started, "Seconds")])
