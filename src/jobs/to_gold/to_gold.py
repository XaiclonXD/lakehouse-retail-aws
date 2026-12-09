"""Glue job: silver -> gold as Iceberg. The star schema of the dashboard, with surrogate keys.

Facts (grain declared, partitioned by anio / mes of the sale, Colombian time):
    fact_ventas   one line of a factura          <- silver detalle_factura + factura
    fact_pagos    one payment of a factura       <- silver pago_factura + factura
    fact_metas    tienda x month (fecha_sk = day 1 of the month) <- silver meta_venta
Dimensions (SCD type 1: rebuilt on every run, desnormalized):
    dim_fecha           one day, generated: every day of the years with sales or goals, with the
                        holidays of festivo (two holidays on one day are joined with " / ")
    dim_hora            hour 0-23 (Colombian time) with its franja
    dim_tienda          tienda + zona_comercial + DIVIPOLA (already crossed in silver) + num_cajas
    dim_tienda_horario  tienda x dia_semana: the schedule in force on the run date
    dim_producto        producto + its subcategory (level 2 of categoria) and category (level 1)
                        + marca
    dim_cliente         cliente without personal data: the document only as cliente_hash
                        (SHA-256 of "tipo|numero", the same hash silver writes)
    dim_canal, dim_medio_pago
Aggregates for the API (sales of annulled facturas excluded; the same rule for payments, so the
payment mix adds up to venta_neta): agg_ventas_dia, agg_ventas_hora, agg_ventas_categoria,
agg_ventas_marca, agg_pagos_dia. load_serving copies dimensions, fact_metas and aggregates to Neon dw.

Measures of fact_ventas (precio_unitario already includes IVA in the OLTP):
    valor_bruto = cantidad x precio_unitario     descuento = descuento_linea (null -> 0)
    iva         = iva_linea (included)           valor_neto = total_linea = valor_bruto - descuento
Annulled facturas stay in the facts with es_anulada = true; only the aggregates leave them out.

Surrogate keys. fecha_sk is aaaammdd and hora_sk the hour: natural, stable. The others are numbered
in the order of the natural key (row_number); gold and dw are rebuilt together, so they always agree.
Every dimension has the member -1 (DESCONOCIDO) for a fact whose natural key is missing or not in
the dimension, so no fact loses its row in a join. dim_cliente: -1 = consumidor final,
-2 = a document that is not in cliente.

Types: Iceberg has no SMALLINT or TIME, so those columns are int and text 'HH:mm:ss'; load_serving
casts them to the dw types. Every table keeps the names of docs/contrato_datos.md.

Rows per table go to <gold>.control_carga (appended per run), for the per-layer counts in Athena,
with the facts whose dimension was not found.

Job arguments: --silver_database  --gold_database
The Iceberg catalog (glue_catalog) is configured by --datalake-formats and --conf in Terraform.
"""
import logging
import sys
import time
from datetime import datetime, timedelta, timezone

logger = logging.getLogger("to_gold")

TZ_OFFSET = timedelta(hours=-5)  # Colombia, UTC-5 all year
FACTURA_KEY = ["cod_tienda", "prefijo", "numero"]
DESCONOCIDO = -1
CONSUMIDOR_FINAL_SK = -1
CLIENTE_DESCONOCIDO_SK = -2

MESES = ["enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto", "septiembre",
         "octubre", "noviembre", "diciembre"]
DIAS = ["lunes", "martes", "miércoles", "jueves", "viernes", "sábado", "domingo"]  # 1 = lunes
FRANJAS = [(0, "madrugada"), (6, "mañana"), (12, "tarde"), (18, "noche")]  # (first hour, name)
RANGOS_EDAD = [(0, "menor de 18"), (18, "18-25"), (26, "26-35"), (36, "36-45"), (46, "46-55"),
               (56, "56-65"), (66, "66 o más")]  # (first age, name)

FACTS = {"fact_ventas", "fact_pagos"}  # partitioned by anio / mes


# --------------------------------------------------------------------------- pure functions --

def franja(hora):
    """Time band of an hour 0-23."""
    return [name for first, name in FRANJAS if hora >= first][-1]


def rango_edad(edad):
    """Age band of an age in years; None when the birth date is unknown."""
    if edad is None:
        return None
    return [name for first, name in RANGOS_EDAD if edad >= first][-1]


def fecha_sk(fecha):
    return fecha.year * 10000 + fecha.month * 100 + fecha.day


def today_colombia():
    return (datetime.now(timezone.utc) + TZ_OFFSET).date()


# ------------------------------------------------------------------------- Spark expressions --

def _bands(col, bands):
    """CASE over (first value, name) bands, the Spark twin of franja / rango_edad."""
    from pyspark.sql import functions as F
    expr = F.lit(None).cast("string")
    for first, name in bands:
        expr = F.when(col >= first, F.lit(name)).otherwise(expr)
    return expr


def _fecha_sk(col):
    from pyspark.sql import functions as F
    return (F.year(col) * 10000 + F.month(col) * 100 + F.dayofmonth(col)).cast("int")


def _cliente_hash(tipo, numero):
    """Same hash as silver's cliente.cliente_hash: SHA-256 of 'tipo|numero'."""
    from pyspark.sql import functions as F
    return F.sha2(F.concat_ws("|", tipo, numero), 256)


def with_surrogate(df, sk, natural_key, unknown):
    """Numbers df in natural-key order as <sk> (int, first column) and adds the unknown member(s):
    unknown = {sk value: {column: value}}, columns left out are null."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    keyed = df.withColumn(sk, F.row_number().over(Window.orderBy(*natural_key)).cast("int"))
    keyed = keyed.select(sk, *df.columns)
    spark = df.sparkSession
    for value, row in unknown.items():
        values = {sk: value, **row}
        member = spark.range(1).select(*[F.lit(values.get(f.name)).cast(f.dataType).alias(f.name)
                                         for f in keyed.schema.fields])
        keyed = member.unionByName(keyed)
    return keyed


# ------------------------------------------------------------------------------- dimensions --

def dim_fecha(spark, factura, meta_venta, festivo):
    """Every day of the years that have sales or goals."""
    from pyspark.sql import functions as F

    bounds = (factura.select(F.min("fecha").alias("a"), F.max("fecha").alias("b"))
              .unionByName(meta_venta.select(F.min(F.make_date("anio", "mes", F.lit(1))).alias("a"),
                                             F.max(F.make_date("anio", "mes", F.lit(1))).alias("b")))
              .agg(F.min("a").alias("a"), F.max("b").alias("b")).first())
    today = today_colombia()
    first = bounds["a"] or today
    last = bounds["b"] or today
    days = spark.sql(f"SELECT explode(sequence(DATE'{first.year}-01-01', DATE'{last.year}-12-31', "
                     f"INTERVAL 1 DAY)) AS fecha")

    holidays = festivo.groupBy("fecha").agg(
        F.concat_ws(" / ", F.array_sort(F.collect_set("nombre"))).alias("nombre_festivo"))
    dia = ((F.dayofweek("fecha") + 5) % 7 + 1)  # Spark: 1 = domingo; here 1 = lunes
    return (days.join(F.broadcast(holidays), "fecha", "left")
            .select(_fecha_sk(F.col("fecha")).alias("fecha_sk"), "fecha",
                    F.year("fecha").alias("anio"), F.quarter("fecha").alias("trimestre"),
                    F.month("fecha").alias("mes"),
                    F.element_at(F.array(*map(F.lit, MESES)), F.month("fecha")).alias("nombre_mes"),
                    F.weekofyear("fecha").alias("semana_iso"),
                    dia.cast("int").alias("dia_semana"),
                    F.element_at(F.array(*map(F.lit, DIAS)), dia).alias("nombre_dia"),
                    (dia >= 6).alias("es_fin_semana"),
                    F.col("nombre_festivo").isNotNull().alias("es_festivo"),
                    "nombre_festivo"))


def dim_hora(spark):
    from pyspark.sql import functions as F
    hora = F.col("id").cast("int")
    return spark.range(24).select(hora.alias("hora_sk"),
                                  F.format_string("%02d:00", hora).alias("hora_etiqueta"),
                                  _bands(hora, FRANJAS).alias("franja"))


def dim_tienda(tienda, zona_comercial, caja):
    from pyspark.sql import functions as F

    zonas = zona_comercial.select("cod_zona", F.col("nombre").alias("zona"), "gerente_zona")
    cajas = (caja.filter(F.coalesce("activa", F.lit(True)))
             .groupBy("cod_tienda").agg(F.count(F.lit(1)).cast("int").alias("num_cajas")))
    df = (tienda.join(F.broadcast(zonas), "cod_zona", "left").join(F.broadcast(cajas), "cod_tienda", "left")
          .select("cod_tienda", "nombre", "formato", "estado", "fecha_apertura", "fecha_cierre",
                  "area_venta_m2", "num_cajas", "cod_zona",
                  F.coalesce("zona", F.lit("SIN ZONA")).alias("zona"),
                  F.coalesce("gerente_zona", F.lit("SIN ASIGNAR")).alias("gerente_zona"),
                  "cod_municipio_dane",
                  F.coalesce("municipio", F.lit("DESCONOCIDO")).alias("municipio"),
                  F.coalesce("departamento", F.lit("DESCONOCIDO")).alias("departamento"),
                  F.coalesce("region", F.lit("DESCONOCIDO")).alias("region"),
                  "latitud", "longitud"))
    unknown = {"cod_tienda": "DESCONOCIDO", "nombre": "DESCONOCIDO", "formato": "DESCONOCIDO",
               "estado": "?", "cod_zona": "DESCONOCIDO", "zona": "DESCONOCIDO",
               "gerente_zona": "SIN ASIGNAR", "cod_municipio_dane": "00000", "municipio": "DESCONOCIDO",
               "departamento": "DESCONOCIDO", "region": "DESCONOCIDO"}
    return with_surrogate(df, "tienda_sk", ["cod_tienda"], {DESCONOCIDO: unknown})


def dim_tienda_horario(horario_tienda, tiendas, today):
    """The schedule in force on `today` for each tienda and day; a tienda whose only schedule starts
    later keeps that one, so the dashboard still shows it."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    in_force = (F.col("vigente_desde") <= F.lit(today)) & \
               (F.col("vigente_hasta").isNull() | (F.col("vigente_hasta") >= F.lit(today)))
    order = Window.partitionBy("cod_tienda", "dia_semana").orderBy(in_force.desc(), F.col("vigente_desde").desc())
    current = horario_tienda.withColumn("_n", F.row_number().over(order)).filter("_n = 1")
    return (current.join(F.broadcast(tiendas.select("cod_tienda", "tienda_sk")), "cod_tienda")
            .select("tienda_sk", F.col("dia_semana").cast("int"), "hora_apertura", "hora_cierre",
                    F.coalesce("es_24h", F.lit(False)).alias("es_24h")))


def dim_producto(producto, categoria, marca):
    from pyspark.sql import functions as F

    own = categoria.select("cod_categoria", F.col("nombre").alias("_nombre"), F.col("cod_categoria_padre").alias("_padre"))
    parent = categoria.select(F.col("cod_categoria").alias("_padre"), F.col("nombre").alias("_nombre_padre"))
    brands = marca.select("cod_marca", F.col("nombre").alias("marca"), "es_marca_propia")
    df = (producto.join(F.broadcast(own), "cod_categoria", "left")
          .join(F.broadcast(parent), "_padre", "left")
          .join(F.broadcast(brands), "cod_marca", "left")
          .select("sku", "ean13", "descripcion",
                  # products point to a subcategory (level 2); one that points to a level-1 category
                  # is its own subcategory
                  F.coalesce("_nombre_padre", "_nombre", F.lit("SIN CATEGORIA")).alias("categoria"),
                  F.coalesce("_nombre", F.lit("SIN CATEGORIA")).alias("subcategoria"),
                  F.coalesce("marca", F.lit("SIN MARCA")).alias("marca"),
                  F.coalesce("es_marca_propia", F.lit(False)).alias("es_marca_propia"),
                  "unidad_medida", F.coalesce("es_granel", F.lit(False)).alias("es_granel"), "tarifa_iva"))
    unknown = {"sku": "DESCONOCIDO", "descripcion": "DESCONOCIDO", "categoria": "DESCONOCIDO",
               "subcategoria": "DESCONOCIDO", "marca": "DESCONOCIDO", "es_marca_propia": False,
               "unidad_medida": "?", "es_granel": False, "tarifa_iva": 0}
    return with_surrogate(df, "producto_sk", ["sku"], {DESCONOCIDO: unknown})


def dim_cliente(cliente, today):
    from pyspark.sql import functions as F

    edad = F.floor(F.months_between(F.lit(today), "fecha_nacimiento") / 12)
    df = cliente.select(
        F.coalesce("cliente_hash", _cliente_hash("tipo_documento", "numero_documento")).alias("cliente_hash"),
        "tipo_documento",
        F.when(F.col("tipo_documento") == "NIT", "JURIDICA").otherwise("NATURAL").alias("tipo_persona"),
        "genero", _bands(edad, RANGOS_EDAD).alias("rango_edad"), "municipio", "departamento",
        F.coalesce("autoriza_datos", F.lit(False)).alias("autoriza_datos"))
    members = {CONSUMIDOR_FINAL_SK: {"cliente_hash": "CONSUMIDOR FINAL", "tipo_documento": "N/A",
                                     "tipo_persona": "CONSUMIDOR FINAL", "autoriza_datos": False},
               CLIENTE_DESCONOCIDO_SK: {"cliente_hash": "DESCONOCIDO", "tipo_documento": "N/A",
                                        "tipo_persona": "DESCONOCIDO", "autoriza_datos": False}}
    return with_surrogate(df, "cliente_sk", ["cliente_hash"], members)


def dim_canal(canal_venta):
    from pyspark.sql import functions as F
    df = canal_venta.select("cod_canal", "nombre", F.coalesce("es_digital", F.lit(False)).alias("es_digital"))
    return with_surrogate(df, "canal_sk", ["cod_canal"],
                          {DESCONOCIDO: {"cod_canal": "DESCONOCIDO", "nombre": "DESCONOCIDO", "es_digital": False}})


def dim_medio_pago(medio_pago):
    df = medio_pago.select("cod_medio_pago", "nombre", "tipo")
    return with_surrogate(df, "medio_pago_sk", ["cod_medio_pago"],
                          {DESCONOCIDO: {"cod_medio_pago": "DESCONOCIDO", "nombre": "DESCONOCIDO",
                                         "tipo": "DESCONOCIDO"}})


# ------------------------------------------------------------------------------------ facts --

def _lookup(df, dim, natural, sk):
    """Adds <sk> by natural key; DESCONOCIDO when the key is missing or not in the dimension."""
    from pyspark.sql import functions as F
    keys = dim.filter(F.col(sk) > 0).select(natural, sk)
    return (df.join(F.broadcast(keys), natural, "left")
              .withColumn(sk, F.coalesce(F.col(sk), F.lit(DESCONOCIDO))))


def _with_context(lines, context):
    """Lines or payments joined to their factura; the factura's columns win (silver already copies
    fecha, anio and mes of the factura into its lines)."""
    shared = [c for c in context.columns if c in lines.columns and c not in FACTURA_KEY]
    return lines.drop(*shared).join(context, FACTURA_KEY)


def factura_context(factura, dims):
    """The columns a line or payment takes from its factura, with the keys of its dimensions."""
    from pyspark.sql import functions as F

    df = factura.select(*FACTURA_KEY, "fecha", "hora", "cod_canal", "cliente_tipo_doc", "cliente_num_doc",
                        "es_consumidor_final", "es_anulada", "anio", "mes")
    df = _lookup(df, dims["dim_tienda"], "cod_tienda", "tienda_sk")
    df = _lookup(df, dims["dim_canal"], "cod_canal", "canal_sk")
    clientes = dims["dim_cliente"].filter(F.col("cliente_sk") > 0).select(
        F.col("cliente_hash").alias("_hash"), "cliente_sk")
    df = (df.withColumn("_hash", _cliente_hash("cliente_tipo_doc", "cliente_num_doc"))
            .join(clientes, "_hash", "left")
            .withColumn("cliente_sk", F.when(F.coalesce("es_consumidor_final", F.lit(False)),
                                             F.lit(CONSUMIDOR_FINAL_SK))
                                       .otherwise(F.coalesce("cliente_sk", F.lit(CLIENTE_DESCONOCIDO_SK)))))
    return df.select(*FACTURA_KEY,
                     F.concat_ws("-", *FACTURA_KEY).alias("factura_id"),
                     _fecha_sk(F.col("fecha")).alias("fecha_sk"), F.col("hora").cast("int").alias("hora_sk"),
                     "tienda_sk", "canal_sk", "cliente_sk",
                     F.coalesce("es_anulada", F.lit(False)).alias("es_anulada"), "anio", "mes")


def fact_ventas(detalle_factura, context, dims):
    from pyspark.sql import functions as F

    df = _lookup(_with_context(detalle_factura, context), dims["dim_producto"], "sku", "producto_sk")
    money = "decimal(14,2)"
    return df.select("fecha_sk", "hora_sk", "tienda_sk", "producto_sk", "cliente_sk", "canal_sk",
                     "factura_id", F.col("linea").cast("int"),
                     F.col("cantidad").cast("decimal(10,3)"),
                     (F.col("cantidad") * F.col("precio_unitario")).cast(money).alias("valor_bruto"),
                     F.coalesce("descuento_linea", F.lit(0)).cast(money).alias("descuento"),
                     F.coalesce("iva_linea", F.lit(0)).cast(money).alias("iva"),
                     F.col("total_linea").cast(money).alias("valor_neto"),
                     "es_anulada", "anio", "mes")


def fact_pagos(pago_factura, context, dims):
    from pyspark.sql import functions as F

    df = _lookup(_with_context(pago_factura, context), dims["dim_medio_pago"], "cod_medio_pago", "medio_pago_sk")
    return df.select("fecha_sk", "hora_sk", "tienda_sk", "canal_sk", "medio_pago_sk", "factura_id",
                     F.col("secuencia").cast("int"), F.col("valor").cast("decimal(14,2)"),
                     F.col("cuotas").cast("int"), "es_anulada", "anio", "mes")


def fact_metas(meta_venta, dims):
    from pyspark.sql import functions as F

    df = _lookup(meta_venta, dims["dim_tienda"], "cod_tienda", "tienda_sk")
    return df.select((F.col("anio") * 10000 + F.col("mes") * 100 + 1).cast("int").alias("fecha_sk"),
                     "tienda_sk", F.col("meta_venta").cast("decimal(16,2)"))


# ------------------------------------------------------------------------------- aggregates --

def aggregates(ventas, pagos, productos):
    """Serving aggregates of docs/contrato_datos.md; annulled facturas left out."""
    from pyspark.sql import functions as F

    sold = ventas.filter(~F.col("es_anulada"))
    venta = F.sum("valor_neto").cast("decimal(18,2)").alias("venta_neta")
    unidades = F.sum("cantidad").cast("decimal(14,3)").alias("unidades")
    by_product = sold.join(F.broadcast(productos.select("producto_sk", "categoria", "marca", "es_marca_propia")),
                           "producto_sk")
    return {
        "agg_ventas_dia": sold.groupBy("fecha_sk", "tienda_sk", "canal_sk").agg(
            venta, F.countDistinct("factura_id").cast("int").alias("num_facturas"), unidades),
        "agg_ventas_hora": sold.groupBy("fecha_sk", "hora_sk", "tienda_sk").agg(venta),
        "agg_ventas_categoria": by_product.groupBy("fecha_sk", "tienda_sk", "canal_sk", "categoria").agg(
            venta, unidades),
        "agg_ventas_marca": by_product.groupBy("fecha_sk", "tienda_sk", "canal_sk", "marca", "es_marca_propia").agg(
            venta, unidades),
        "agg_pagos_dia": pagos.filter(~F.col("es_anulada")).groupBy("fecha_sk", "tienda_sk", "medio_pago_sk").agg(
            F.sum("valor").cast("decimal(18,2)").alias("valor")),
    }


# ------------------------------------------------------------------------------------- run --

def write(df, target, partition):
    from pyspark.sql import functions as F
    writer = df.writeTo(target).using("iceberg")
    if partition:
        writer = writer.partitionedBy(F.col("anio"), F.col("mes"))
    writer.createOrReplace()


def unknown_note(df):
    """'sin tienda_sk: n' for every surrogate key of a fact that points to an unknown member."""
    from pyspark.sql import functions as F
    sks = [c for c in df.columns if c.endswith("_sk") and c not in ("fecha_sk", "hora_sk")]
    if not sks:
        return ""
    row = df.agg(*[F.sum((F.col(c) == DESCONOCIDO).cast("int")).alias(c) for c in sks]).first()
    notes = [f"sin {c}: {row[c]}" for c in sks if row[c]]
    if "cliente_sk" in sks:
        missing = df.filter(F.col("cliente_sk") == CLIENTE_DESCONOCIDO_SK).count()
        notes = [n for n in notes if not n.startswith("sin cliente_sk")]  # -1 is consumidor final there
        if missing:
            notes.append(f"cliente no encontrado: {missing}")
    return ", ".join(notes)


def build(spark, silver_db, gold_db, run_ts=None, today=None):
    """Rebuilds every gold table from glue_catalog.<silver_db>. Returns [(tabla, filas, observacion)]."""
    from pyspark.sql import functions as F

    run_ts = run_ts or datetime.now(timezone.utc).replace(tzinfo=None)
    today = today or today_colombia()
    silver = lambda name: spark.table(f"glue_catalog.{silver_db}.{name}")  # noqa: E731
    gold = lambda name: spark.table(f"glue_catalog.{gold_db}.{name}")      # noqa: E731
    counts, rows_of = [], {}

    def save(name, df, note=None):
        target = f"glue_catalog.{gold_db}.{name}"
        write(df, target, name in FACTS)
        table = gold(name)
        rows = table.count()
        note = unknown_note(table) if note is None else note
        counts.append((run_ts, name, rows, note))
        rows_of[name] = rows
        logger.info("%s: %d filas %s", name, rows, note)
        return table

    # dimensions first; the facts look them up in what was written, so gold agrees with itself
    dims = {}
    dims["dim_fecha"] = save("dim_fecha", dim_fecha(spark, silver("factura"), silver("meta_venta"),
                                                    silver("festivo")), "")
    dims["dim_hora"] = save("dim_hora", dim_hora(spark), "")
    dims["dim_tienda"] = save("dim_tienda", dim_tienda(silver("tienda"), silver("zona_comercial"), silver("caja")), "")
    dims["dim_tienda_horario"] = save("dim_tienda_horario",
                                      dim_tienda_horario(silver("horario_tienda"), dims["dim_tienda"], today), "")
    dims["dim_producto"] = save("dim_producto", dim_producto(silver("producto"), silver("categoria"),
                                                            silver("marca")), "")
    dims["dim_cliente"] = save("dim_cliente", dim_cliente(silver("cliente"), today), "")
    dims["dim_canal"] = save("dim_canal", dim_canal(silver("canal_venta")), "")
    dims["dim_medio_pago"] = save("dim_medio_pago", dim_medio_pago(silver("medio_pago")), "")

    context = factura_context(silver("factura"), dims)
    ventas = save("fact_ventas", fact_ventas(silver("detalle_factura"), context, dims))
    pagos = save("fact_pagos", fact_pagos(silver("pago_factura"), context, dims))
    save("fact_metas", fact_metas(silver("meta_venta"), dims))

    for fact, lines in (("fact_ventas", "detalle_factura"), ("fact_pagos", "pago_factura")):
        expected = silver(lines).count()
        if rows_of[fact] != expected:  # a line whose factura is not in silver; silver rejects those
            logger.warning("%s has %d rows, silver %s %d", fact, rows_of[fact], lines, expected)

    for name, df in aggregates(ventas, pagos, dims["dim_producto"]).items():
        save(name, df, "")

    control = spark.createDataFrame(counts, "run_ts timestamp, tabla string, filas bigint, observacion string")
    target = f"glue_catalog.{gold_db}.control_carga"
    if spark.catalog.tableExists(target):
        control.writeTo(target).append()
    else:
        control.writeTo(target).using("iceberg").create()
    return [c[1:] for c in counts]


def configure(spark):
    """Same session settings as to_silver: dates and instants in UTC, a failed cast gives null."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.ansi.enabled", "false")
    spark.conf.set("spark.sql.constraintPropagation.enabled", "false")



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
    from awsglue.context import GlueContext
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    # Glue does not configure Python logging; stdout lands in the job's output log group
    logging.basicConfig(level=logging.INFO, stream=sys.stdout, force=True,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = getResolvedOptions(sys.argv, ["JOB_NAME", "silver_database", "gold_database"])
    spark = GlueContext(SparkContext.getOrCreate()).spark_session
    configure(spark)
    counts = build(spark, args["silver_database"], args["gold_database"])
    publish_metrics([("Filas", tabla, filas, "Count") for tabla, filas, _ in counts])


if __name__ == "__main__":
    _started = time.monotonic()
    try:
        main()
    finally:  # also for a failed run: the dashboard shows how long it ran before failing
        publish_metrics([("DuracionSegundos", None, time.monotonic() - _started, "Seconds")])
