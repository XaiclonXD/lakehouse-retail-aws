"""Glue job: load what landed on a day (or a range of days) into bronze as Iceberg, incrementally.

Landing is immutable and dated, so bronze can always be rebuilt from it:

    landing/neon/<table>/ingest_date=<D>/part-*.parquet         -> bronze_<env>.neon_<table>
    landing/lotes/lote=<L>/ingest_date=<D>/<file>.csv|.jsonl    -> bronze_<env>.lotes_<file>
    landing/catalogos/ingest_date=<D>/<file>.csv|.json          -> bronze_<env>.catalogos_<file>

Tables come from the S3 paths, not from a crawler: one bronze table per Neon folder or per file
name, so a new file (lote_03 on demo day) gets its table without any change here. Keys outside
this layout (the old undated paths), .xlsx originals and _SUCCESS markers are ignored.

Each folder or file is read on its own and the results are joined by column name, so two lotes
with their columns in a different order do not mix by position. CSV and JSON columns stay text:
silver types them. The separator and encoding of each CSV are sniffed from its bytes (lote_03
uses ';' and Windows-1252, which Spark 4 reads as ISO-8859-1 plus a fix-up: see CP1252_FIXES).

Each bronze table is partitioned by _fecha_ingesta and written with overwritePartitions: a run
replaces only the days it read, so a retry or a reprocess never duplicates rows. A column that
appears later is added to the table (mergeSchema).

Control columns: _origen (neon, lotes, catalogos), _fuente (the S3 path read), _lote (or null),
_fecha_ingesta (the ingest_date of the path) and _hash_registro (sha256 of the data columns,
sorted by name, so silver can deduplicate).

Job arguments: --lakehouse_bucket  --bronze_database
  [--ingest_date D]        day to load; default today UTC. Step Functions sends the execution date.
  [--reprocesar_desde X]   load every day from X to D instead of only D.
The Iceberg catalog (glue_catalog) is configured by --datalake-formats and --conf in Terraform.
"""
import codecs
import logging
import re
import sys
import time
import unicodedata
from datetime import date, datetime, timezone
from functools import reduce

logger = logging.getLogger("to_bronze")

FORMATS = {"parquet": "parquet", "csv": "csv", "json": "json", "jsonl": "json", "xlsx": "xlsx"}


def clean_name(name):
    """Lowercase ASCII with underscores: what Glue, Iceberg and Athena accept as table and column names."""
    ascii_name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "_", ascii_name.lower()).strip("_")


def iso_day(value):
    """value as YYYY-MM-DD, or ValueError: a job argument or a path segment is not trusted as a date."""
    return date.fromisoformat(value).isoformat()


def parse_key(key):
    """What bronze reads for a landing key, or None if bronze ignores it.

    Returns {table, origen, lote, day, fmt, path}; path is what Spark reads as one unit: the
    ingest_date folder for Neon (its part files), the file itself for lotes and catalogos."""
    parts = key.split("/")
    stem, dot, ext = parts[-1].rpartition(".")
    fmt = FORMATS.get(ext.lower()) if dot else None
    if fmt is None or parts[0] != "landing":
        return None

    origen, lote = parts[1], None
    if origen == "neon" and len(parts) == 5:
        table, day_part, path = parts[2], parts[3], "/".join(parts[:4]) + "/"
    elif origen == "lotes" and len(parts) == 5 and parts[2].startswith("lote="):
        lote, day_part, table, path = parts[2][len("lote="):], parts[3], stem, key
    elif origen == "catalogos" and len(parts) == 4:
        day_part, table, path = parts[2], stem, key
    else:
        return None

    if not day_part.startswith("ingest_date="):
        return None
    try:
        day = iso_day(day_part[len("ingest_date="):])
    except ValueError:
        return None
    return {"table": clean_name(f"{origen}_{table}"), "origen": origen, "lote": lote,
            "day": day, "fmt": fmt, "path": path}


def plan(keys, desde, hasta):
    """({table: [unit, ...]}, [unconverted .xlsx keys]) for the keys landed from desde to hasta.

    A unit is a parse_key result, once per path. An .xlsx with no CSV next to it means xlsx_to_csv
    (async, on the S3 event) has not finished yet: loading now would skip that catalog for good."""
    tables, xlsx, csv_bases = {}, [], set()
    for key in keys:
        unit = parse_key(key)
        if unit is None or not desde <= unit["day"] <= hasta:
            continue
        base = key.rsplit(".", 1)[0]
        if unit["fmt"] == "xlsx":
            xlsx.append((key, base))
            continue
        if unit["fmt"] == "csv":
            csv_bases.update({base, base.rsplit("__", 1)[0]})  # a multi-sheet book gives <base>__<sheet>.csv
        tables.setdefault(unit["table"], {})[unit["path"]] = unit
    pending = [key for key, base in xlsx if base not in csv_bases]
    return {t: list(units.values()) for t, units in tables.items()}, pending


def landing_keys(s3, bucket):
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix="landing/"):
        for obj in page.get("Contents", []):
            yield obj["Key"]


# Windows-1252 is ISO-8859-1 except for 0x80-0x9F, where it has € ‚ ƒ „ … † ‡ ˆ ‰ Š ‹ Œ Ž ' ' " " • – —
# ˜ ™ š › œ ž Ÿ (0x81, 0x8D, 0x8F, 0x90, 0x9D are unassigned). Spark 4 (Glue 6.0) only takes the
# standard charsets (utf-8, iso-8859-1, us-ascii, utf-16, utf-32) and fails on "windows-1252", so
# those files are read as ISO-8859-1, which gives U+0080-U+009F for these bytes, and then mapped here.
CP1252_FIXES = {chr(b): bytes([b]).decode("cp1252") for b in range(0x80, 0xA0)
                if b not in (0x81, 0x8D, 0x8F, 0x90, 0x9D)}


def csv_options(data):
    """{sep, encoding} of a CSV from its bytes (the whole file, or its start).

    lote_03 is a "regional" export: ';' between fields and Windows-1252 text. Read as UTF-8 with
    ',' it would land as one column with broken accents (Súper -> S�per). Not UTF-8 gives
    ISO-8859-1, not "windows-1252": read_unit maps the few characters where they differ."""
    try:
        codecs.getincrementaldecoder("utf-8")().decode(data)  # not final: a character cut at the end is fine
        encoding = "UTF-8"
    except UnicodeDecodeError:
        encoding = "ISO-8859-1"
    header = data.split(b"\n", 1)[0]
    return {"sep": ";" if header.count(b";") > header.count(b",") else ",", "encoding": encoding}


def read_unit(spark, root, unit):
    """One landing folder or file as a DataFrame with clean column names plus the control columns."""
    from pyspark.sql import functions as F

    path = f"{root}/{unit['path']}"
    if unit["fmt"] == "csv":
        # the whole file, not its first bytes: an accent after the start would otherwise be read as UTF-8
        # and land as S�per (binaryFile already brings the whole content; landing CSVs are a few MB)
        content = spark.read.format("binaryFile").load(path).select("content").first()[0]
        options = csv_options(bytes(content))
        # no inferSchema: every column stays text
        df = spark.read.option("header", True).options(**options).csv(path)
    elif unit["fmt"] == "json":
        df = spark.read.option("primitivesAsString", True).json(path)
    else:
        df = spark.read.parquet(path)

    df = df.toDF(*[clean_name(c) for c in df.columns])
    if unit["fmt"] == "csv" and options["encoding"] == "ISO-8859-1":  # it was Windows-1252: see CP1252_FIXES
        src, dst = "".join(CP1252_FIXES), "".join(CP1252_FIXES.values())
        df = df.select(*[F.translate(c, src, dst).alias(c) for c in df.columns])
    return df.select(
        "*",
        F.lit(unit["origen"]).alias("_origen"),
        F.lit(path).alias("_fuente"),
        F.lit(unit["lote"]).cast("string").alias("_lote"),
        F.lit(unit["day"]).cast("date").alias("_fecha_ingesta"),
        F.sha2(F.to_json(F.struct(*sorted(df.columns))), 256).alias("_hash_registro"),
    )


def short_error(e, limit=250):
    """"<Type>: <first useful line>" of an exception, for the run's final error message.

    That message is what Glue, Step Functions and the dashboard show; the full traceback only goes
    to the output log. A Py4JJavaError starts with "An error occurred while calling o123.save" and
    keeps the Java message on the next line, so that first line is skipped."""
    java = getattr(e, "java_exception", None)
    text = java.toString() if java is not None else str(e)
    lines = [line.strip(" :\t") for line in text.splitlines()]
    lines = [line for line in lines if line and not line.startswith("An error occurred while calling")]
    message = f"{type(e).__name__}: {lines[0] if lines else ''}"
    return message if len(message) <= limit else message[:limit - 3] + "..."


def write(spark, df, target):
    """Creates the table partitioned by day, or replaces only the days df carries."""
    from pyspark.sql import functions as F

    if spark.catalog.tableExists(target):
        # Iceberg wants the table's columns in its order and new ones after them, not mixed in
        existing = spark.table(target).columns
        df = df.select(*[c for c in existing if c in df.columns], *[c for c in df.columns if c not in existing])
        df.writeTo(target).option("mergeSchema", "true").overwritePartitions()
    else:
        (df.writeTo(target).using("iceberg").partitionedBy(F.col("_fecha_ingesta"))
           .tableProperty("write.spark.accept-any-schema", "true").create())


def load(spark, keys, root, bronze_db, desde, hasta):
    """Loads every table landed from desde to hasta into glue_catalog.<bronze_db>. Returns the tables loaded.

    keys are the landing keys (landing/...) and root where they live (s3://<bucket>), so the same
    code runs on a local copy of landing (notebooks/)."""
    if desde > hasta:
        raise ValueError(f"reprocesar_desde {desde} is after ingest_date {hasta}")
    tables, pending = plan(keys, desde, hasta)
    if pending:  # raising lets Step Functions retry once the conversion is done
        raise RuntimeError(f".xlsx not converted to CSV yet: {', '.join(pending)}")
    if not tables:
        logger.info("nothing landed from %s to %s", desde, hasta)
        return []

    failed = []
    for table, units in sorted(tables.items()):
        target = f"glue_catalog.{bronze_db}.{table}"
        try:
            frames = [read_unit(spark, root, u) for u in units]
            df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), frames)
            write(spark, df, target)
            logger.info("loaded %d landing paths -> %s", len(units), target)
        except Exception as e:  # keep going so one bad table doesn't block the rest
            logger.exception("FAILED %s", target)
            failed.append(f"{table} ({short_error(e)})")

    if failed:  # with each cause, so Step Functions shows why without opening the log
        raise RuntimeError(f"{len(failed)} of {len(tables)} tables failed: {'; '.join(failed)}")
    return sorted(tables)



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
    args = getResolvedOptions(sys.argv, ["JOB_NAME", "lakehouse_bucket", "bronze_database"])

    def optional(name):
        return getResolvedOptions(sys.argv, [name])[name] if f"--{name}" in sys.argv else None

    hasta = iso_day(optional("ingest_date") or datetime.now(timezone.utc).date().isoformat())
    desde = iso_day(optional("reprocesar_desde") or hasta)

    spark = GlueContext(SparkContext.getOrCreate()).spark_session
    bucket = args["lakehouse_bucket"]
    load(spark, landing_keys(boto3.client("s3"), bucket), f"s3://{bucket}", args["bronze_database"], desde, hasta)


if __name__ == "__main__":
    _started = time.monotonic()
    try:
        main()
    finally:  # also for a failed run: the dashboard shows how long it ran before failing
        publish_metrics([("DuracionSegundos", None, time.monotonic() - _started, "Seconds")])
