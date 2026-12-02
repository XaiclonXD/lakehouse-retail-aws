"""Glue job: copy every table the landing crawler cataloged into bronze as Iceberg.

    landing_<env>.<table>  (csv, parquet or json, as the crawler classified it)
        -> glue_catalog.bronze_<env>.<table>  (Iceberg, under s3://<lakehouse_bucket>/bronze/)

It reads through the Glue catalog, so CSV and Parquet go through the same code. Run the landing
crawler first: a file it has not cataloged is not copied. Each run rebuilds every bronze table from
all of landing (createOrReplace), so a rerun or a retry is safe.

Control columns added to every row: _origen (first folder under landing/: neon, lotes, catalogos),
_fuente (the landing table's S3 location), _lote, _fecha_ingesta and _hash_registro (sha256 of the
row's data, without partition columns, so silver can deduplicate).

Job arguments: --landing_database  --bronze_database
The Iceberg catalog (glue_catalog) is configured by --datalake-formats and --conf in Terraform.
"""
import re
import sys
import unicodedata

SUPPORTED_FORMATS = {"csv", "parquet", "json"}


def clean_name(name):
    """Lowercase ASCII with underscores: what Glue, Iceberg and Athena accept as table and column names."""
    ascii_name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "_", ascii_name.lower()).strip("_")


def origin(location):
    """First folder under landing/: s3://b/landing/neon/clientes/ -> neon."""
    return location.split("/landing/", 1)[1].split("/", 1)[0]


def lote_from_location(location):
    """lote_02 for a table whose location is a single lote folder (.../lote=lote_02/), else None."""
    match = re.search(r"/lote=([^/]+)", location)
    return match.group(1) if match else None


def landing_tables(glue, database):
    """Catalog tables in <database> with a format this job reads; logs the ones it skips."""
    tables = []
    for page in glue.get_paginator("get_tables").paginate(DatabaseName=database):
        for table in page["TableList"]:
            fmt = table.get("Parameters", {}).get("classification")
            if fmt in SUPPORTED_FORMATS:
                tables.append(table)
            else:
                print(f"skipping {database}.{table['Name']}: classification {fmt!r}")
    return tables


def with_control_columns(df, table):
    """df with clean column names plus the bronze control columns."""
    from pyspark.sql import functions as F

    location = table["StorageDescriptor"]["Location"]
    partitions = {clean_name(k["Name"]) for k in table.get("PartitionKeys", [])}
    df = df.toDF(*[clean_name(c) for c in df.columns])
    data_cols = [c for c in df.columns if c not in partitions]

    # The crawler turns lote=<x>/ and ingest_date=<day>/ folders into partition columns
    lote = F.col("lote") if "lote" in df.columns else F.lit(lote_from_location(location))
    fecha = F.to_date(F.col("ingest_date")) if "ingest_date" in df.columns else F.current_date()

    return df.select(
        "*",
        F.lit(origin(location)).alias("_origen"),
        F.lit(location).alias("_fuente"),
        lote.cast("string").alias("_lote"),
        fecha.alias("_fecha_ingesta"),
        F.sha2(F.to_json(F.struct(*data_cols)), 256).alias("_hash_registro"),
    )


def load(glue_context, glue, landing_db, bronze_db):
    """Rebuilds glue_catalog.<bronze_db>.<table> for each landing table. Returns the tables loaded."""
    tables = landing_tables(glue, landing_db)
    if not tables:
        raise RuntimeError(f"no csv/parquet/json tables in {landing_db}; run the landing crawler first")

    failed = []
    for table in tables:
        source = f"{landing_db}.{table['Name']}"
        target = f"glue_catalog.{bronze_db}.{clean_name(table['Name'])}"
        try:
            dyf = glue_context.create_dynamic_frame.from_catalog(database=landing_db, table_name=table["Name"])
            # A CSV column the crawler saw with mixed types comes as a choice; bronze keeps it as text
            df = with_control_columns(dyf.resolveChoice(choice="cast:string").toDF(), table)
            # shortcut: rebuilds each table from all of landing every run; switch to append + job bookmarks if landing grows past a few GB
            df.writeTo(target).using("iceberg").createOrReplace()
            print(f"loaded {source} -> {target}")
        except Exception as e:  # keep going so one bad table doesn't block the rest
            print(f"FAILED {source}: {e}", file=sys.stderr)
            failed.append(table["Name"])

    if failed:
        raise RuntimeError(f"{len(failed)} of {len(tables)} tables failed: {', '.join(failed)}")
    return [t["Name"] for t in tables]


def main():
    import boto3
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(sys.argv, ["JOB_NAME", "landing_database", "bronze_database"])
    glue_context = GlueContext(SparkContext.getOrCreate())
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    load(glue_context, boto3.client("glue"), args["landing_database"], args["bronze_database"])
    job.commit()


if __name__ == "__main__":
    main()
