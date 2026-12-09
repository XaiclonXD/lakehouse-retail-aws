"""Glue job: copy every table of a Neon schema to the lakehouse landing zone as Parquet.

    s3://<lakehouse_bucket>/landing/neon/<table>/ingest_date=<UTC date>/

The JDBC URL and the secret with username/password come from the Glue connection,
so no credential is ever passed as a job argument. A rerun on the same day overwrites
that day's folder, so retries are safe.

Idempotent per pipeline run: with --run_id (the Step Functions execution name) the job records
its TASK_RUN item RUN#<run_id> / TASK#GLUE#EXTRACT_NEON in --state_table, and a run whose
extract already SUCCEEDED is skipped instead of extracted again. Without --run_id (a manual
run) it just extracts.

<UTC date> is --ingest_date when given (Step Functions sends the execution's start date, the same
one ingest_drive and to_bronze get, so a run that crosses midnight lands in one folder), else today.

Job arguments: --neon_connection  --lakehouse_bucket  --schema  --state_table
               [--run_id  --max_retries]  [--ingest_date]
"""
import json
import logging
import sys
import time
from datetime import date, datetime, timezone

logger = logging.getLogger("extract_neon")


def jdbc_options(connection, secret):
    """Spark JDBC options from a glue.get_connection() Connection and its secret."""
    return {
        "url": connection["ConnectionProperties"]["JDBC_CONNECTION_URL"],
        "user": secret["username"],
        "password": secret["password"],
        "driver": "org.postgresql.Driver",
        # Without a fetchsize the Postgres driver loads the whole table into memory
        "fetchsize": "10000",
    }


def quote_ident(name):
    return '"' + name.replace('"', '""') + '"'


def quote_literal(value):
    return "'" + value.replace("'", "''") + "'"


def list_tables(spark, opts, schema):
    query = (
        "select table_name from information_schema.tables "
        f"where table_schema = {quote_literal(schema)} and table_type = 'BASE TABLE' order by 1"
    )
    return [r.table_name for r in spark.read.format("jdbc").options(**opts).option("query", query).load().collect()]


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


def extract(spark, opts, schema, landing_root, day):
    """Copies each table to <landing_root>/<table>/ingest_date=<day>/. Returns the tables copied."""
    tables = list_tables(spark, opts, schema)
    if not tables:
        raise RuntimeError(f"no tables found in schema {schema!r}")

    failed = []
    for table in tables:
        path = f"{landing_root}/{table}/ingest_date={day}/"
        try:
            # shortcut: one JDBC partition per table (fine at ~2.4M rows); add partitionColumn/numPartitions if tables grow
            df = spark.read.format("jdbc").options(**opts).option("dbtable", f"{quote_ident(schema)}.{quote_ident(table)}").load()
            df.write.mode("overwrite").parquet(path)
            logger.info("extracted %s.%s -> %s", schema, table, path)
        except Exception as e:  # keep going so one bad table doesn't block the rest
            logger.exception("FAILED %s.%s", schema, table)
            failed.append(f"{table} ({short_error(e)})")

    if failed:  # with each cause, so Step Functions shows why without opening the log
        raise RuntimeError(f"{len(failed)} of {len(tables)} tables failed: {'; '.join(failed)}")
    return tables


TASK_SK = "TASK#GLUE#EXTRACT_NEON"


def _now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def claim(table, run_id, job_run_id, max_retries):
    """Marks this run's extract RUNNING and counts the attempt. False if it already SUCCEEDED."""
    try:
        table.update_item(
            Key={"PK": f"RUN#{run_id}", "SK": TASK_SK},
            UpdateExpression=(
                "SET entity_type = :type, task_name = :task, #service = :service, #status = :running, "
                "started_at = :now, glue_job_run_id = :job_run_id, max_retries = :max_retries, "
                "attempt_count = if_not_exists(attempt_count, :zero) + :one, "
                "retry_count = if_not_exists(retry_count, :minus_one) + :one "
                "REMOVE finished_at, error_type, error_message, log_group"),
            ConditionExpression="attribute_not_exists(PK) OR #status <> :succeeded",
            ExpressionAttributeNames={"#status": "status", "#service": "service"},
            ExpressionAttributeValues={
                ":type": "TASK_RUN", ":task": "extract_neon", ":service": "AWS_GLUE", ":running": "RUNNING",
                ":succeeded": "SUCCEEDED", ":now": _now(), ":job_run_id": job_run_id, ":max_retries": max_retries,
                ":zero": 0, ":one": 1, ":minus_one": -1,
            },
        )
        return True
    except table.meta.client.exceptions.ConditionalCheckFailedException:
        return False


def finish(table, run_id, error=None):
    expr = "SET #status = :status, finished_at = :now"
    values = {":status": "FAILED" if error else "SUCCEEDED", ":now": _now()}
    if error:
        expr += ", error_type = :error_type, error_message = :error_message, log_group = :log_group"
        values.update({":error_type": type(error).__name__, ":error_message": str(error)[:1000],
                       ":log_group": "/aws-glue/jobs/error"})
    table.update_item(Key={"PK": f"RUN#{run_id}", "SK": TASK_SK}, UpdateExpression=expr,
                      ExpressionAttributeNames={"#status": "status"}, ExpressionAttributeValues=values)


def run_once(table, run_id, job_run_id, max_retries, work):
    """Runs work() unless this pipeline run's extract already SUCCEEDED. Returns whether it ran."""
    if not claim(table, run_id, job_run_id, max_retries):
        logger.info("extract for RUN#%s already SUCCEEDED; skipping", run_id)
        return False
    try:
        work()
    except Exception as e:
        finish(table, run_id, e)
        raise
    finish(table, run_id)
    return True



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
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    # JOB_RUN_ID is reserved: getResolvedOptions always parses and returns it, and asking for it again
    # registers --JOB_RUN_ID twice (ArgumentError: conflicting option string)
    # Glue does not configure Python logging; stdout lands in the job's output log group
    logging.basicConfig(level=logging.INFO, stream=sys.stdout, force=True,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = getResolvedOptions(sys.argv, ["JOB_NAME", "neon_connection", "lakehouse_bucket", "schema", "state_table"])
    # Step Functions sends both (it owns the retries, so it knows max_retries); manual runs send neither
    run = getResolvedOptions(sys.argv, ["run_id", "max_retries"]) if "--run_id" in sys.argv else None
    glue_context = GlueContext(SparkContext.getOrCreate())
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    connection = boto3.client("glue").get_connection(Name=args["neon_connection"], HidePassword=False)["Connection"]
    secret_id = connection["ConnectionProperties"]["SECRET_ID"]
    secret = json.loads(boto3.client("secretsmanager").get_secret_value(SecretId=secret_id)["SecretString"])

    # It becomes part of an S3 path, so anything that is not a date is refused
    day = date.fromisoformat(getResolvedOptions(sys.argv, ["ingest_date"])["ingest_date"] if "--ingest_date" in sys.argv
                             else datetime.now(timezone.utc).date().isoformat()).isoformat()

    def work():
        extract(glue_context.spark_session, jdbc_options(connection, secret), args["schema"],
                f"s3://{args['lakehouse_bucket']}/landing/neon", day)

    if run:
        table = boto3.resource("dynamodb").Table(args["state_table"])
        run_once(table, run["run_id"], args["JOB_RUN_ID"], int(run["max_retries"]), work)
    else:
        work()
    job.commit()


if __name__ == "__main__":
    _started = time.monotonic()
    try:
        main()
    finally:  # also for a failed run: the dashboard shows how long it ran before failing
        publish_metrics([("DuracionSegundos", None, time.monotonic() - _started, "Seconds")])
