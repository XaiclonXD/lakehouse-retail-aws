"""Spark local para pruebas de concepto, configurado como Glue: el catálogo de Iceberg se llama
glue_catalog, así el código de src/jobs corre sin cambios sobre la copia local de landing.

    ~/lakehouse-lab/data/landing/...   copia de s3://<bucket>/landing/ (setup_lab.sh)
    ~/lakehouse-lab/warehouse/         tablas Iceberg locales (bronze_dev.db/...)

La única diferencia con Glue es el catálogo: aquí es un catálogo de archivos (hadoop) en vez del
Glue Data Catalog.
"""
import importlib.util
import logging
import os
import pathlib
import shutil
import sys

LAB = pathlib.Path(os.environ.get("LAKEHOUSE_LAB", pathlib.Path.home() / "lakehouse-lab"))
DATA = LAB / "data"
WAREHOUSE = LAB / "warehouse"
ROOT = DATA.as_uri()  # lo que en Glue es s3://<bucket>
REPO = pathlib.Path(__file__).resolve().parents[1]

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s", force=True)
logging.getLogger("py4j").setLevel(logging.WARNING)


def spark():
    """SparkSession local con Iceberg 1.7 (se descarga la primera vez, ~40 MB)."""
    os.environ.setdefault("JAVA_HOME", str(LAB / "jdk"))
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[*]").appName("lakehouse-lab")
        # WSL gets ~3,5 GB here: a 4g driver ran silver out of memory and WSL restarted
        .config("spark.driver.memory", os.environ.get("LAB_DRIVER_MEMORY", "2g"))
        .config("spark.sql.session.timeZone", "UTC")
        # The JVM (Temurin 21) crashed (SIGSEGV) compiling Iceberg's vectorized Arrow reader
        .config("spark.sql.iceberg.vectorization.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")  # sin barras de progreso en las celdas
        .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.glue_catalog.type", "hadoop")
        .config("spark.sql.catalog.glue_catalog.warehouse", WAREHOUSE.as_uri())
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("WARN")
    return session


def job(name):
    """El módulo src/jobs/<name>/<name>.py: el mismo archivo que corre Glue."""
    spec = importlib.util.spec_from_file_location(name, REPO / f"src/jobs/{name}/{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def landing_keys():
    """Las claves de la copia local, tal como S3 las lista (landing/...)."""
    return sorted(p.relative_to(DATA).as_posix() for p in (DATA / "landing").rglob("*") if p.is_file())


def reset_warehouse():
    """Borra las tablas Iceberg locales para empezar el laboratorio de cero (landing no se toca)."""
    shutil.rmtree(WAREHOUSE, ignore_errors=True)
