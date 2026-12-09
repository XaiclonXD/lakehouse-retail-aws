import datetime as dt
import importlib.util
import pathlib
from decimal import Decimal

import pytest

spec = importlib.util.spec_from_file_location(
    "to_silver", pathlib.Path(__file__).parents[2] / "src/jobs/to_silver/to_silver.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


@pytest.mark.parametrize("table, entity", [
    ("neon_factura", "factura"),
    ("lotes_facturas", "factura"),                 # lote_01
    ("lotes_ventas", "factura"),                   # lote_02
    ("lotes_ventas_sep2026", "factura"),           # lote_03
    ("lotes_detalle_factura", "detalle_factura"),
    ("lotes_detalle_sep2026", "detalle_factura"),
    ("lotes_pagos_sep2026", "pago_factura"),
    ("lotes_clientes_sep2026", "cliente"),
    ("lotes_novedades_tiendas_sep2026", "tienda"),
    ("lotes_novedades_horarios_sep2026", "horario_tienda"),
    ("catalogos_divipola_geografia", "divipola"),
    ("catalogos_metas_venta__hoja1", "meta_venta"),
    ("neon_detalle_factura", "detalle_factura"),
    ("lotes_otra_cosa", None),
])
def test_entity_of_reads_the_entity_from_the_bronze_table_name(table, entity):
    assert mod.entity_of(table) == entity


def test_canonical_names_maps_aliases_camel_case_and_skips_control_columns():
    lote3 = ["tienda", "prefijo", "nro_factura", "vr_total", "estado", "fecha_modificacion", "_lote", "otra"]
    assert mod.canonical_names(lote3, "factura") == {
        "tienda": "cod_tienda", "prefijo": "prefijo", "nro_factura": "numero", "vr_total": "total",
        "estado": "estado", "fecha_modificacion": "updated_at"}
    # clean_name turns tipoDocumento into tipodocumento: it still finds tipo_documento, also when
    # lote_01 (CSV) and lote_02 (JSON) share the bronze table and both names are there
    assert mod.canonical_names(["tipo_documento", "tipodocumento", "codmunicipiodane"], "cliente") == {
        "tipo_documento": "tipo_documento", "tipodocumento": "tipo_documento", "codmunicipiodane": "cod_municipio_dane"}
    # flattened JSON: factura.codTienda -> factura_codtienda; cliente.tipoDocumento -> cliente_tipodocumento
    assert mod.canonical_names(["factura_codtienda", "factura_numero", "cliente_tipodocumento"], "factura") == {
        "factura_codtienda": "cod_tienda", "factura_numero": "numero", "cliente_tipodocumento": "cliente_tipo_doc"}
    # the same word is another column in another entity
    assert mod.canonical_names(["total", "iva"], "detalle_factura") == {"total": "total_linea", "iva": "iva_linea"}


@pytest.mark.parametrize("column, month", [
    ("ene_25", (2025, 1)), ("dic_26", (2026, 12)), ("septiembre_2026", (2026, 9)),
    ("2025_01_01_00_00_00", (2025, 1)), ("tienda", None), ("codigo_tienda", None),
])
def test_month_of_reads_the_metas_columns(column, month):
    assert mod.month_of(column) == month


# ------------------------------------------------------------------------------------- Spark --

@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    pyspark = pytest.importorskip("pyspark")
    try:
        session = pyspark.sql.SparkSession.builder.master("local[1]").getOrCreate()
        session.range(1).count()
    except Exception as e:  # no Java, or one Hadoop does not support
        pytest.skip(f"no local Spark: {e}")
    mod.configure(session)
    return session


def _typed(spark, logical, *values):
    from pyspark.sql import functions as F
    df = spark.createDataFrame([(v,) for v in values], "v string")
    return [r[0] for r in df.select(mod.typed(F.col("v"), logical, "string")).collect()]


def test_typed_reads_the_number_formats_of_every_lote(spark):
    assert _typed(spark, "decimal(14,2)", "88360.00", "88360,00", "1.234,56", "1,234.56", " $ 990 ", "", "abc") == [
        Decimal("88360.00"), Decimal("88360.00"), Decimal("1234.56"), Decimal("1234.56"), Decimal("990.00"), None, None]
    assert _typed(spark, "decimal(10,3)", "1,000", "1.000") == [Decimal("1.000"), Decimal("1.000")]
    assert _typed(spark, "int", "3", "3,0", "3.5") == [3, 3, None]


def test_typed_reads_dates_and_timestamps_as_colombian_time(spark):
    assert _typed(spark, "date", "2026-09-01", "01/09/2026", "2024-01-01 00:00:00", "32/09/2026") == [
        dt.date(2026, 9, 1), dt.date(2026, 9, 1), dt.date(2024, 1, 1), None]
    from pyspark.sql import functions as F
    df = spark.createDataFrame([(v,) for v in ["2026-07-23 08:29:52-05", "23/07/2026 08:29:52",
                                               "2026-07-23T08:29:52-05:00", "2026-07-23T13:29:52Z"]], "v string")
    utc = df.select(F.date_format(mod.typed(F.col("v"), "timestamp", "string"), "yyyy-MM-dd HH:mm:ss")).collect()
    assert {r[0] for r in utc} == {"2026-07-23 13:29:52"}


def test_typed_keeps_codes_as_text_with_their_zeros(spark):
    assert _typed(spark, "dane5", "5001", "05001", "5001.0", "Fuente: DANE") == ["05001", "05001", "05001", None]
    assert _typed(spark, "flag", "EMITIDA", "anulada", "E") == ["E", "A", "E"]
    assert _typed(spark, "boolean", "True", "false", "Si", "0", "quizás") == [True, False, True, False, None]
    assert _typed(spark, "time", "7:00", "21:00:00", "25 horas") == ["07:00:00", "21:00:00", None]
    assert _typed(spark, "code", " bog001 ") == ["BOG001"]


def test_rules_reject_then_drop_duplicates_then_keep_the_newest_version(spark):
    from pyspark.sql import functions as F
    rows = [  # cod_tienda, numero, estado, updated_at, total, _lote, _fecha_ingesta
        ("BOG001", "1", "E", "2026-01-01 10:00:00-05", "100,00", None, "2026-12-02"),       # Neon
        ("BOG001", "1", "E", "2026-01-01 10:00:00-05", "100.00", "lote_01", "2026-12-03"),  # exact duplicate
        ("BOG001", "2", "E", "2026-01-01 10:00:00-05", "50", None, "2026-12-02"),
        ("BOG001", "2", "A", "2026-02-01 10:00:00-05", "50", "lote_01", "2026-12-03"),     # annulled later: wins
        ("BOG001", None, "E", "2026-01-01 10:00:00-05", "10", "lote_01", "2026-12-03"),    # no key
        ("BOG001", "3", "E", "2026-01-01 10:00:00-05", "diez", "lote_01", "2026-12-03"),   # total does not parse
    ]
    bronze = spark.createDataFrame(rows, "tienda string, nro_factura string, estado string, fecha_modificacion string, "
                                         "vr_total string, _lote string, _fecha_ingesta string")
    bronze = bronze.select("*", F.lit("FV01").alias("prefijo"), F.col("fecha_modificacion").alias("fecha_hora"),
                           F.lit("lotes").alias("_origen"), F.lit("x").alias("_fuente")) \
                   .withColumn("_fecha_ingesta", F.col("_fecha_ingesta").cast("date"))
    df = mod.apply_rules(mod.add_derived(mod.to_typed(bronze, "factura", "test"), "factura", None, None), "factura")
    out = {(r.numero, r._motivo, r._dup, r._vieja, r.estado, r._lote) for r in df.collect()}
    assert out == {
        (1, None, False, False, "E", None), (1, None, True, False, "E", "lote_01"),
        (2, None, False, True, "E", None), (2, None, False, False, "A", "lote_01"),
        (None, "nulo:numero", False, False, "E", "lote_01"),
        (3, "tipo_invalido:total", False, False, "E", "lote_01"),
    }
    rejected = df.filter("_motivo is not null").select("_registro").collect()
    assert all('"tienda":"BOG001"' in r[0] for r in rejected)
