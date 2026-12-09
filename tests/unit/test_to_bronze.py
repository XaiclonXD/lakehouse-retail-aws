import importlib.util
import pathlib
from types import SimpleNamespace

import pytest

spec = importlib.util.spec_from_file_location(
    "to_bronze", pathlib.Path(__file__).parents[2] / "src/jobs/to_bronze/to_bronze.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

NEON = "landing/neon/clientes/ingest_date=2026-12-07/part-00000-a.snappy.parquet"
LOTE1 = "landing/lotes/lote=lote_01/ingest_date=2026-12-07/Detalle Factura.csv"
LOTE2 = "landing/lotes/lote=lote_02/ingest_date=2026-12-08/detalle_factura.jsonl"
CATALOGO = "landing/catalogos/ingest_date=2026-12-07/productos.csv"


def test_clean_name_gives_names_glue_and_athena_accept():
    assert mod.clean_name("Fecha de Venta") == "fecha_de_venta"
    assert mod.clean_name("Código Municipio (DANE)") == "codigo_municipio_dane"


def test_parse_key_takes_table_lote_and_day_from_the_path():
    assert mod.parse_key(NEON) == {"table": "neon_clientes", "origen": "neon", "lote": None, "day": "2026-12-07",
                                   "fmt": "parquet", "path": "landing/neon/clientes/ingest_date=2026-12-07/"}
    assert mod.parse_key(LOTE1) == {"table": "lotes_detalle_factura", "origen": "lotes", "lote": "lote_01",
                                    "day": "2026-12-07", "fmt": "csv", "path": LOTE1}
    assert mod.parse_key(LOTE2)["fmt"] == "json"
    assert mod.parse_key(CATALOGO)["table"] == "catalogos_productos"


@pytest.mark.parametrize("key", [
    "landing/lotes/detalle_factura.csv",                      # old flat layout
    "landing/lotes/lote=lote_01/detalle_factura.csv",         # old undated lote
    "landing/catalogos/productos.csv",                        # old undated catalog
    "landing/neon/clientes/ingest_date=2026-12-07/_SUCCESS",  # Spark marker
    "landing/catalogos/ingest_date=2026-12-07/notas.txt",     # unknown format
    "landing/catalogos/ingest_date=2026-13-40/productos.csv",  # not a date
    "bronze/x/ingest_date=2026-12-07/a.csv",
])
def test_parse_key_ignores_what_bronze_does_not_read(key):
    assert mod.parse_key(key) is None


def test_plan_keeps_the_day_range_and_reads_each_neon_folder_once():
    keys = [NEON, NEON.replace("00000-a", "00001-b"), LOTE1, LOTE2, CATALOGO]
    tables, pending = mod.plan(keys, "2026-12-07", "2026-12-07")
    assert pending == []
    assert sorted(tables) == ["catalogos_productos", "lotes_detalle_factura", "neon_clientes"]
    assert [u["path"] for u in tables["neon_clientes"]] == ["landing/neon/clientes/ingest_date=2026-12-07/"]
    assert [u["lote"] for u in tables["lotes_detalle_factura"]] == ["lote_01"]

    tables, _ = mod.plan(keys, "2026-12-07", "2026-12-08")  # reprocess range
    assert [u["lote"] for u in tables["lotes_detalle_factura"]] == ["lote_01", "lote_02"]


def test_plan_reports_an_xlsx_whose_csv_is_not_there_yet():
    book = "landing/catalogos/ingest_date=2026-12-07/festivos.xlsx"
    assert mod.plan([book], "2026-12-07", "2026-12-07")[1] == [book]
    converted = [book, book.replace(".xlsx", ".csv")]
    assert mod.plan(converted, "2026-12-07", "2026-12-07") == (
        {"catalogos_festivos": [mod.parse_key(converted[1])]}, [])
    multi_sheet = [book, book.replace(".xlsx", "__Hoja1.csv")]
    assert mod.plan(multi_sheet, "2026-12-07", "2026-12-07")[1] == []
    other_day = "landing/catalogos/ingest_date=2026-12-01/viejo.xlsx"
    assert mod.plan([other_day], "2026-12-07", "2026-12-07")[1] == []


def test_landing_keys_reads_every_page():
    pages = [{"Contents": [{"Key": "landing/a"}]}, {}, {"Contents": [{"Key": "landing/b"}]}]
    s3 = SimpleNamespace(get_paginator=lambda name: SimpleNamespace(paginate=lambda **k: pages))
    assert list(mod.landing_keys(s3, "b")) == ["landing/a", "landing/b"]


def test_load_refuses_a_range_that_ends_before_it_starts():
    with pytest.raises(ValueError):
        mod.load(None, [], "s3://b", "bronze_dev", "2026-12-08", "2026-12-07")


def test_read_unit_joins_lotes_by_column_name(tmp_path):
    """Local Spark: two lotes with columns in a different order, one CSV and one JSON Lines."""
    pyspark = pytest.importorskip("pyspark")
    lote1 = tmp_path / "landing/lotes/lote=lote_01/ingest_date=2026-12-07/detalle.csv"
    lote2 = tmp_path / "landing/lotes/lote=lote_02/ingest_date=2026-12-08/detalle.jsonl"
    lote1.parent.mkdir(parents=True)
    lote2.parent.mkdir(parents=True)
    lote1.write_text("Cantidad,Producto ID\n3,p1\n", encoding="utf-8")
    lote2.write_text('{"producto_id": "p2", "cantidad": 5, "nuevo": "x"}\n', encoding="utf-8")
    root = tmp_path.as_uri()
    keys = [p.relative_to(tmp_path).as_posix() for p in (lote1, lote2)]
    try:
        spark = pyspark.sql.SparkSession.builder.master("local[1]").getOrCreate()
        spark.read.text(f"{root}/{keys[0]}").count()  # Hadoop fails on Java 23+ (getSubject)
    except Exception as e:  # no Java, or one Hadoop does not support
        pytest.skip(f"no local Spark: {e}")

    frames = [mod.read_unit(spark, root, mod.parse_key(k)) for k in keys]
    rows = frames[0].unionByName(frames[1], allowMissingColumns=True).orderBy("_lote").collect()

    assert [(r.producto_id, r.cantidad, r.nuevo, r._lote, str(r._fecha_ingesta)) for r in rows] == [
        ("p1", "3", None, "lote_01", "2026-12-07"), ("p2", "5", "x", "lote_02", "2026-12-08")]
    assert all(r._origen == "lotes" and len(r._hash_registro) == 64 for r in rows)


def test_csv_options_sniffs_the_regional_export_of_lote_03():
    regional = "TIENDA;NOMBRE;VR_TOTAL\r\nBOG025;Ceiba Súper Marsella;87968,00\r\n".encode("cp1252")
    assert mod.csv_options(regional) == {"sep": ";", "encoding": "windows-1252"}
    assert mod.csv_options("cod_tienda,nombre\nBOG025,Súper\n".encode("utf-8")) == {"sep": ",", "encoding": "UTF-8"}
    # a UTF-8 character cut at the end of the sample is not taken for another encoding
    assert mod.csv_options("a,b\nSú".encode("utf-8")[:-1])["encoding"] == "UTF-8"
