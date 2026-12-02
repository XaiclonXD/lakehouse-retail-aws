import importlib.util
import pathlib
from types import SimpleNamespace

spec = importlib.util.spec_from_file_location(
    "to_bronze", pathlib.Path(__file__).parents[2] / "src/jobs/to_bronze/to_bronze.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


def fake_glue(pages):
    return SimpleNamespace(get_paginator=lambda name: SimpleNamespace(paginate=lambda DatabaseName: pages))


def test_clean_name_gives_names_glue_and_athena_accept():
    assert mod.clean_name("Fecha de Venta") == "fecha_de_venta"
    assert mod.clean_name("Código Municipio (DANE)") == "codigo_municipio_dane"
    assert mod.clean_name("ventas_lote-01.csv") == "ventas_lote_01_csv"


def test_origin_and_lote_come_from_the_landing_path():
    assert mod.origin("s3://b/landing/neon/clientes/") == "neon"
    assert mod.origin("s3://b/landing/lotes/lote=lote_02/") == "lotes"
    assert mod.lote_from_location("s3://b/landing/lotes/lote=lote_02/") == "lote_02"
    assert mod.lote_from_location("s3://b/landing/catalogos/") is None


def test_landing_tables_keeps_readable_formats_across_pages():
    pages = [
        {"TableList": [{"Name": "clientes", "Parameters": {"classification": "parquet"}},
                       {"Name": "raro", "Parameters": {"classification": "UNKNOWN"}}]},
        {"TableList": [{"Name": "lotes", "Parameters": {"classification": "csv"}},
                       {"Name": "sin_params"}]},
    ]
    assert [t["Name"] for t in mod.landing_tables(fake_glue(pages), "landing_dev")] == ["clientes", "lotes"]
