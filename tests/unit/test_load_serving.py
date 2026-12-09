import importlib.util
import pathlib

import pytest

spec = importlib.util.spec_from_file_location(
    "load_serving", pathlib.Path(__file__).parents[2] / "src/jobs/load_serving/load_serving.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


def test_staging_starts_empty_and_has_every_table_without_constraints():
    statements = mod.create_staging()
    assert statements[:2] == ["DROP SCHEMA IF EXISTS dw_carga CASCADE", "CREATE SCHEMA dw_carga"]
    creates = statements[2:]
    assert [s.split()[2] for s in creates] == [f"dw_carga.{t}" for t in mod.DW]
    assert not any("PRIMARY KEY" in s or "REFERENCES" in s for s in creates)
    horario = next(s for s in creates if "dim_tienda_horario" in s)
    assert "hora_apertura TIME," in horario and "es_24h BOOLEAN NOT NULL" in horario


def test_primary_keys_come_before_the_foreign_keys_that_need_them():
    statements = mod.add_constraints()
    kinds = ["PRIMARY KEY" in s for s in statements]
    assert kinds == sorted(kinds, reverse=True)  # every PK, then every FK
    assert len([k for k in kinds if k]) == len(mod.DW)


def test_every_foreign_key_points_to_the_key_of_a_dimension():
    for table, spec in mod.DW.items():
        columns = [c for c, _, _ in spec["columns"]]
        assert set(spec["pk"]) <= set(columns), table
        for column, ref in spec.get("fks", []):
            assert column in columns, (table, column)
            assert mod.DW[ref]["pk"] == [column], (table, ref)
            assert list(mod.DW).index(ref) < list(mod.DW).index(table), "dimensions are created first"


def test_serving_has_what_the_api_reads_but_not_the_atomic_facts():
    assert {"agg_ventas_dia", "agg_ventas_hora", "agg_ventas_categoria", "agg_ventas_marca", "agg_pagos_dia",
            "fact_metas", "dim_fecha", "dim_hora", "dim_tienda", "dim_tienda_horario", "dim_canal",
            "dim_medio_pago"} <= set(mod.DW)
    assert "fact_ventas" not in mod.DW and "fact_pagos" not in mod.DW
    # the client document never leaves gold, and gold never had it
    assert not {"numero_documento", "nombres", "email", "celular"} & {
        c for c, _, _ in mod.DW["dim_cliente"]["columns"]}


def test_swap_replaces_dw_and_grants_read_only_when_there_is_a_role():
    assert mod.swap() == ["DROP SCHEMA IF EXISTS dw CASCADE", "ALTER SCHEMA dw_carga RENAME TO dw"]
    with_role = mod.swap("api_lectura")
    assert with_role[2:] == ["GRANT USAGE ON SCHEMA dw TO api_lectura",
                             "GRANT SELECT ON ALL TABLES IN SCHEMA dw TO api_lectura"]


@pytest.mark.parametrize("name", ["api; DROP TABLE x", "Api", "", None, "a-b"])
def test_role_names_from_arguments_must_be_plain_identifiers(name):
    with pytest.raises(ValueError):
        mod.ident(name)


def test_the_jdbc_url_must_use_tls():
    url = "jdbc:postgresql://h:5432/dw?sslmode=require"
    assert mod.jdbc_url(url) == url + "&stringtype=unspecified&reWriteBatchedInserts=true"
    with pytest.raises(ValueError):
        mod.jdbc_url("jdbc:postgresql://h:5432/dw")
