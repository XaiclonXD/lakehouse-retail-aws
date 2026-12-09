"""api_kpis against a real dw loaded by load_serving, with the read-only role (as the Lambda does).

Skipped unless DW_TEST_URL is set, for example a local Postgres loaded with the lab's gold:
    DW_TEST_URL=postgresql://api_lectura:<password>@127.0.0.1:55432/dw_test pytest tests/integration
The figures are not fixed: the test checks that every endpoint adds up to the same total as
agg_ventas_dia, and that each filter narrows the result consistently across endpoints.
"""
import importlib.util
import json
import os
import pathlib
import ssl
from urllib.parse import unquote, urlparse

import pytest

URL = os.environ.get("DW_TEST_URL")
pytestmark = pytest.mark.skipif(not URL, reason="DW_TEST_URL is not set")

ROOT = pathlib.Path(__file__).parents[2]
spec = importlib.util.spec_from_file_location("api_kpis_dw", ROOT / "src/lambdas/api_kpis/handler.py")
api = importlib.util.module_from_spec(spec)
spec.loader.exec_module(api)

TOLERANCIA = 50  # pesos: each item is rounded on its own, so a sum of items may differ by a few


@pytest.fixture(scope="module", autouse=True)
def conexion():
    import pg8000.native

    u = urlparse(URL)
    tls = ssl.create_default_context()
    if u.hostname in ("127.0.0.1", "localhost"):  # the local test server has a self-signed certificate
        tls.check_hostname, tls.verify_mode = False, ssl.CERT_NONE
    api._conn = pg8000.native.Connection(user=unquote(u.username), password=unquote(u.password or ""),
                                         host=u.hostname, port=u.port or 5432, database=u.path.lstrip("/"),
                                         ssl_context=tls, timeout=10)
    yield
    api._conn.close()
    api._conn = None


def get(route, **params):
    r = api.handler({"routeKey": f"GET /kpis/{route}", "queryStringParameters": params or None}, None)
    body = json.loads(r["body"])
    assert r["statusCode"] == 200, body
    return body


@pytest.fixture(scope="module")
def total():
    return get("ventas")["kpis"]["venta_neta"]


def cerca(a, b):
    return abs(a - b) <= TOLERANCIA


def test_the_role_is_read_only():
    import pg8000.native

    with pytest.raises(pg8000.native.DatabaseError):
        api.run("DELETE FROM dw.dim_canal")


def test_ventas(total):
    body = get("ventas")
    assert total > 0 and body["kpis"]["num_facturas"] > 0
    assert cerca(sum(m["venta_real"] for m in body["evolucion_mensual"]), total)
    assert body["cumplimiento"]["meta"] is not None
    meses = [m["mes"] for m in body["evolucion_mensual"]]
    assert meses == sorted(meses) and len(set(meses)) == len(meses)


def test_every_endpoint_adds_up_to_the_same_total(total):
    tiendas = get("tiendas")["tiendas"]
    territorio = get("territorio")
    canales_pagos = get("canales-pagos")
    productos = get("productos")
    horas = [c["venta_neta"] for t in ("normal", "festivo") for c in get("horas-pico", tipo_dia=t)["celdas"]]
    assert cerca(sum(t["venta_neta"] for t in tiendas), total)
    assert cerca(sum(d["venta_neta"] for d in territorio["departamentos"]), total)
    assert cerca(sum(c["venta_neta"] for c in canales_pagos["canales"]), total)
    assert cerca(sum(m["venta_neta"] for m in canales_pagos["medios_pago"]), total)  # payments = sales
    assert cerca(sum(c["venta_neta"] for c in productos["categorias"]), total)
    assert cerca(sum(horas), total)


def test_tiendas_shape_and_schedules():
    tiendas = get("tiendas")["tiendas"]
    assert tiendas and all(t["cod_tienda"] != "DESCONOCIDO" for t in tiendas)
    for t in tiendas:
        assert t["cod_departamento"] == t["cod_municipio"][:2] and len(t["cod_municipio"]) == 5
        for h in t["horario"]:
            assert 1 <= h["dia_semana"] <= 7
            for hora in (h["hora_apertura"], h["hora_cierre"]):
                assert hora is None or (len(hora) == 5 and hora[2] == ":")
    assert any(t["horario"] for t in tiendas)


def test_territorio_departments_match_their_municipalities():
    body = get("territorio")
    for d in body["departamentos"]:
        suma = sum(m["venta_neta"] for m in body["municipios"] if m["cod_departamento"] == d["cod_departamento"])
        assert cerca(d["venta_neta"], suma)


def test_filters_agree_across_endpoints(total):
    canales = {c["codigo"]: c["venta_neta"] for c in get("canales-pagos")["canales"]}
    codigo, venta = max(canales.items(), key=lambda kv: kv[1])
    con_canal = get("ventas", canal=codigo)
    assert cerca(con_canal["kpis"]["venta_neta"], venta) and con_canal["cumplimiento"]["meta"] is None
    assert cerca(sum(c["venta_neta"] for c in get("productos", canal=codigo)["categorias"]), venta)

    departamentos = {d["cod_departamento"]: d["venta_neta"] for d in get("territorio")["departamentos"]}
    cod, venta_dep = max(departamentos.items(), key=lambda kv: kv[1])
    assert cerca(get("ventas", departamento=cod)["kpis"]["venta_neta"], venta_dep)
    assert all(t["cod_departamento"] == cod for t in get("tiendas", departamento=cod)["tiendas"])

    tienda = max(get("tiendas")["tiendas"], key=lambda t: t["venta_neta"])
    zona = get("ventas", zona=tienda["cod_zona"])["kpis"]["venta_neta"]
    assert tienda["venta_neta"] <= zona < total or len(departamentos) == 1
    una = get("horas-pico", cod_tienda=tienda["cod_tienda"])
    assert una["cod_tienda"] == tienda["cod_tienda"] and una["celdas"]


def test_period_narrows_and_months_follow_it():
    body = get("ventas", desde="2025-03-01", hasta="2025-04-30")
    assert [m["mes"] for m in body["evolucion_mensual"]] == ["2025-03", "2025-04"]
    assert body["filtros"]["desde"] == "2025-03-01"


def test_productos_top_brands():
    body = get("productos")
    ventas = [m["venta_neta"] for m in body["marcas"]]
    assert 0 < len(ventas) <= 10 and ventas == sorted(ventas, reverse=True)
    assert 0 <= body["participacion_marca_propia"] <= 1
    assert abs(sum(c["participacion"] for c in body["categorias"]) - 1) < 0.01
