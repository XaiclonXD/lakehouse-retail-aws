"""api_kpis: routing, contract shape and filter validation. No AWS needed."""
import importlib.util
import json
import pathlib

ROOT = pathlib.Path(__file__).parents[2]
spec = importlib.util.spec_from_file_location("api_kpis", ROOT / "src/lambdas/api_kpis/handler.py")
api = importlib.util.module_from_spec(spec)
spec.loader.exec_module(api)


def call(route, params=None):
    r = api.handler({"routeKey": route, "queryStringParameters": params}, None)
    return r["statusCode"], json.loads(r["body"]), r["headers"]


def test_health():
    assert call("GET /health")[:2] == (200, {"estado": "ok"})


def test_ventas_has_the_contract_shape_and_is_flagged_as_example():
    status, body, headers = call("GET /kpis/ventas", {"desde": "2026-07-01", "hasta": "2026-08-31"})
    assert status == 200
    assert set(body) == {"filtros", "kpis", "cumplimiento", "evolucion_mensual"}
    assert set(body["kpis"]) == {"venta_neta", "num_facturas", "ticket_promedio", "unidades_por_ticket"}
    assert body["filtros"]["desde"] == "2026-07-01" and body["filtros"]["canal"] is None
    assert headers["x-datos-de-ejemplo"] == "true"


def test_meta_is_null_when_filtering_by_canal():
    _, body, _ = call("GET /kpis/ventas", {"canal": "DOM"})
    assert body["cumplimiento"]["meta"] is None and body["evolucion_mensual"][0]["meta"] is None


def test_departamento_keeps_leading_zero_as_text():
    _, body, _ = call("GET /kpis/ventas", {"departamento": "05"})
    assert body["filtros"]["departamento"] == "05"


def test_invalid_filters_get_the_contract_400():
    for params in ({"desde": "01/07/2026"}, {"desde": "2026-02-30"}, {"desde": "2026-09-01", "hasta": "2026-07-01"},
                   {"departamento": "5"}, {"canal": "DEMASIADO"},
                   # "$" would have accepted a trailing newline; fullmatch must not
                   {"departamento": "05\n"}, {"desde": "2026-07-01\n"}, {"hasta": "2026-07-01\n"},
                   # digits of other alphabets are not ASCII digits
                   {"departamento": "٠٥"}, {"desde": "٢٠٢٦-07-01"}):
        status, body, _ = call("GET /kpis/ventas", params)
        assert status == 400 and body["error"]["codigo"] == "parametro_invalido", params


def test_tiendas_has_the_contract_shape():
    status, body, headers = call("GET /kpis/tiendas", {"desde": "2026-07-01"})
    assert status == 200
    assert set(body) == {"filtros", "tiendas"}
    campos = {"cod_tienda", "nombre", "estado", "formato_tienda", "cod_zona", "zona", "cod_municipio",
              "municipio", "cod_departamento", "departamento", "area_venta_m2", "venta_neta", "meta",
              "cumplimiento", "venta_por_m2", "horario"}
    for t in body["tiendas"]:
        assert set(t) == campos
        assert t["cod_departamento"] == t["cod_municipio"][:2]
        assert len(t["horario"]) == 7
    assert headers["x-datos-de-ejemplo"] == "true"


def test_tiendas_without_area_has_null_venta_por_m2():
    _, body, _ = call("GET /kpis/tiendas")
    sin_area = [t for t in body["tiendas"] if t["area_venta_m2"] is None]
    assert sin_area and all(t["venta_por_m2"] is None for t in sin_area)


def test_tiendas_meta_is_null_when_filtering_by_canal():
    _, body, _ = call("GET /kpis/tiendas", {"canal": "DOM"})
    assert all(t["meta"] is None and t["cumplimiento"] is None for t in body["tiendas"])


def test_territorio_has_the_contract_shape_and_codes_stay_text():
    status, body, headers = call("GET /kpis/territorio")
    assert status == 200
    assert set(body) == {"filtros", "departamentos", "municipios"}
    for d in body["departamentos"]:
        assert set(d) == {"cod_departamento", "nombre", "venta_neta"}
    for m in body["municipios"]:
        assert set(m) == {"cod_municipio", "nombre", "cod_departamento", "venta_neta"}
        assert len(m["cod_municipio"]) == 5 and m["cod_departamento"] == m["cod_municipio"][:2]
    assert any(m["cod_municipio"].startswith("0") for m in body["municipios"])  # el cero inicial se conserva
    assert headers["x-datos-de-ejemplo"] == "true"


def test_territorio_department_totals_match_their_municipalities():
    _, body, _ = call("GET /kpis/territorio")
    for d in body["departamentos"]:
        suma = sum(m["venta_neta"] for m in body["municipios"] if m["cod_departamento"] == d["cod_departamento"])
        assert d["venta_neta"] == suma


def test_territorio_ignores_the_departamento_filter():
    _, body, _ = call("GET /kpis/territorio", {"departamento": "05"})
    assert body["filtros"]["departamento"] is None
    assert len(body["departamentos"]) > 1  # el mapa muestra todos los departamentos


def test_canales_pagos_has_the_contract_shape():
    status, body, headers = call("GET /kpis/canales-pagos")
    assert status == 200
    assert set(body) == {"filtros", "canales", "medios_pago"}
    for fila in body["canales"] + body["medios_pago"]:
        assert set(fila) == {"codigo", "nombre", "venta_neta", "participacion"}
        assert len(fila["codigo"]) <= 3 and 0 <= fila["participacion"] <= 1
    assert headers["x-datos-de-ejemplo"] == "true"


def test_canales_pagos_participations_add_up_to_one():
    _, body, _ = call("GET /kpis/canales-pagos")
    for lista in (body["canales"], body["medios_pago"]):
        assert abs(sum(fila["participacion"] for fila in lista) - 1) < 0.001


def test_canales_pagos_ignores_the_canal_filter():
    _, body, _ = call("GET /kpis/canales-pagos", {"canal": "DOM"})
    assert body["filtros"]["canal"] is None
    assert len(body["canales"]) > 1


def test_horas_pico_has_the_contract_shape():
    status, body, headers = call("GET /kpis/horas-pico")
    assert status == 200
    assert set(body) == {"filtros", "tipo_dia", "cod_tienda", "celdas"}
    assert body["tipo_dia"] == "normal" and body["cod_tienda"] is None  # valores por defecto
    for c in body["celdas"]:
        assert set(c) == {"dia_semana", "hora", "venta_neta"}
        assert 1 <= c["dia_semana"] <= 7 and 0 <= c["hora"] <= 23
    assert headers["x-datos-de-ejemplo"] == "true"


def test_horas_pico_festivo_and_tienda_are_echoed():
    _, normal, _ = call("GET /kpis/horas-pico")
    _, festivo, _ = call("GET /kpis/horas-pico", {"tipo_dia": "festivo", "cod_tienda": "T001"})
    assert festivo["tipo_dia"] == "festivo" and festivo["cod_tienda"] == "T001"
    assert sum(c["venta_neta"] for c in festivo["celdas"]) < sum(c["venta_neta"] for c in normal["celdas"])


def test_horas_pico_ignores_the_canal_filter():
    _, body, _ = call("GET /kpis/horas-pico", {"canal": "DOM"})
    assert body["filtros"]["canal"] is None


def test_horas_pico_invalid_params_get_the_contract_400():
    for params in ({"tipo_dia": "feriado"}, {"tipo_dia": "Normal"}, {"cod_tienda": "T" * 11}):
        status, body, _ = call("GET /kpis/horas-pico", params)
        assert status == 400 and body["error"]["codigo"] == "parametro_invalido", params


def test_productos_has_the_contract_shape():
    status, body, headers = call("GET /kpis/productos")
    assert status == 200
    assert set(body) == {"filtros", "categorias", "marcas", "participacion_marca_propia"}
    for c in body["categorias"]:
        assert set(c) == {"nombre", "venta_neta", "participacion"}
    for m in body["marcas"]:
        assert set(m) == {"nombre", "venta_neta", "participacion", "es_marca_propia"}
    assert 0 <= body["participacion_marca_propia"] <= 1
    assert headers["x-datos-de-ejemplo"] == "true"


def test_productos_categories_add_up_to_one():
    _, body, _ = call("GET /kpis/productos")
    assert abs(sum(c["participacion"] for c in body["categorias"]) - 1) < 0.001


def test_productos_brands_are_the_top_ten_sorted_by_sales():
    _, body, _ = call("GET /kpis/productos")
    ventas = [m["venta_neta"] for m in body["marcas"]]
    assert len(ventas) <= 10 and ventas == sorted(ventas, reverse=True)


def test_productos_accepts_the_canal_filter():
    _, body, _ = call("GET /kpis/productos", {"canal": "DOM"})
    assert body["filtros"]["canal"] == "DOM"


def test_unknown_route_is_404():
    assert call("GET /nada")[0] == 404
