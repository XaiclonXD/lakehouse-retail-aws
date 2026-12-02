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


def test_unknown_route_is_404():
    assert call("GET /nada")[0] == 404
