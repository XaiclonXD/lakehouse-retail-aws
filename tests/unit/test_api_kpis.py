"""api_kpis without a database: routing, filter validation, how filters reach the SQL, the rules of
the contract (meta null with canal, zeros when there is no data) and the reconnection to the dw.
The queries themselves run against a real dw in tests/integration/test_api_dw.py."""
import importlib.util
import json
import pathlib
import sys
import types
from decimal import Decimal

ROOT = pathlib.Path(__file__).parents[2]
spec = importlib.util.spec_from_file_location("api_kpis", ROOT / "src/lambdas/api_kpis/handler.py")
api = importlib.util.module_from_spec(spec)
spec.loader.exec_module(api)


class FakeDw:
    """Stands in for api.run: records each query and answers by the table it reads."""

    def __init__(self, answers=None):
        self.queries = []
        self.answers = answers or {}

    def __call__(self, sql, **params):
        self.queries.append((sql, params))
        if "MIN(fecha_sk), MAX(fecha_sk)" in sql:
            return [self.answers.get("periodo", (20260701, 20260831))]
        for key, rows in self.answers.items():
            if key in sql:
                return rows
        return []

    def sql_on(self, table):
        return [(sql, params) for sql, params in self.queries if f"dw.{table} a" in sql]


def call(route, params=None, dw=None, monkeypatch=None):
    if monkeypatch is not None:
        monkeypatch.setattr(api, "run", dw or FakeDw())
    r = api.handler({"routeKey": route, "queryStringParameters": params}, None)
    return r["statusCode"], json.loads(r["body"]), r["headers"]


def test_health_does_not_touch_the_dw(monkeypatch):
    dw = FakeDw()
    assert call("GET /health", dw=dw, monkeypatch=monkeypatch)[:2] == (200, {"estado": "ok"})
    assert dw.queries == []


def test_no_example_header_any_more(monkeypatch):
    _, _, headers = call("GET /kpis/ventas", monkeypatch=monkeypatch)
    assert "x-datos-de-ejemplo" not in headers


def test_invalid_filters_get_the_contract_400_before_any_query(monkeypatch):
    dw = FakeDw()
    monkeypatch.setattr(api, "run", dw)
    for params in ({"desde": "01/07/2026"}, {"desde": "2026-02-30"}, {"desde": "2026-09-01", "hasta": "2026-07-01"},
                   {"departamento": "5"}, {"canal": "DEMASIADO"},
                   # "$" would have accepted a trailing newline; fullmatch must not
                   {"departamento": "05\n"}, {"desde": "2026-07-01\n"}, {"hasta": "2026-07-01\n"},
                   # digits of other alphabets are not ASCII digits
                   {"departamento": "٠٥"}, {"desde": "٢٠٢٦-07-01"}):
        status, body, _ = call("GET /kpis/ventas", params)
        assert status == 400 and body["error"]["codigo"] == "parametro_invalido", params
    assert dw.queries == []


def test_horas_pico_invalid_params_get_the_contract_400(monkeypatch):
    monkeypatch.setattr(api, "run", FakeDw())
    for params in ({"tipo_dia": "feriado"}, {"tipo_dia": "Normal"}, {"cod_tienda": "T" * 11}):
        status, body, _ = call("GET /kpis/horas-pico", params)
        assert status == 400 and body["error"]["codigo"] == "parametro_invalido", params


def test_filters_are_sql_parameters_on_natural_codes(monkeypatch):
    dw = FakeDw()
    params = {"desde": "2026-07-01", "hasta": "2026-08-31", "zona": "ZORI", "departamento": "05",
              "formato_tienda": "SUPER", "canal": "TIE"}
    call("GET /kpis/ventas", params, dw, monkeypatch)
    sql, sent = dw.sql_on("agg_ventas_dia")[0]
    assert sent == {"desde_sk": 20260701, "hasta_sk": 20260831, "zona": "ZORI", "departamento": "05",
                    "formato_tienda": "SUPER", "canal": "TIE"}
    for value in params.values():  # never concatenated into the SQL
        assert value not in sql
    assert "t.cod_zona = :zona" in sql and "c.cod_canal = :canal" in sql and "_sk = :" not in sql
    assert not any("MIN(fecha_sk)" in q for q, _ in dw.queries)  # both ends given: no lookup


def test_missing_period_ends_come_from_the_sales(monkeypatch):
    dw = FakeDw({"periodo": (20250101, 20260902)})
    call("GET /kpis/ventas", {"hasta": "2026-06-30"}, dw, monkeypatch)
    _, sent = dw.sql_on("agg_ventas_dia")[0]
    assert (sent["desde_sk"], sent["hasta_sk"]) == (20250101, 20260630)


def test_ventas_figures_and_rounding(monkeypatch):
    dw = FakeDw({
        "COALESCE(SUM(a.venta_neta), 0)": [(Decimal("1000000.50"), 40, Decimal("130.000"))],
        "dw.agg_ventas_dia a WHERE": [(202607, Decimal("400000.25")), (202608, Decimal("600000.25"))],
        "dw.fact_metas a": [(202607, Decimal("500000.00")), (202608, Decimal("500000.00")),
                            (202609, Decimal("100000.00"))],
    })
    status, body, _ = call("GET /kpis/ventas", {"desde": "2026-07-01", "hasta": "2026-09-30"}, dw, monkeypatch)
    assert status == 200
    assert body["kpis"] == {"venta_neta": 1000000, "num_facturas": 40, "ticket_promedio": 25000,
                            "unidades_por_ticket": 3.25}
    assert body["cumplimiento"] == {"venta_real": 1000000, "meta": 1100000, "razon": 0.9091}
    # one element per month, also a month with a goal and no sales yet
    assert body["evolucion_mensual"] == [
        {"mes": "2026-07", "venta_real": 400000, "meta": 500000},
        {"mes": "2026-08", "venta_real": 600000, "meta": 500000},
        {"mes": "2026-09", "venta_real": 0, "meta": 100000},
    ]


def test_meta_is_null_and_not_queried_when_filtering_by_canal(monkeypatch):
    dw = FakeDw({"COALESCE(SUM(a.venta_neta), 0)": [(Decimal("10"), 1, Decimal("1"))],
                 "dw.agg_ventas_dia a WHERE": [(202607, Decimal("10"))]})
    _, body, _ = call("GET /kpis/ventas", {"canal": "DOM"}, dw, monkeypatch)
    assert body["cumplimiento"]["meta"] is None and body["cumplimiento"]["razon"] is None
    assert body["evolucion_mensual"] == [{"mes": "2026-07", "venta_real": 10, "meta": None}]
    assert dw.sql_on("fact_metas") == []


def test_no_data_is_200_with_zeros_and_empty_lists(monkeypatch):
    dw = FakeDw({"periodo": (None, None), "COALESCE(SUM(a.venta_neta), 0)": [(Decimal(0), 0, Decimal(0))]})
    monkeypatch.setattr(api, "run", dw)
    status, body, _ = call("GET /kpis/ventas")
    assert status == 200
    assert body["kpis"] == {"venta_neta": 0, "num_facturas": 0, "ticket_promedio": 0, "unidades_por_ticket": 0}
    assert body["cumplimiento"] == {"venta_real": 0, "meta": None, "razon": None}
    assert body["evolucion_mensual"] == []
    for route, lists in (("GET /kpis/tiendas", ["tiendas"]), ("GET /kpis/territorio", ["departamentos", "municipios"]),
                         ("GET /kpis/canales-pagos", ["canales", "medios_pago"]), ("GET /kpis/horas-pico", ["celdas"]),
                         ("GET /kpis/productos", ["categorias", "marcas"])):
        status, body, _ = call(route)
        assert status == 200 and all(body[k] == [] for k in lists), route
    assert body["participacion_marca_propia"] == 0


def test_endpoints_without_canal_ignore_it(monkeypatch):
    dw = FakeDw()
    monkeypatch.setattr(api, "run", dw)
    for route in ("GET /kpis/canales-pagos", "GET /kpis/horas-pico"):
        dw.queries.clear()
        _, body, _ = call(route, {"canal": "DOM"})
        assert body["filtros"]["canal"] is None
        assert all("canal" not in params for _, params in dw.queries), route


def test_territorio_ignores_departamento_and_adds_up_municipalities(monkeypatch):
    dw = FakeDw({"dw.dim_tienda t ON": [("05001", "Medellín", "Antioquia", Decimal("100.4")),
                                        ("05088", "Bello", "Antioquia", Decimal("50.4")),
                                        ("68001", "Bucaramanga", "Santander", Decimal("70"))]})
    _, body, _ = call("GET /kpis/territorio", {"departamento": "05"}, dw, monkeypatch)
    assert body["filtros"]["departamento"] is None
    assert all("departamento" not in params for _, params in dw.queries)
    assert body["departamentos"] == [{"cod_departamento": "05", "nombre": "Antioquia", "venta_neta": 151},
                                     {"cod_departamento": "68", "nombre": "Santander", "venta_neta": 70}]
    assert body["municipios"][0] == {"cod_municipio": "05001", "nombre": "Medellín", "cod_departamento": "05",
                                     "venta_neta": 100}


def test_tiendas_rules(monkeypatch):
    dw = FakeDw({
        "FROM dw.dim_tienda t LEFT JOIN": [
            (1, "ACA001", "Acacías", "A", "SUPER", "ZORI", "Oriente", "50006", "Acacías", "Meta",
             Decimal("2000.00"), Decimal("1000000"), Decimal("800000")),
            (2, "SIN001", "Sin área", "A", "EXPRESS", "ZORI", "Oriente", "05001", "Medellín", "Antioquia",
             None, Decimal("0"), None),
        ],
        "dw.dim_tienda_horario h": [(1, 1, "08:00", "21:00", False), (1, 7, None, None, True)],
    })
    _, body, _ = call("GET /kpis/tiendas", None, dw, monkeypatch)
    a, b = body["tiendas"]
    assert a["area_venta_m2"] == 2000 and a["venta_por_m2"] == 500 and a["cumplimiento"] == 1.25
    assert a["cod_departamento"] == "50" and a["horario"][1] == {"dia_semana": 7, "hora_apertura": None,
                                                                 "hora_cierre": None, "es_24h": True}
    assert b["area_venta_m2"] is None and b["venta_por_m2"] is None and b["meta"] is None
    assert b["cumplimiento"] is None and b["horario"] == [] and b["cod_departamento"] == "05"


def test_tiendas_with_canal_has_no_goal(monkeypatch):
    dw = FakeDw()
    call("GET /kpis/tiendas", {"canal": "DOM"}, dw, monkeypatch)
    assert not any("fact_metas" in sql for sql, _ in dw.queries)


def test_productos_top_ten_and_own_brand_share(monkeypatch):
    marcas = [(f"M{i:02d}", i == 0, Decimal(100 - i)) for i in range(15)]  # M00 is the own brand
    dw = FakeDw({"dw.agg_ventas_categoria a": [("Aseo", Decimal("75")), ("Bebidas", Decimal("25"))],
                 "dw.agg_ventas_marca a": marcas})
    _, body, _ = call("GET /kpis/productos", {"canal": "TIE"}, dw, monkeypatch)
    assert body["filtros"]["canal"] == "TIE"
    assert [c["participacion"] for c in body["categorias"]] == [0.75, 0.25]
    assert [m["nombre"] for m in body["marcas"]] == [f"M{i:02d}" for i in range(10)]
    total = sum(100 - i for i in range(15))
    assert body["marcas"][0]["participacion"] == round(100 / total, 4)  # share of all brands, not of the top 10
    assert body["participacion_marca_propia"] == round(100 / total, 4)


def test_horas_pico_sends_festivo_and_tienda(monkeypatch):
    dw = FakeDw({"dw.agg_ventas_hora a": [(1, 12, Decimal("10.6"))]})
    _, body, _ = call("GET /kpis/horas-pico", {"tipo_dia": "festivo", "cod_tienda": "ACA001"}, dw, monkeypatch)
    assert body["tipo_dia"] == "festivo" and body["cod_tienda"] == "ACA001"
    assert body["celdas"] == [{"dia_semana": 1, "hora": 12, "venta_neta": 11}]
    _, sent = dw.sql_on("agg_ventas_hora")[0]
    assert sent["festivo"] is True and sent["cod_tienda"] == "ACA001"


def test_a_dw_failure_is_the_contract_500_without_details(monkeypatch, capsys):
    def broken(sql, **params):
        raise RuntimeError("password authentication failed for user api_lectura at ep-secret-host")
    monkeypatch.setattr(api, "run", broken)
    status, body, _ = call("GET /kpis/ventas")
    assert status == 500 and body["error"]["codigo"] == "error_interno"
    assert "api_lectura" not in json.dumps(body) and "ep-secret-host" in capsys.readouterr().err  # only in the log


def test_unknown_route_is_404(monkeypatch):
    assert call("GET /nada", monkeypatch=monkeypatch)[0] == 404


# --------------------------------------------------------------------- connection to the dw --

class FakeConn:
    def __init__(self, fail_with=None):
        self.fail_with, self.closed, self.queries = fail_with, False, []

    def run(self, sql, **params):
        self.queries.append(sql)
        if self.fail_with is not None:
            raise self.fail_with
        return [("ok",)]

    def close(self):
        self.closed = True


def fake_pg8000(monkeypatch):
    class InterfaceError(Exception):
        pass

    class DatabaseError(Exception):
        pass
    native = types.SimpleNamespace(InterfaceError=InterfaceError, DatabaseError=DatabaseError)
    monkeypatch.setitem(sys.modules, "pg8000", types.SimpleNamespace(native=native))
    monkeypatch.setitem(sys.modules, "pg8000.native", native)
    return native


def test_a_dropped_connection_is_retried_once_on_a_new_one(monkeypatch):
    native = fake_pg8000(monkeypatch)
    dead, fresh = FakeConn(native.InterfaceError("network error")), FakeConn()
    monkeypatch.setattr(api, "_conn", dead)
    monkeypatch.setattr(api, "_connect", lambda: fresh)
    assert api.run("SELECT 1") == [("ok",)]
    assert dead.closed and api._conn is fresh


def test_neon_shutting_the_connection_down_is_retried(monkeypatch):
    native = fake_pg8000(monkeypatch)
    dead = FakeConn(native.DatabaseError({"C": "57P01", "M": "terminating connection due to administrator command"}))
    monkeypatch.setattr(api, "_conn", dead)
    monkeypatch.setattr(api, "_connect", lambda: FakeConn())
    assert api.run("SELECT 1") == [("ok",)]


def test_a_wrong_query_is_not_retried(monkeypatch):
    native = fake_pg8000(monkeypatch)
    conn = FakeConn(native.DatabaseError({"C": "42P01", "M": 'relation "dw.x" does not exist'}))
    monkeypatch.setattr(api, "_conn", conn)
    monkeypatch.setattr(api, "_connect", lambda: (_ for _ in ()).throw(AssertionError("must not reconnect")))
    try:
        api.run("SELECT * FROM dw.x")
        raise AssertionError("expected the DatabaseError")
    except native.DatabaseError:
        pass
    assert len(conn.queries) == 1 and api._conn is conn


def test_the_secret_must_be_configured(monkeypatch):
    monkeypatch.delenv("DW_SECRET_ID", raising=False)
    monkeypatch.setitem(sys.modules, "boto3", types.SimpleNamespace())
    fake_pg8000(monkeypatch)
    try:
        api._connect()
        raise AssertionError("expected an error")
    except RuntimeError as e:
        assert "DW_SECRET_ID" in str(e)
