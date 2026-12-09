"""Dashboard API (behind API Gateway). Contract: docs/openapi.yaml; where each field comes from:
docs/contrato_datos.md section 6.

Every KPI is parametrised SQL over the aggregates and dimensions of the Neon dw, read with the
read-only role api_lectura (secret DW_SECRET_ID, read at run time). TLS is mandatory and the
certificate is verified. Filters are validated here exactly as the contract says, so a bad request
gets the contract's 400 before any query.

Rules shared by every endpoint:
  - The period is fecha_sk BETWEEN desde AND hasta (aaaammdd: the primary key of every aggregate
    starts with fecha_sk). A missing end is the first or last date with sales.
  - zona, departamento, formato_tienda and canal filter by the natural codes of dim_tienda and
    dim_canal, never by a surrogate key: those are renumbered on every load.
  - Store and territory lists leave out the member -1 (DESCONOCIDO); totals keep it.
  - Pesos have no decimals; ratios and shares have 4.
"""
import json
import os
import re
import ssl
import traceback
from datetime import date
from decimal import Decimal

# Always used with fullmatch: "$" also accepts a trailing newline, and "\d" matches digits of other
# alphabets; the contract allows only ASCII digits
DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
DEPARTAMENTO = re.compile(r"[0-9]{2}")
MAX_LEN = {"zona": 6, "formato_tienda": 10, "canal": 3}
FILTERS = ("desde", "hasta", "zona", "departamento", "formato_tienda", "canal")
MAX_MARCAS = 10  # the contract returns the top 10 brands

CONNECT_TIMEOUT = 8  # seconds; a suspended Neon compute takes a moment to wake up
STATEMENT_TIMEOUT_MS = 8000  # below the Lambda timeout, so a slow query fails with a log, not a kill


class ParametroInvalido(ValueError):
    pass


def _response(status, body):
    headers = {"content-type": "application/json; charset=utf-8", "cache-control": "no-store"}
    return {"statusCode": status, "headers": headers, "body": json.dumps(body, ensure_ascii=False)}


def _error(status, codigo, mensaje):
    return _response(status, {"error": {"codigo": codigo, "mensaje": mensaje}})


def parse_filters(params):
    """Query string -> filters dict (missing = None), validated against the contract."""
    params = params or {}
    f = {k: (params.get(k) or None) for k in FILTERS}
    for k in ("desde", "hasta"):
        if f[k] is not None:
            if not DATE.fullmatch(f[k]):
                raise ParametroInvalido(f"'{k}' debe tener el formato YYYY-MM-DD.")
            try:
                date.fromisoformat(f[k])
            except ValueError:
                raise ParametroInvalido(f"'{k}' no es una fecha válida.") from None
    if f["desde"] and f["hasta"] and f["desde"] > f["hasta"]:
        raise ParametroInvalido("'desde' no puede ser posterior a 'hasta'.")
    if f["departamento"] is not None and not DEPARTAMENTO.fullmatch(f["departamento"]):
        raise ParametroInvalido("'departamento' debe ser un código DANE de 2 dígitos, como \"05\".")
    for k, n in MAX_LEN.items():
        if f[k] is not None and len(f[k]) > n:
            raise ParametroInvalido(f"'{k}' admite como máximo {n} caracteres.")
    return f


# Filtros que admite cada endpoint (docs/openapi.yaml); el resto viaja en null
TODOS = ("desde", "hasta", "zona", "departamento", "formato_tienda", "canal")
ADMITE = {
    "ventas": TODOS,
    "tiendas": TODOS,
    "territorio": ("desde", "hasta", "zona", "formato_tienda", "canal"),
    "canales-pagos": ("desde", "hasta", "zona", "departamento", "formato_tienda"),
    "horas-pico": ("desde", "hasta", "zona", "departamento", "formato_tienda"),
    "productos": TODOS,
}


def aplicar(filters, endpoint):
    """Deja solo los filtros que el endpoint admite; los demás quedan en None."""
    return {k: (v if k in ADMITE[endpoint] else None) for k, v in filters.items()}


def parse_horas_pico(params):
    """Parámetros propios de /kpis/horas-pico: (tipo_dia, cod_tienda), validados contra el contrato."""
    params = params or {}
    tipo_dia = params.get("tipo_dia") or "normal"
    if tipo_dia not in ("normal", "festivo"):
        raise ParametroInvalido("'tipo_dia' debe ser \"normal\" o \"festivo\".")
    cod_tienda = params.get("cod_tienda") or None
    if cod_tienda is not None and len(cod_tienda) > 10:
        raise ParametroInvalido("'cod_tienda' admite como máximo 10 caracteres.")
    return tipo_dia, cod_tienda


# ------------------------------------------------------------------------------- the dw --

_conn = None


def _connect():
    """A TLS connection to the dw with the read-only role of the secret DW_SECRET_ID."""
    import boto3
    import pg8000.native

    secret_id = os.environ.get("DW_SECRET_ID")
    if not secret_id:
        raise RuntimeError("DW_SECRET_ID is not set")
    secret = json.loads(boto3.client("secretsmanager").get_secret_value(SecretId=secret_id)["SecretString"])
    missing = [k for k in ("host", "username", "password") if not secret.get(k)]
    if missing:
        raise RuntimeError(f"secret {secret_id} has no {', '.join(missing)}: is NEON_DW_API_CREDENTIALS set?")
    conn = pg8000.native.Connection(
        user=secret["username"], password=secret["password"], host=secret["host"],
        port=int(secret.get("port") or 5432), database=secret.get("dbname") or "neondb",
        ssl_context=ssl.create_default_context(),  # sslmode=require, with the certificate verified
        timeout=CONNECT_TIMEOUT, application_name="api_kpis")
    conn.run(f"SET statement_timeout = {STATEMENT_TIMEOUT_MS}")
    return conn


def _broken_connection(error):
    """True when the connection is gone (Neon suspended the compute, the network dropped): worth a
    new connection. A wrong query is not."""
    import pg8000.native

    if isinstance(error, (pg8000.native.InterfaceError, OSError)):
        return True
    if isinstance(error, pg8000.native.DatabaseError) and error.args and isinstance(error.args[0], dict):
        code = error.args[0].get("C", "")
        return code.startswith("08") or code.startswith("57P")  # connection exception, admin shutdown
    return False


def run(sql, **params):
    """Runs a query on the dw and returns its rows. The connection is kept between invocations of a
    warm Lambda; if it was closed meanwhile, the query is retried once on a new one."""
    global _conn
    for attempt in (1, 2):
        if _conn is None:
            _conn = _connect()
        try:
            return _conn.run(sql, **params)
        except Exception as e:
            if attempt == 2 or not _broken_connection(e):
                raise
            try:
                _conn.close()
            except Exception:
                pass
            _conn = None
    raise AssertionError("unreachable")


# ------------------------------------------------------------------------------ helpers --

def _sk(day):
    """'2026-07-01' -> 20260701, the fecha_sk of dim_fecha."""
    return int(day.replace("-", ""))


def _pesos(value):
    """COP without decimals (the contract's Pesos)."""
    return int(round(Decimal(value or 0)))


def _razon(num, den):
    """num / den with 4 decimals, or None when there is nothing to divide by."""
    if num is None or not den:
        return None
    return float(round(Decimal(num) / Decimal(den), 4))


def _numero(value):
    """A NUMERIC of the dw as a JSON number: whole values without '.0'."""
    if value is None:
        return None
    value = Decimal(value)
    return int(value) if value == value.to_integral_value() else float(value)


def _periodo(f):
    """(desde_sk, hasta_sk) of the query. A missing end is the first or last date with sales, as the
    contract says (fact_metas goes on past the last sale, so it does not set the period)."""
    desde = _sk(f["desde"]) if f["desde"] else None
    hasta = _sk(f["hasta"]) if f["hasta"] else None
    if desde is None or hasta is None:
        primera, ultima = run("SELECT MIN(fecha_sk), MAX(fecha_sk) FROM dw.agg_ventas_dia")[0]
        desde = desde if desde is not None else (primera or 0)
        hasta = hasta if hasta is not None else (ultima or 0)
    return desde, hasta


def _filtro_tienda(f, alias="t", cod_tienda=None):
    """Conditions on dim_tienda for the filters zona, departamento, formato_tienda (and cod_tienda)."""
    cond, params = [], {}
    if f.get("zona"):
        cond.append(f"{alias}.cod_zona = :zona")
        params["zona"] = f["zona"]
    if f.get("departamento"):
        cond.append(f"LEFT({alias}.cod_municipio_dane, 2) = :departamento")
        params["departamento"] = f["departamento"]
    if f.get("formato_tienda"):
        cond.append(f"{alias}.formato = :formato_tienda")
        params["formato_tienda"] = f["formato_tienda"]
    if cod_tienda:
        cond.append(f"{alias}.cod_tienda = :cod_tienda")
        params["cod_tienda"] = cod_tienda
    return cond, params


def _where(f, periodo, alias="a", canal=True, cod_tienda=None):
    """WHERE of a query on a fact or aggregate (alias a): period, store filters and channel."""
    cond = [f"{alias}.fecha_sk BETWEEN :desde_sk AND :hasta_sk"]
    params = {"desde_sk": periodo[0], "hasta_sk": periodo[1]}
    tienda, tienda_params = _filtro_tienda(f, "t", cod_tienda)
    if tienda:
        cond.append(f"{alias}.tienda_sk IN (SELECT t.tienda_sk FROM dw.dim_tienda t WHERE {' AND '.join(tienda)})")
        params.update(tienda_params)
    if canal and f.get("canal"):
        cond.append(f"{alias}.canal_sk IN (SELECT c.canal_sk FROM dw.dim_canal c WHERE c.cod_canal = :canal)")
        params["canal"] = f["canal"]
    return " AND ".join(cond), params


def _con_participacion(items):
    """[(codigo, nombre, venta_neta)] -> lista del contrato, con participacion = venta / total."""
    total = sum(Decimal(venta or 0) for _, _, venta in items)
    return [{"codigo": codigo, "nombre": nombre, "venta_neta": _pesos(venta),
             "participacion": _razon(venta, total) or 0}
            for codigo, nombre, venta in items]


# ---------------------------------------------------------------------------- endpoints --

def build_ventas(filters):
    """/kpis/ventas: agg_ventas_dia (venta, facturas, unidades) and fact_metas (meta)."""
    f = aplicar(filters, "ventas")
    periodo = _periodo(f)
    where, params = _where(f, periodo)
    venta, facturas, unidades = run(
        f"SELECT COALESCE(SUM(a.venta_neta), 0), COALESCE(SUM(a.num_facturas), 0), COALESCE(SUM(a.unidades), 0) "
        f"FROM dw.agg_ventas_dia a WHERE {where}", **params)[0]
    por_mes = dict(run(f"SELECT a.fecha_sk / 100, SUM(a.venta_neta) FROM dw.agg_ventas_dia a WHERE {where} "
                       f"GROUP BY 1", **params))
    con_canal = f["canal"] is not None  # fact_metas has no channel: meta is null when filtering by canal
    metas = {}
    if not con_canal:
        where_meta, params_meta = _where(f, periodo, canal=False)
        metas = dict(run(f"SELECT a.fecha_sk / 100, SUM(a.meta_venta) FROM dw.fact_metas a WHERE {where_meta} "
                         f"GROUP BY 1", **params_meta))
    meta = sum(metas.values()) if metas else None
    return {
        "filtros": f,
        "kpis": {
            "venta_neta": _pesos(venta),
            "num_facturas": int(facturas),
            "ticket_promedio": _pesos(Decimal(venta) / facturas) if facturas else 0,
            "unidades_por_ticket": float(round(Decimal(unidades) / facturas, 2)) if facturas else 0,
        },
        "cumplimiento": {"venta_real": _pesos(venta), "meta": None if meta is None else _pesos(meta),
                         "razon": _razon(venta, meta)},
        "evolucion_mensual": [
            {"mes": f"{mes // 100:04d}-{mes % 100:02d}", "venta_real": _pesos(por_mes.get(mes)),
             "meta": None if mes not in metas else _pesos(metas[mes])}
            for mes in sorted(set(por_mes) | set(metas))
        ],
    }


def build_tiendas(filters):
    """/kpis/tiendas: every store that passes the filters, with its sales, goal and schedule."""
    f = aplicar(filters, "tiendas")
    periodo = _periodo(f)
    where, params = _where(f, periodo)
    tienda, _ = _filtro_tienda(f, "t")
    con_canal = f["canal"] is not None
    if con_canal:
        metas_sql = "SELECT NULL::integer AS tienda_sk, NULL::numeric AS meta WHERE false"
    else:
        where_meta, _ = _where(f, periodo, canal=False)  # its parameters are a subset of params
        metas_sql = f"SELECT a.tienda_sk, SUM(a.meta_venta) AS meta FROM dw.fact_metas a WHERE {where_meta} GROUP BY 1"
    filas = run(
        "SELECT t.tienda_sk, t.cod_tienda, t.nombre, t.estado, t.formato, t.cod_zona, t.zona, "
        "t.cod_municipio_dane, t.municipio, t.departamento, t.area_venta_m2, COALESCE(v.venta, 0), m.meta "
        "FROM dw.dim_tienda t "
        f"LEFT JOIN (SELECT a.tienda_sk, SUM(a.venta_neta) AS venta FROM dw.agg_ventas_dia a WHERE {where} "
        "GROUP BY 1) v ON v.tienda_sk = t.tienda_sk "
        f"LEFT JOIN ({metas_sql}) m ON m.tienda_sk = t.tienda_sk "
        f"WHERE {' AND '.join(['t.tienda_sk > 0'] + tienda)} ORDER BY t.cod_tienda", **params)
    horarios = {}
    tienda_h, params_h = _filtro_tienda(f, "t")
    for tienda_sk, dia, apertura, cierre, es_24h in run(
            "SELECT h.tienda_sk, h.dia_semana, to_char(h.hora_apertura, 'HH24:MI'), "
            "to_char(h.hora_cierre, 'HH24:MI'), h.es_24h "
            "FROM dw.dim_tienda_horario h JOIN dw.dim_tienda t ON t.tienda_sk = h.tienda_sk "
            f"WHERE {' AND '.join(['t.tienda_sk > 0'] + tienda_h)} ORDER BY h.tienda_sk, h.dia_semana",
            **params_h):
        horarios.setdefault(tienda_sk, []).append(
            {"dia_semana": dia, "hora_apertura": apertura, "hora_cierre": cierre, "es_24h": es_24h})
    tiendas = []
    for (tienda_sk, cod, nombre, estado, formato, cod_zona, zona, cod_mun, municipio, departamento, area,
         venta, meta) in filas:
        tiendas.append({
            "cod_tienda": cod,
            "nombre": nombre,
            "estado": estado,
            "formato_tienda": formato,
            "cod_zona": cod_zona,
            "zona": zona,
            "cod_municipio": cod_mun,
            "municipio": municipio,
            "cod_departamento": cod_mun[:2],  # los 2 primeros dígitos del código DANE del municipio
            "departamento": departamento,
            "area_venta_m2": _numero(area),
            "venta_neta": _pesos(venta),
            "meta": None if meta is None else _pesos(meta),
            "cumplimiento": _razon(venta, meta),
            "venta_por_m2": _pesos(Decimal(venta) / area) if area else None,
            "horario": horarios.get(tienda_sk, []),
        })
    return {"filtros": f, "tiendas": tiendas}


def build_territorio(filters):
    """/kpis/territorio: sales by municipality and department (no `departamento` filter)."""
    f = aplicar(filters, "territorio")
    where, params = _where(f, _periodo(f))
    filas = run(
        "SELECT t.cod_municipio_dane, t.municipio, t.departamento, SUM(a.venta_neta) "
        "FROM dw.agg_ventas_dia a JOIN dw.dim_tienda t ON t.tienda_sk = a.tienda_sk "
        f"WHERE t.tienda_sk > 0 AND {where} GROUP BY 1, 2, 3 ORDER BY 1", **params)
    municipios, departamentos = [], {}
    for cod_mun, municipio, departamento, venta in filas:
        municipios.append({"cod_municipio": cod_mun, "nombre": municipio, "cod_departamento": cod_mun[:2],
                           "venta_neta": _pesos(venta)})
        nombre, suma = departamentos.get(cod_mun[:2], (departamento, Decimal(0)))
        departamentos[cod_mun[:2]] = (nombre, suma + venta)
    return {
        "filtros": f,
        # the department adds its municipalities, so the map and the list always agree
        "departamentos": [{"cod_departamento": cod, "nombre": nombre, "venta_neta": _pesos(venta)}
                          for cod, (nombre, venta) in sorted(departamentos.items())],
        "municipios": municipios,
    }


def build_canales_pagos(filters):
    """/kpis/canales-pagos: agg_ventas_dia by channel, agg_pagos_dia by payment method (no `canal`)."""
    f = aplicar(filters, "canales-pagos")
    where, params = _where(f, _periodo(f))
    canales = run("SELECT c.cod_canal, c.nombre, SUM(a.venta_neta) FROM dw.agg_ventas_dia a "
                  "JOIN dw.dim_canal c ON c.canal_sk = a.canal_sk "
                  f"WHERE {where} GROUP BY 1, 2 ORDER BY 3 DESC, 1", **params)
    medios = run("SELECT m.cod_medio_pago, m.nombre, SUM(a.valor) FROM dw.agg_pagos_dia a "
                 "JOIN dw.dim_medio_pago m ON m.medio_pago_sk = a.medio_pago_sk "
                 f"WHERE {where} GROUP BY 1, 2 ORDER BY 3 DESC, 1", **params)
    return {"filtros": f, "canales": _con_participacion(canales), "medios_pago": _con_participacion(medios)}


def build_horas_pico(filters, tipo_dia, cod_tienda):
    """/kpis/horas-pico: agg_ventas_hora by day of the week and hour, normal days or holidays."""
    f = aplicar(filters, "horas-pico")
    where, params = _where(f, _periodo(f), cod_tienda=cod_tienda)
    filas = run("SELECT d.dia_semana, a.hora_sk, SUM(a.venta_neta) FROM dw.agg_ventas_hora a "
                "JOIN dw.dim_fecha d ON d.fecha_sk = a.fecha_sk "
                f"WHERE d.es_festivo = :festivo AND {where} "
                "GROUP BY 1, 2 HAVING SUM(a.venta_neta) > 0 ORDER BY 1, 2",
                festivo=(tipo_dia == "festivo"), **params)
    return {"filtros": f, "tipo_dia": tipo_dia, "cod_tienda": cod_tienda,
            "celdas": [{"dia_semana": dia, "hora": hora, "venta_neta": _pesos(venta)} for dia, hora, venta in filas]}


def build_productos(filters):
    """/kpis/productos: agg_ventas_categoria (categories) and agg_ventas_marca (top brands, own brand)."""
    f = aplicar(filters, "productos")
    where, params = _where(f, _periodo(f))
    categorias = run(f"SELECT a.categoria, SUM(a.venta_neta) FROM dw.agg_ventas_categoria a WHERE {where} "
                     "GROUP BY 1 ORDER BY 2 DESC, 1", **params)
    marcas = run(f"SELECT a.marca, BOOL_OR(a.es_marca_propia), SUM(a.venta_neta) FROM dw.agg_ventas_marca a "
                 f"WHERE {where} GROUP BY 1 ORDER BY 3 DESC, 1", **params)
    total_categorias = sum(Decimal(v) for _, v in categorias)
    total_marcas = sum(Decimal(v) for _, _, v in marcas)
    propia = sum(Decimal(v) for _, es_propia, v in marcas if es_propia)
    return {
        "filtros": f,
        "categorias": [{"nombre": n, "venta_neta": _pesos(v), "participacion": _razon(v, total_categorias) or 0}
                       for n, v in categorias],
        "marcas": [{"nombre": n, "venta_neta": _pesos(v), "participacion": _razon(v, total_marcas) or 0,
                    "es_marca_propia": es_propia}
                   for n, es_propia, v in marcas[:MAX_MARCAS]],
        "participacion_marca_propia": _razon(propia, total_marcas) or 0,
    }


def handler(event, context):
    route = (event or {}).get("routeKey", "")
    try:
        if route == "GET /health":
            return _response(200, {"estado": "ok"})
        params = event.get("queryStringParameters")
        if route == "GET /kpis/ventas":
            return _response(200, build_ventas(parse_filters(params)))
        if route == "GET /kpis/tiendas":
            return _response(200, build_tiendas(parse_filters(params)))
        if route == "GET /kpis/territorio":
            return _response(200, build_territorio(parse_filters(params)))
        if route == "GET /kpis/canales-pagos":
            return _response(200, build_canales_pagos(parse_filters(params)))
        if route == "GET /kpis/horas-pico":
            filters = parse_filters(params)
            tipo_dia, cod_tienda = parse_horas_pico(params)
            return _response(200, build_horas_pico(filters, tipo_dia, cod_tienda))
        if route == "GET /kpis/productos":
            return _response(200, build_productos(parse_filters(params)))
        return _error(404, "no_encontrado", "La ruta no existe.")
    except ParametroInvalido as e:
        return _error(400, "parametro_invalido", str(e))
    except Exception:  # never leak internals to a public client; the traceback goes to CloudWatch
        traceback.print_exc()
        return _error(500, "error_interno", "Ocurrió un error inesperado. Intenta de nuevo más tarde.")
