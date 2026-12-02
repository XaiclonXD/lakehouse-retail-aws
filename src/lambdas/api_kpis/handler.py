"""Dashboard API (behind API Gateway). Contract: docs/openapi.yaml.

PROVISIONAL: answers /kpis/ventas with fixed EXAMPLE figures in the exact contract shape, so the
front end can integrate before the Neon dw exists. The response carries the header
`X-Datos-De-Ejemplo: true` while that is so. The real implementation (parametrised SQL over the
dw aggregates with the read-only user) replaces build_ventas() once the dw is loaded (task F2).

Filters are validated here exactly as the contract says, so a bad request already gets the
contract's 400 and the front end can rely on it.
"""
import json
import re
import traceback
from datetime import date

# Always used with fullmatch: "$" also accepts a trailing newline, and "\d" matches digits of other
# alphabets; the contract allows only ASCII digits
DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
DEPARTAMENTO = re.compile(r"[0-9]{2}")
MAX_LEN = {"zona": 6, "formato_tienda": 10, "canal": 3}
FILTERS = ("desde", "hasta", "zona", "departamento", "formato_tienda", "canal")


class ParametroInvalido(ValueError):
    pass


def _response(status, body, example=False):
    headers = {"content-type": "application/json; charset=utf-8", "cache-control": "no-store"}
    if example:
        headers["x-datos-de-ejemplo"] = "true"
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


def build_ventas(filters):
    """EXAMPLE figures with the contract's shape (docs/openapi.yaml, /kpis/ventas)."""
    con_canal = filters["canal"] is not None  # fact_metas has no channel: meta is null when filtering by canal
    return {
        "filtros": filters,
        "kpis": {"venta_neta": 1200000000, "num_facturas": 48000, "ticket_promedio": 25000, "unidades_por_ticket": 3.4},
        "cumplimiento": {
            "venta_real": 1200000000,
            "meta": None if con_canal else 1160000000,
            "razon": None if con_canal else 1.0345,
        },
        "evolucion_mensual": [
            {"mes": "2026-07", "venta_real": 560000000, "meta": None if con_canal else 550000000},
            {"mes": "2026-08", "venta_real": 640000000, "meta": None if con_canal else 610000000},
        ],
    }


def handler(event, context):
    route = (event or {}).get("routeKey", "")
    try:
        if route == "GET /health":
            return _response(200, {"estado": "ok"})
        if route == "GET /kpis/ventas":
            return _response(200, build_ventas(parse_filters(event.get("queryStringParameters"))), example=True)
        return _error(404, "no_encontrado", "La ruta no existe.")
    except ParametroInvalido as e:
        return _error(400, "parametro_invalido", str(e))
    except Exception:  # never leak internals to a public client; the traceback goes to CloudWatch
        traceback.print_exc()
        return _error(500, "error_interno", "Ocurrió un error inesperado. Intenta de nuevo más tarde.")
