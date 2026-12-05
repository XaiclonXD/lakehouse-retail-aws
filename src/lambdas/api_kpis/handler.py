"""Dashboard API (behind API Gateway). Contract: docs/openapi.yaml.

PROVISIONAL: answers the endpoints of the contract with fixed EXAMPLE figures in the exact contract shape, so the
front end can integrate before the Neon dw exists. The response carries the header
`X-Datos-De-Ejemplo: true` while that is so. The real implementation (parametrised SQL over the
dw aggregates with the read-only user) replaces build_*() once the dw is loaded (task F2).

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


# Filtros que admite cada endpoint (docs/openapi.yaml); el resto viaja en null
TODOS = ("desde", "hasta", "zona", "departamento", "formato_tienda", "canal")
ADMITE = {
    "tiendas": TODOS,
    "territorio": ("desde", "hasta", "zona", "formato_tienda", "canal"),
    "canales-pagos": ("desde", "hasta", "zona", "departamento", "formato_tienda"),
    "horas-pico": ("desde", "hasta", "zona", "departamento", "formato_tienda"),
    "productos": TODOS,
}


def aplicar(filters, endpoint):
    """Deja solo los filtros que el endpoint admite; los demás quedan en None."""
    return {k: (v if k in ADMITE[endpoint] else None) for k, v in filters.items()}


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


def _horario(apertura, cierre, es_24h=False):
    """Mismo horario los siete días (ejemplo). Si es_24h, las horas van en null."""
    return [
        {
            "dia_semana": d,
            "hora_apertura": None if es_24h else apertura,
            "hora_cierre": None if es_24h else cierre,
            "es_24h": es_24h,
        }
        for d in range(1, 8)
    ]


def build_tiendas(filters):
    """EXAMPLE figures with the contract's shape (docs/openapi.yaml, /kpis/tiendas)."""
    f = aplicar(filters, "tiendas")
    con_canal = f["canal"] is not None  # fact_metas has no channel: meta is null when filtering by canal
    ejemplo = [
        # cod, nombre, formato, cod_zona, zona, cod_municipio, municipio, departamento, area_m2, venta, meta, horario
        ("T001", "Bucaramanga Cabecera", "HIPER", "Z03", "Nororiente", "68001", "Bucaramanga", "Santander",
         2400, 120000000, 115000000, _horario("08:00", "21:00")),
        ("T012", "Pamplona", "EXPR", "Z03", "Nororiente", "54518", "Pamplona", "Norte de Santander",
         None, 12000000, 12500000, _horario(None, None, es_24h=True)),
        ("T020", "Medellín El Poblado", "SUPER", "Z01", "Noroccidente", "05001", "Medellín", "Antioquia",
         1800, 90000000, 100000000, _horario("07:00", "22:00")),
    ]
    tiendas = []
    for cod, nombre, formato, cod_zona, zona, cod_mun, mun, dep, area, venta, meta, horario in ejemplo:
        meta = None if con_canal else meta
        tiendas.append({
            "cod_tienda": cod,
            "nombre": nombre,
            "estado": "A",
            "formato_tienda": formato,
            "cod_zona": cod_zona,
            "zona": zona,
            "cod_municipio": cod_mun,
            "municipio": mun,
            "cod_departamento": cod_mun[:2],  # los 2 primeros dígitos del código DANE del municipio
            "departamento": dep,
            "area_venta_m2": area,
            "venta_neta": venta,
            "meta": meta,
            "cumplimiento": round(venta / meta, 4) if meta else None,
            "venta_por_m2": round(venta / area) if area else None,
            "horario": horario,
        })
    return {"filtros": f, "tiendas": tiendas}


def build_territorio(filters):
    """EXAMPLE figures with the contract's shape (docs/openapi.yaml, /kpis/territorio)."""
    f = aplicar(filters, "territorio")  # este endpoint no recibe `departamento`
    municipios = [
        {"cod_municipio": "05001", "nombre": "Medellín", "cod_departamento": "05", "venta_neta": 210000000},
        {"cod_municipio": "11001", "nombre": "Bogotá", "cod_departamento": "11", "venta_neta": 330000000},
        {"cod_municipio": "54518", "nombre": "Pamplona", "cod_departamento": "54", "venta_neta": 12000000},
        {"cod_municipio": "68001", "nombre": "Bucaramanga", "cod_departamento": "68", "venta_neta": 120000000},
        {"cod_municipio": "68276", "nombre": "Floridablanca", "cod_departamento": "68", "venta_neta": 65000000},
    ]
    nombres = {"05": "Antioquia", "11": "Bogotá D.C.", "54": "Norte de Santander", "68": "Santander"}
    por_departamento = {}
    for m in municipios:
        cod = m["cod_departamento"]
        por_departamento[cod] = por_departamento.get(cod, 0) + m["venta_neta"]
    departamentos = [
        {"cod_departamento": cod, "nombre": nombres[cod], "venta_neta": venta}
        for cod, venta in sorted(por_departamento.items())
    ]
    return {"filtros": f, "departamentos": departamentos, "municipios": municipios}


def _con_participacion(items):
    """[(codigo, nombre, venta_neta)] -> lista del contrato, con participacion = venta / total."""
    total = sum(venta for _, _, venta in items)
    return [
        {
            "codigo": codigo,
            "nombre": nombre,
            "venta_neta": venta,
            "participacion": round(venta / total, 4) if total else 0,
        }
        for codigo, nombre, venta in items
    ]


def build_canales_pagos(filters):
    """EXAMPLE figures with the contract's shape (docs/openapi.yaml, /kpis/canales-pagos)."""
    f = aplicar(filters, "canales-pagos")  # agg_pagos_dia no tiene canal: este endpoint no recibe `canal`
    canales = [
        ("TFI", "Tienda física", 936000000),
        ("DOM", "Domicilio", 168000000),
        ("WEB", "Web y app", 96000000),
    ]
    medios_pago = [
        ("TCR", "Tarjeta crédito", 336000000),
        ("TDB", "Tarjeta débito", 348000000),
        ("EFE", "Efectivo", 276000000),
        ("PSE", "Transferencia / PSE", 168000000),
        ("BON", "Bono o tarjeta regalo", 72000000),
    ]
    return {"filtros": f, "canales": _con_participacion(canales), "medios_pago": _con_participacion(medios_pago)}


# Forma del ejemplo: peso por hora (picos a las 12 y a las 18) y factor por día de la semana (1 = lunes)
HORA_PESO = {8: 1, 9: 2, 10: 3, 11: 4, 12: 6, 13: 5, 14: 3, 15: 3, 16: 4, 17: 6, 18: 8, 19: 7, 20: 5, 21: 2}
DIA_FACTOR = {1: 1.0, 2: 1.0, 3: 1.0, 4: 1.1, 5: 1.3, 6: 1.6, 7: 1.4}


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


def build_horas_pico(filters, tipo_dia, cod_tienda):
    """EXAMPLE figures with the contract's shape (docs/openapi.yaml, /kpis/horas-pico)."""
    f = aplicar(filters, "horas-pico")  # agg_ventas_hora no tiene canal: este endpoint no recibe `canal`
    escala = 1.2 if tipo_dia == "festivo" else 1.0
    if cod_tienda is not None:
        escala /= 20  # una sola tienda vende mucho menos que todas juntas
    celdas = [
        {"dia_semana": dia, "hora": hora, "venta_neta": round(peso * 700000 * DIA_FACTOR[dia] * escala)}
        for dia in range(1, 8)
        for hora, peso in HORA_PESO.items()
    ]
    return {"filtros": f, "tipo_dia": tipo_dia, "cod_tienda": cod_tienda, "celdas": celdas}


def build_productos(filters):
    """EXAMPLE figures with the contract's shape (docs/openapi.yaml, /kpis/productos)."""
    f = aplicar(filters, "productos")  # agg_ventas_categoria y agg_ventas_marca admiten los seis filtros
    total = 1200000000
    categorias = [
        ("Abarrotes", 288000000),
        ("Lácteos y huevos", 168000000),
        ("Frutas y verduras", 156000000),
        ("Carnes y pescados", 144000000),
        ("Aseo del hogar", 120000000),
        ("Bebidas", 120000000),
        ("Cuidado personal", 96000000),
        ("Otros", 108000000),
    ]
    marcas = [
        # nombre, venta_neta, es_marca_propia
        ("Marca propia Casa Verde", 228000000, True),
        ("Marca propia Casa Verde Hogar", 132000000, True),
        ("Alpina", 96000000, False),
        ("Colanta", 84000000, False),
        ("Postobón", 72000000, False),
        ("Familia", 60000000, False),
        ("Nestlé", 60000000, False),
        ("Colgate-Palmolive", 48000000, False),
    ]
    principales = sorted(marcas, key=lambda m: m[1], reverse=True)[:10]  # el contrato admite máximo 10
    return {
        "filtros": f,
        "categorias": [
            {"nombre": n, "venta_neta": v, "participacion": round(v / total, 4)} for n, v in categorias
        ],
        "marcas": [
            {"nombre": n, "venta_neta": v, "participacion": round(v / total, 4), "es_marca_propia": propia}
            for n, v, propia in principales
        ],
        "participacion_marca_propia": round(sum(v for _, v, propia in marcas if propia) / total, 4),
    }


def handler(event, context):
    route = (event or {}).get("routeKey", "")
    try:
        if route == "GET /health":
            return _response(200, {"estado": "ok"})
        if route == "GET /kpis/ventas":
            return _response(200, build_ventas(parse_filters(event.get("queryStringParameters"))), example=True)
        if route == "GET /kpis/tiendas":
            return _response(200, build_tiendas(parse_filters(event.get("queryStringParameters"))), example=True)
        if route == "GET /kpis/territorio":
            return _response(200, build_territorio(parse_filters(event.get("queryStringParameters"))), example=True)
        if route == "GET /kpis/canales-pagos":
            return _response(200, build_canales_pagos(parse_filters(event.get("queryStringParameters"))), example=True)
        if route == "GET /kpis/horas-pico":
            params = event.get("queryStringParameters")
            filters = parse_filters(params)
            tipo_dia, cod_tienda = parse_horas_pico(params)
            return _response(200, build_horas_pico(filters, tipo_dia, cod_tienda), example=True)
        if route == "GET /kpis/productos":
            return _response(200, build_productos(parse_filters(event.get("queryStringParameters"))), example=True)
        return _error(404, "no_encontrado", "La ruta no existe.")
    except ParametroInvalido as e:
        return _error(400, "parametro_invalido", str(e))
    except Exception:  # never leak internals to a public client; the traceback goes to CloudWatch
        traceback.print_exc()
        return _error(500, "error_interno", "Ocurrió un error inesperado. Intenta de nuevo más tarde.")
