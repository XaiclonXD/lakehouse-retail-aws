import json
import os
from datetime import date

# --- Configuración (variables de entorno que pone Terraform) -----------------
MOCK = os.environ.get("USE_MOCK", "0") == "1"
SECRET_ID = os.environ.get("DW_SECRET_ID", "lakehouse-retail/dev/neon-dw")

# Nombres de tablas y columnas del dw en UN solo lugar. Están por confirmar con Didier.
T_VENTAS = "dw.agg_ventas_dia"   # fecha, cod_tienda, cod_canal, categoria, valor_neto, num_facturas, unidades
T_METAS = "dw.fact_metas"        # cod_tienda, mes (primer día del mes), valor_meta
T_TIENDA = "dw.dim_tienda"       # cod_tienda, cod_zona, formato, cod_municipio_dane

_conn = None  # se reutiliza entre invocaciones


def _respuesta(status, cuerpo):
    return {
        "statusCode": status,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(cuerpo, ensure_ascii=False),
    }


def _error(status, codigo, mensaje):
    return _respuesta(status, {"error": {"codigo": codigo, "mensaje": mensaje}})


# --- Validación de parámetros -------------------------------------------------
class ParametroInvalido(Exception):
    pass


def _fecha(valor, nombre):
    if valor is None:
        return None
    try:
        return date.fromisoformat(valor)
    except ValueError:
        raise ParametroInvalido(f"El parámetro '{nombre}' debe ser una fecha con formato YYYY-MM-DD.")


def _texto(valor, nombre, max_len, solo_digitos=False):
    if valor is None:
        return None
    if len(valor) > max_len or (solo_digitos and not (valor.isdigit() and len(valor) == max_len)):
        raise ParametroInvalido(f"El parámetro '{nombre}' no es válido.")
    return valor


def leer_filtros(qs):
    f = {
        "desde": _fecha(qs.get("desde"), "desde"),
        "hasta": _fecha(qs.get("hasta"), "hasta"),
        "zona": _texto(qs.get("zona"), "zona", 6),
        "departamento": _texto(qs.get("departamento"), "departamento", 2, solo_digitos=True),
        "formato_tienda": _texto(qs.get("formato_tienda"), "formato_tienda", 10),
        "canal": _texto(qs.get("canal"), "canal", 3),
    }
    if f["desde"] and f["hasta"] and f["desde"] > f["hasta"]:
        raise ParametroInvalido("'desde' no puede ser posterior a 'hasta'.")
    return f


# --- Consulta al dw (SQL parametrizado: los valores NUNCA se concatenan) -------
def _conectar():
    global _conn
    if _conn is None:
        import boto3
        import pg8000.native

        s = json.loads(
            boto3.client("secretsmanager").get_secret_value(SecretId=SECRET_ID)["SecretString"]
        )
        _conn = pg8000.native.Connection(
            user=s["username"], password=s["password"], host=s["host"],
            port=int(s.get("port", 5432)), database=s["dbname"], ssl_context=True,
        )
    return _conn


def _where(f, con_canal=True):
    """Devuelve (texto_where, parametros). Solo se concatenan nombres fijos, no valores."""
    cond, p = [], {}
    if f["desde"]:
        cond.append("a.fecha >= :desde"); p["desde"] = f["desde"]
    if f["hasta"]:
        cond.append("a.fecha <= :hasta"); p["hasta"] = f["hasta"]
    if f["zona"]:
        cond.append("t.cod_zona = :zona"); p["zona"] = f["zona"]
    if f["departamento"]:
        cond.append("LEFT(t.cod_municipio_dane, 2) = :departamento"); p["departamento"] = f["departamento"]
    if f["formato_tienda"]:
        cond.append("t.formato = :formato"); p["formato"] = f["formato_tienda"]
    if con_canal and f["canal"]:
        cond.append("a.cod_canal = :canal"); p["canal"] = f["canal"]
    return (" WHERE " + " AND ".join(cond)) if cond else "", p


def _num(x):
    return float(x) if x is not None else 0


def consultar_ventas(f):
    c = _conectar()
    where, p = _where(f)
    base = f"FROM {T_VENTAS} a JOIN {T_TIENDA} t ON t.cod_tienda = a.cod_tienda{where}"

    v, nf, u = c.run(
        f"SELECT COALESCE(SUM(a.valor_neto),0), COALESCE(SUM(a.num_facturas),0), "
        f"COALESCE(SUM(a.unidades),0) {base}", **p)[0]
    por_mes = c.run(
        f"SELECT to_char(a.fecha,'YYYY-MM'), SUM(a.valor_neto) {base} GROUP BY 1 ORDER BY 1", **p)

    # La meta no tiene canal: si se filtra por canal, no hay meta.
    metas = {}
    if not f["canal"]:
        wm, pm = _where_metas(f)
        metas = dict(c.run(
            f"SELECT to_char(m.mes,'YYYY-MM'), SUM(m.valor_meta) FROM {T_METAS} m "
            f"JOIN {T_TIENDA} t ON t.cod_tienda = m.cod_tienda{wm} GROUP BY 1", **pm))
    return {"venta": _num(v), "facturas": int(nf), "unidades": _num(u),
            "meses": [(m, _num(x)) for m, x in por_mes], "metas": metas,
            "hay_meta": not f["canal"]}


def _where_metas(f):
    cond, p = [], {}
    if f["desde"]:
        cond.append("m.mes >= date_trunc('month', CAST(:desde AS date))"); p["desde"] = f["desde"]
    if f["hasta"]:
        cond.append("m.mes <= CAST(:hasta AS date)"); p["hasta"] = f["hasta"]
    if f["zona"]:
        cond.append("t.cod_zona = :zona"); p["zona"] = f["zona"]
    if f["departamento"]:
        cond.append("LEFT(t.cod_municipio_dane, 2) = :departamento"); p["departamento"] = f["departamento"]
    if f["formato_tienda"]:
        cond.append("t.formato = :formato"); p["formato"] = f["formato_tienda"]
    return (" WHERE " + " AND ".join(cond)) if cond else "", p


def datos_de_ejemplo(_f):
    return {"venta": 1200000000, "facturas": 48000, "unidades": 163200,
            "meses": [("2026-07", 560000000), ("2026-08", 640000000)],
            "metas": {"2026-07": 550000000, "2026-08": 610000000}, "hay_meta": True}


# --- Armado de la respuesta según el contrato -----------------------------------
def armar_kpis_ventas(f, d):
    meta = sum(d["metas"].values()) if d["hay_meta"] and d["metas"] else None
    return {
        "filtros": {k: (v.isoformat() if isinstance(v, date) else v) for k, v in f.items()},
        "kpis": {
            "venta_neta": d["venta"],
            "num_facturas": d["facturas"],
            "ticket_promedio": round(d["venta"] / d["facturas"]) if d["facturas"] else 0,
            "unidades_por_ticket": round(d["unidades"] / d["facturas"], 1) if d["facturas"] else 0,
        },
        "cumplimiento": {
            "venta_real": d["venta"],
            "meta": meta,
            "razon": round(d["venta"] / meta, 4) if meta else None,
        },
        "evolucion_mensual": [
            {"mes": m, "venta_real": v, "meta": d["metas"].get(m) if d["hay_meta"] else None}
            for m, v in d["meses"]
        ],
    }


# --- Punto de entrada -----------------------------------------------------------
def handler(event, context):
    ruta = event.get("rawPath", "")
    metodo = event.get("requestContext", {}).get("http", {}).get("method", "GET")
    if metodo != "GET":
        return _error(405, "metodo_no_permitido", "Solo se admite GET.")
    try:
        if ruta.endswith("/health"):
            return _respuesta(200, {"estado": "ok"})
        if ruta.endswith("/kpis/ventas"):
            f = leer_filtros(event.get("queryStringParameters") or {})
            d = datos_de_ejemplo(f) if MOCK else consultar_ventas(f)
            return _respuesta(200, armar_kpis_ventas(f, d))
        return _error(404, "no_encontrado", "Ruta no encontrada.")
    except ParametroInvalido as e:
        return _error(400, "parametro_invalido", str(e))
    except Exception:
        print("Error al consultar el dw", flush=True)  # el detalle va a los logs, no a la respuesta
        import traceback; traceback.print_exc()
        return _error(500, "error_interno", "No fue posible consultar los datos. Inténtalo de nuevo.")