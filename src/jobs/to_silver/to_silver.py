"""Glue job: bronze -> silver as Iceberg. Types, standardizes, deduplicates and crosses with DIVIPOLA.

One silver table per entity of the OLTP model (cliente, factura, detalle_factura, ...) plus the three
catalogs (divipola, festivo, meta_venta). Each entity gathers every bronze table that carries it:

    factura  <- neon_factura (typed by Postgres) + lotes_facturas (lote_01, CSV) + lotes_ventas
                (lote_02, JSON Lines) + lotes_ventas_sep2026 (lote_03, regional CSV) + any later lote

so a new lote file whose name matches the entity (ENTITIES[...]["sources"]) needs no change here.

Types. The contract is the Neon model, with two changes: SMALLINT -> int (Iceberg has no smallint)
and TIME -> string 'HH:mm:ss' (neither Spark nor Athena has a time type). Money is decimal, never
double. Codes stay strings: cod_municipio_dane '05001' would lose its zero as a number.
Text from the lotes is parsed whatever its format:
    numbers     88360.00 | 88360,00 | 1.234,56 | 1,234.56
    dates       2026-09-01 | 01/09/2026 | 2024-01-01 00:00:00
    timestamps  2026-07-23 08:29:52-05 | 01/09/2026 20:21:25 (no offset: Colombia, UTC-5)
                | FECHA + HORA in two columns | ISO 8601 | epoch
    booleans    True/False | 1/0 | S/N | Si/No
    flags       EMITIDA -> E, ANULADA -> A, MASCULINO -> M (the CHAR(1) codes of Neon)
Timestamps are stored as instants (UTC); factura adds fecha and hora in Colombian time.

Column names. Each entity maps its bronze columns to the Neon names: TIENDA -> cod_tienda,
NRO_FACTURA -> numero, VR_TOTAL -> total (ALIASES), and names that only differ by underscores or
camelCase (tipoDocumento -> tipo_documento) match by themselves. Nested JSON is flattened
(cliente.tipo_documento -> cliente_tipo_documento) and an array of lines or payments inside a
venta becomes rows of detalle_factura or pago_factura, with the keys of its factura.

Quality rules, in this order:
  1. Rejected: a key column is null, a value could not be typed (the raw text was there but does
     not parse), or a line or payment points to a factura that is not in silver. Rejected rows go
     to <silver>.rechazos with the reason and the raw record; they never reach gold.
  2. Exact duplicates: the same typed record more than once (a factura of the dump that comes back
     identical in a lote). The first one landed stays.
  3. Versions: the same key with other values (a factura annulled later). The winner is the most
     recent updated_at; ties, and entities without updated_at, go to the most recent
     _fecha_ingesta and then to the highest lote (a lote beats the Neon extract of the same day).
Consumidor final: documento 222222222222 or empty -> cliente_tipo_doc and cliente_num_doc null.
Neon and the catalogs are full snapshots: only the latest _fecha_ingesta of each one is read, so
two extracts of the dump do not count as duplicates. The lotes are incremental: every day is read.

Silver is rebuilt from bronze on every run (createOrReplace): a rule that changes, or a late lote
that annuls a factura of an old month, is applied to all of history and a retry is idempotent.
factura, detalle_factura and pago_factura are partitioned by anio / mes (of the sale, Colombian
time). Every row keeps _origen, _fuente, _lote and _fecha_ingesta of the version that won.

Counts per run (bronze, rejected, duplicates, replaced versions, silver) are appended to
<silver>.control_calidad, for the per-layer counts in Athena.

Job arguments: --bronze_database  --silver_database
The Iceberg catalog (glue_catalog) is configured by --datalake-formats and --conf in Terraform.
"""
import logging
import re
import sys
import time
import unicodedata
from datetime import datetime, timezone
from functools import reduce

logger = logging.getLogger("to_silver")

TZ = "America/Bogota"  # UTC-5 all year, no daylight saving
OFFSET = "-05:00"      # offset of a timestamp that comes without one
CONSUMIDOR_FINAL = "222222222222"
CONTROL = ["_origen", "_fuente", "_lote", "_fecha_ingesta"]
BRONZE_ONLY = ["_hash_registro"]  # computed on the raw text: silver hashes the typed record instead

TRUE = ["true", "t", "1", "s", "si", "sí", "y", "yes", "verdadero"]
FALSE = ["false", "f", "0", "n", "no", "falso"]
MESES = {"ene": 1, "feb": 2, "mar": 3, "abr": 4, "may": 5, "jun": 6,
         "jul": 7, "ago": 8, "sep": 9, "oct": 10, "nov": 11, "dic": 12}

# Logical types: text (trimmed), code (upper), flag (CHAR(1) code), doc (document number),
# dane2 / dane5 (DIVIPOLA codes with their zeros), email, time ('HH:mm:ss'), and the Spark types
# int, bigint, decimal(p,s), date, timestamp, boolean.
FACTURA_KEY = ["cod_tienda", "prefijo", "numero"]
ENTITIES = {
    # --- catalogs (Drive .xlsx -> CSV); header row found by its first cell -------------------
    "divipola": {
        "sources": r"catalogos_divipola.*",
        "header": "codigo_departamento",
        "columns": {"cod_departamento": "dane2", "departamento": "text", "cod_municipio_dane": "dane5",
                    "municipio": "text", "region": "text", "latitud": "decimal(9,6)", "longitud": "decimal(9,6)"},
        "aliases": {"codigo_departamento": "cod_departamento", "nombre_departamento": "departamento",
                    "codigo_municipio": "cod_municipio_dane", "nombre_municipio": "municipio"},
        "key": ["cod_municipio_dane"],
    },
    "festivo": {
        "sources": r"catalogos_festivos.*",
        "header": "fecha",
        "columns": {"fecha": "date", "nombre": "text", "tipo": "text"},
        "aliases": {"nombre_del_festivo": "nombre", "festivo": "nombre"},
        "key": ["fecha", "nombre"],  # two holidays can share a day (2025-06-30)
    },
    "meta_venta": {
        "sources": r"catalogos_metas.*",
        "header": "codigo_tienda",
        "prepare": "metas",  # one column per month -> one row per tienda x month
        "columns": {"cod_tienda": "code", "anio": "int", "mes": "int", "meta_venta": "decimal(16,2)"},
        "aliases": {"codigo_tienda": "cod_tienda"},
        "key": ["cod_tienda", "anio", "mes"],
    },
    # --- dimensions of the OLTP model ---------------------------------------------------------
    "zona_comercial": {
        "sources": r"neon_zona_comercial",
        "columns": {"cod_zona": "code", "nombre": "text", "gerente_zona": "text", "activa": "boolean"},
        "key": ["cod_zona"],
    },
    "tienda": {
        "sources": r"neon_tienda|lotes_novedades_tiendas?(_.*)?",
        "columns": {"cod_tienda": "code", "nombre": "text", "formato": "code", "cod_zona": "code",
                    "cod_municipio_dane": "dane5", "direccion": "text", "barrio": "text",
                    "latitud": "decimal(9,6)", "longitud": "decimal(9,6)", "area_venta_m2": "decimal(8,2)",
                    "estado": "flag", "fecha_apertura": "date", "fecha_cierre": "date", "telefono": "text",
                    "updated_at": "timestamp"},
        "aliases": {"tienda": "cod_tienda", "fecha_modificacion": "updated_at"},
        "key": ["cod_tienda"],
        "version": "updated_at",
        "divipola": True,
    },
    "caja": {
        "sources": r"neon_caja|lotes_novedades_cajas?(_.*)?",
        "columns": {"cod_tienda": "code", "num_caja": "int", "tipo": "code", "serial_equipo": "text",
                    "activa": "boolean"},
        "aliases": {"tienda": "cod_tienda", "caja": "num_caja"},
        "key": ["cod_tienda", "num_caja"],
    },
    "horario_tienda": {
        "sources": r"neon_horario_tienda|lotes_novedades_horarios?(_.*)?",
        "columns": {"cod_tienda": "code", "dia_semana": "int", "vigente_desde": "date", "hora_apertura": "time",
                    "hora_cierre": "time", "es_24h": "boolean", "vigente_hasta": "date"},
        "aliases": {"tienda": "cod_tienda"},
        "key": ["cod_tienda", "dia_semana", "vigente_desde"],
    },
    "canal_venta": {
        "sources": r"neon_canal_venta",
        "columns": {"cod_canal": "code", "nombre": "text", "es_digital": "boolean"},
        "key": ["cod_canal"],
    },
    "medio_pago": {
        "sources": r"neon_medio_pago",
        "columns": {"cod_medio_pago": "code", "nombre": "text", "tipo": "code"},
        "key": ["cod_medio_pago"],
    },
    "categoria": {
        "sources": r"neon_categoria",
        "columns": {"cod_categoria": "code", "nombre": "text", "cod_categoria_padre": "code", "nivel": "int"},
        "key": ["cod_categoria"],
    },
    "marca": {
        "sources": r"neon_marca",
        "columns": {"cod_marca": "code", "nombre": "text", "es_marca_propia": "boolean", "pais_origen": "code"},
        "key": ["cod_marca"],
    },
    "producto": {
        "sources": r"neon_producto",
        "columns": {"sku": "code", "ean13": "doc", "descripcion": "text", "cod_categoria": "code",
                    "cod_marca": "code", "unidad_medida": "code", "contenido": "decimal(10,3)",
                    "es_granel": "boolean", "tarifa_iva": "decimal(4,2)", "activo": "boolean",
                    "fecha_creacion": "date"},
        "key": ["sku"],
    },
    "precio_producto": {
        "sources": r"neon_precio_producto",
        "columns": {"sku": "code", "cod_zona": "code", "vigente_desde": "date", "precio_venta": "decimal(12,2)",
                    "vigente_hasta": "date"},
        "key": ["sku", "cod_zona", "vigente_desde"],
    },
    "cliente": {
        "sources": r"neon_cliente|lotes_clientes?(_.*)?",
        "columns": {"tipo_documento": "code", "numero_documento": "doc", "nombres": "text", "apellidos": "text",
                    "razon_social": "text", "email": "email", "celular": "text", "fecha_nacimiento": "date",
                    "genero": "flag", "cod_municipio_dane": "dane5", "autoriza_datos": "boolean",
                    "fecha_registro": "timestamp", "updated_at": "timestamp"},
        "aliases": {"tipo_doc": "tipo_documento", "num_documento": "numero_documento",
                    "documento": "numero_documento", "fecha_modificacion": "updated_at"},
        "key": ["tipo_documento", "numero_documento"],
        "version": "updated_at",
        "divipola": True,
    },
    # --- facts --------------------------------------------------------------------------------
    "factura": {
        "sources": r"neon_factura|lotes_(facturas?|ventas?)(_.*)?",
        "prepare": "factura",  # FECHA + HORA -> fecha_hora; arrays of lines / payments -> their entities
        "columns": {"cod_tienda": "code", "prefijo": "code", "numero": "bigint", "cufe": "text",
                    "fecha_hora": "timestamp", "num_caja": "int", "cod_canal": "code", "cliente_tipo_doc": "code",
                    "cliente_num_doc": "doc", "subtotal": "decimal(14,2)", "descuento": "decimal(14,2)",
                    "iva": "decimal(14,2)", "total": "decimal(14,2)", "estado": "flag", "updated_at": "timestamp"},
        "aliases": {"tienda": "cod_tienda", "nro_factura": "numero", "num_factura": "numero",
                    "numero_factura": "numero", "fecha": "fecha_hora", "caja": "num_caja", "canal": "cod_canal",
                    "tipo_doc_cliente": "cliente_tipo_doc", "cliente_tipo_documento": "cliente_tipo_doc",
                    "doc_cliente": "cliente_num_doc", "num_doc_cliente": "cliente_num_doc",
                    "cliente_numero_documento": "cliente_num_doc", "vr_bruto": "subtotal",
                    "vr_descuento": "descuento", "vr_iva": "iva", "vr_total": "total",
                    "fecha_modificacion": "updated_at"},
        "key": FACTURA_KEY,
        "required": ["fecha_hora", "total", "estado"],
        "version": "updated_at",
        "partition": True,
    },
    "detalle_factura": {
        "sources": r"neon_detalle_factura|lotes_detalles?(_.*)?",
        "columns": {"cod_tienda": "code", "prefijo": "code", "numero": "bigint", "linea": "int", "sku": "code",
                    "cantidad": "decimal(10,3)", "precio_unitario": "decimal(12,2)",
                    "descuento_linea": "decimal(12,2)", "iva_linea": "decimal(12,2)", "total_linea": "decimal(14,2)"},
        "aliases": {"tienda": "cod_tienda", "nro_factura": "numero", "num_factura": "numero",
                    "numero_factura": "numero", "descuento": "descuento_linea", "iva": "iva_linea",
                    "total": "total_linea", "valor_unitario": "precio_unitario", "precio": "precio_unitario"},
        "key": FACTURA_KEY + ["linea"],
        "required": ["sku", "cantidad", "total_linea"],
        "parent": "factura",
        "partition": True,
    },
    "pago_factura": {
        "sources": r"neon_pago_factura|lotes_pagos?(_.*)?",
        "columns": {"cod_tienda": "code", "prefijo": "code", "numero": "bigint", "secuencia": "int",
                    "cod_medio_pago": "code", "valor": "decimal(14,2)", "franquicia": "code", "cuotas": "int",
                    "num_autorizacion": "text"},
        "aliases": {"tienda": "cod_tienda", "nro_factura": "numero", "num_factura": "numero",
                    "numero_factura": "numero", "medio_pago": "cod_medio_pago", "autorizacion": "num_autorizacion"},
        "key": FACTURA_KEY + ["secuencia"],
        "required": ["cod_medio_pago", "valor"],
        "parent": "factura",
        "partition": True,
    },
}
# Arrays inside a venta (lote_02 JSON): the array's name says which entity its elements are
CHILD_ARRAYS = {"detalle_factura": r"detalles?|lineas?|items?|productos?|detalle_factura",
                "pago_factura": r"pagos?|medios?_de_pago|medios?_pago|pago_factura"}


# ---------------------------------------------------------------- names (pure Python, tested) --

def clean_name(name):
    """The same rule as to_bronze: lowercase ASCII with underscores."""
    ascii_name = unicodedata.normalize("NFKD", str(name)).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "_", ascii_name.lower()).strip("_")


def entity_of(table):
    """The entity a bronze table carries, or None."""
    for entity, spec in ENTITIES.items():
        if re.fullmatch(spec["sources"], table):
            return entity
    return None


def canonical_names(columns, entity):
    """{bronze column: silver column} for the columns of the entity; the rest are not mapped.

    Names are compared without underscores, so tipoDocumento (tipodocumento after clean_name)
    finds tipo_documento; an alias (TIENDA -> cod_tienda) counts as a name of its column. A flattened
    field that does not match is tried without its prefix: factura_codtienda -> codtienda.
    Several bronze columns may reach the same silver column: two lotes in one bronze table that
    name it differently. to_typed takes the first one that has a value."""
    spec = ENTITIES[entity]
    names = {t.replace("_", ""): t for t in spec["columns"]}
    names.update({a.replace("_", ""): t for a, t in spec.get("aliases", {}).items()})
    out = {}
    for column in columns:
        if column.startswith("_"):
            continue
        parts = column.split("_")
        for i in range(len(parts)):
            target = names.get("".join(parts[i:]))
            if target:
                out[column] = target
                break
    return out


def month_of(column):
    """(anio, mes) of a metas_venta column: ene_25, enero_2025 or 2025_01_01_00_00_00; else None."""
    m = re.fullmatch(r"([a-z]{3})[a-z]*_(\d{2}|\d{4})", column)
    if m and m.group(1) in MESES:
        year = int(m.group(2))
        return (year + 2000 if year < 100 else year), MESES[m.group(1)]
    m = re.fullmatch(r"(\d{4})_(\d{2})(_\d{2}.*)?", column)
    if m and 1 <= int(m.group(2)) <= 12:
        return int(m.group(1)), int(m.group(2))
    return None


def spark_type(logical):
    return logical if logical in ("int", "bigint", "date", "timestamp", "boolean") or \
        logical.startswith("decimal") else "string"


# ------------------------------------------------------------------------------ typing (Spark) --

def _blank_to_null(c):
    from pyspark.sql import functions as F
    c = F.trim(c.cast("string"))
    return F.when(c != "", c)


def _number(s):
    """Text of a number in any of the formats above, with '.' as the decimal separator."""
    from pyspark.sql import functions as F
    s = F.regexp_replace(s, r"[\s$]", "")
    return (F.when(s.rlike(r"^[-+]?[\d.]*,\d*$"), F.regexp_replace(F.regexp_replace(s, r"\.", ""), ",", "."))
             .when(s.rlike(r"^[-+]?[\d,]*\.\d*$"), F.regexp_replace(s, ",", ""))
             .otherwise(s))


def _iso_date_text(s):
    """dd/MM/yyyy, dd-MM-yyyy and yyyy/MM/dd -> yyyy-MM-dd (Spark casts that, with or without a time)."""
    from pyspark.sql import functions as F
    s = F.regexp_replace(s, r"^(\d{1,2})[/-](\d{1,2})[/-](\d{4})", "$3-$2-$1")
    return F.regexp_replace(s, r"^(\d{4})/(\d{1,2})/(\d{1,2})", "$1-$2-$3")


def typed(raw, logical, src_type):
    """The silver value of a bronze column. Null when the raw value is null, blank or does not parse."""
    from pyspark.sql import functions as F

    target = spark_type(logical)
    if src_type != "string" and logical != "time" and target != "string":
        return raw.cast(target)  # Neon parquet: already typed by Postgres
    if logical == "time" and src_type.startswith("timestamp"):
        return F.date_format(raw, "HH:mm:ss")  # Postgres TIME arrives as 1970-01-01 HH:mm:ss

    s = _blank_to_null(raw)
    if logical == "text":
        return F.regexp_replace(s, r"\s+", " ")
    if logical == "code":
        return F.upper(F.regexp_replace(s, r"\s+", " "))
    if logical == "flag":
        return F.upper(F.substring(s, 1, 1))
    if logical == "doc":
        return F.upper(F.regexp_replace(F.regexp_replace(s, r"\s", ""), r"\.0+$", ""))
    if logical == "email":
        return F.lower(s)
    if logical in ("dane2", "dane5"):
        width = int(logical[-1])
        digits = F.regexp_replace(s, r"\.0+$", "")  # 5001.0 from a spreadsheet cell
        return F.when(digits.rlike(rf"^\d{{1,{width}}}$"), F.lpad(digits, width, "0"))
    if logical == "boolean":
        low = F.lower(s)
        return F.when(low.isin(TRUE), F.lit(True)).when(low.isin(FALSE), F.lit(False))
    if logical in ("int", "bigint"):
        number = _number(s).cast("decimal(38,6)")
        return F.when(number == F.floor(number), number.cast(logical))
    if logical.startswith("decimal"):
        return _number(s).cast(logical)
    if logical == "date":
        return _iso_date_text(s).cast("date")
    if logical == "time":
        t = F.concat(F.lit("1970-01-01 "), s).cast("timestamp")
        return F.when(s.rlike(r"^\d{1,2}:\d{2}(:\d{2})?$"), F.date_format(t, "HH:mm:ss"))
    if logical == "timestamp":
        text = _iso_date_text(s)
        has_time = text.rlike(r"\d{1,2}:\d{2}")
        has_offset = text.rlike(r"\d{1,2}:\d{2}(:\d{2}(\.\d+)?)?\s*(Z|[+-]\d{2}(:?\d{2})?)$")
        local = (F.when(has_offset, F.regexp_replace(text, r"\s+(?=[+-]\d{2}(:?\d{2})?$|Z$)", ""))
                  .when(has_time, F.concat(text, F.lit(OFFSET)))
                  .otherwise(F.concat(text, F.lit(" 00:00:00" + OFFSET))))
        epoch = F.when(s.rlike(r"^\d{13}$"), (s.cast("bigint") / 1000).cast("timestamp")) \
                 .when(s.rlike(r"^\d{10}$"), s.cast("bigint").cast("timestamp"))
        return F.coalesce(epoch, local.cast("timestamp"))
    raise ValueError(f"unknown logical type {logical}")


# ------------------------------------------------------------------------ reading bronze --------

def latest_snapshot(df):
    """Neon and the catalogs land whole on each full load: their latest day is the truth."""
    from pyspark.sql import functions as F
    last = df.agg(F.max("_fecha_ingesta")).first()[0]
    return df.filter(F.col("_fecha_ingesta") == F.lit(last))


def flatten(df):
    """Struct columns become <struct>_<field> columns (nested JSON of lote_02); arrays stay."""
    from pyspark.sql import functions as F
    while True:
        structs = [f.name for f in df.schema.fields if f.dataType.typeName() == "struct"]
        if not structs:
            return df
        cols = []
        for f in df.schema.fields:
            if f.name in structs:
                cols += [F.col(f"`{f.name}`.`{g.name}`").alias(clean_name(f"{f.name}_{g.name}"))
                         for g in f.dataType.fields]
            else:
                cols.append(F.col(f"`{f.name}`"))
        df = df.select(*cols)


def promote_header(df, marker):
    """Catalog sheets carry title rows above the real header, so bronze named the columns after the
    title. Finds the row whose first cell is the header (by name) and renames the columns by position."""
    from pyspark.sql import functions as F

    data = [c for c in df.columns if not c.startswith("_")]
    if marker in data:
        return df
    first = data[0]
    rows = df.select(*data).filter(F.col(first).isNotNull()).limit(1000).collect()
    header = next((r for r in rows if clean_name(r[0]) == marker), None)
    if header is None:
        raise ValueError(f"header row starting with {marker!r} not found")
    names = [clean_name(v) if v not in (None, "") else c for v, c in zip(header, data)]
    # one predicate, not an AND of ORs per column: Spark's constraint propagation blows up on those
    filled = F.length(F.trim(F.concat_ws("", *[F.col(c) for c in data]))) > 0
    df = df.filter(filled & (F.coalesce(F.col(first), F.lit("")) != F.lit(header[0])))
    return df.select(*[F.col(c).alias(n) for c, n in zip(data, names)],
                     *[c for c in df.columns if c.startswith("_")])


def prepare_metas(df):
    """One column per month -> (cod_tienda, anio, mes, meta_venta) rows."""
    from pyspark.sql import functions as F
    months = {c: month_of(c) for c in df.columns if month_of(c)}
    if not months:
        raise ValueError("metas_venta: no month columns (ene_25 ...)")
    store = next(c for c in df.columns if canonical_names([c], "meta_venta").get(c) == "cod_tienda")
    # posexplode of the values, and the month from the position: an explode of an array of structs
    # made Spark's optimizer inline the 24 structs into every field and run out of memory
    columns = list(months)
    out = df.select(F.col(store).alias("cod_tienda"), *CONTROL,
                    F.posexplode(F.array(*[F.col(c).cast("string") for c in columns])).alias("_pos", "meta_venta"))
    pick = lambda values: F.element_at(F.array(*[F.lit(str(v)) for v in values]), F.col("_pos") + 1)
    return out.select("cod_tienda", pick(months[c][0] for c in columns).alias("anio"),
                      pick(months[c][1] for c in columns).alias("mes"), "meta_venta", *CONTROL) \
              .filter(F.trim(F.col("meta_venta")) != "")  # a store opened mid-year has no meta before


def prepare_factura(df, children):
    """FECHA + HORA -> fecha_hora (lote_03). Arrays of lines or payments (lote_02) -> rows of their
    entity, with the keys of the factura; they are appended to children[entity]."""
    from pyspark.sql import functions as F

    cols = set(df.columns)
    if "fecha_hora" not in cols and {"fecha", "hora"} <= cols:
        df = df.withColumn("fecha_hora", F.concat_ws(" ", "fecha", "hora")).drop("fecha", "hora")

    arrays = [f.name for f in df.schema.fields if f.dataType.typeName() == "array"]
    if arrays:
        keys = {silver: bronze for bronze, silver in canonical_names(df.columns, "factura").items()
                if silver in FACTURA_KEY}
        for name in arrays:
            entity = next((e for e, rx in CHILD_ARRAYS.items() if re.fullmatch(rx, name)), None)
            if entity is None:
                logger.warning("factura: array %s ignored (not lines or payments)", name)
                continue
            rows = df.select(*[F.col(b).alias(f"_k_{s}") for s, b in keys.items()], *CONTROL,
                             F.explode(name).alias("_item"))
            if rows.schema["_item"].dataType.typeName() != "struct":
                logger.warning("factura: array %s has no records inside, ignored", name)
                continue
            fields = rows.schema["_item"].dataType.fields
            rows = flatten(rows.select("*", *[F.col(f"_item.`{f.name}`").alias(clean_name(f.name)) for f in fields])
                           .drop("_item"))
            # the keys of the factura fill the ones the element does not carry
            own = {s: b for b, s in canonical_names(rows.columns, entity).items()}
            for silver in keys:
                column = own.get(silver, silver)
                value = F.col(f"_k_{silver}")
                rows = rows.withColumn(column, F.coalesce(F.col(column), value) if silver in own else value)
            children.setdefault(entity, []).append(rows.drop(*[f"_k_{s}" for s in keys]))
        df = df.drop(*arrays)
    return df


def to_typed(df, entity, origin):
    """The bronze rows of one table with the silver columns typed, plus _errores (columns whose
    raw value did not parse), _registro (the raw record, only when something failed) and lineage."""
    from pyspark.sql import functions as F

    spec = ENTITIES[entity]
    names = canonical_names(df.columns, entity)
    ignored = sorted(set(c for c in df.columns if not c.startswith("_")) - set(names))
    if ignored:
        logger.warning("%s <- %s: columns not in silver: %s", entity, origin, ", ".join(ignored))
    src = dict(df.dtypes)

    values, errors, raw = {}, [], []
    for column, logical in spec["columns"].items():
        bronzes = [b for b, s in names.items() if s == column]
        if not bronzes:
            values[column] = F.lit(None).cast(spark_type(logical))
            continue
        parsed = [typed(F.col(f"`{b}`"), logical, src[b]) for b in bronzes]
        values[column] = F.coalesce(*parsed) if len(parsed) > 1 else parsed[0]
        for b, value in zip(bronzes, parsed):
            present = _blank_to_null(F.col(f"`{b}`")).isNotNull()
            errors.append(F.when(present & value.isNull(), F.lit(column)))
            raw.append(F.col(f"`{b}`").cast("string").alias(b))
    errores = F.filter(F.array(*errors), lambda x: x.isNotNull()) if errors else F.array().cast("array<string>")
    # the raw record is kept only for the rows that will be rejected, not for millions of good ones
    required = spec["key"] + spec.get("required", [])
    bad = reduce(lambda a, b: a | b, [values[c].isNull() for c in required], F.size(errores) > 0)
    return df.select(*[v.alias(c) for c, v in values.items()], *[F.col(c) for c in CONTROL],
                     errores.alias("_errores"), F.when(bad, F.to_json(F.struct(*raw))).alias("_registro"))


def gather(spark, bronze_db, tables):
    """{entity: [typed DataFrame per bronze table]} and the bronze row count per entity."""
    by_entity, children = {}, {}
    for table in tables:
        entity = entity_of(table)
        if entity is None:
            logger.warning("bronze table %s is not read by silver (no entity matches its name)", table)
            continue
        df = spark.table(f"glue_catalog.{bronze_db}.{table}").drop(*BRONZE_ONLY)
        if not table.startswith("lotes_"):
            df = latest_snapshot(df)
        df = flatten(df)
        spec = ENTITIES[entity]
        if spec.get("header"):
            df = promote_header(df, spec["header"])
        if spec.get("prepare") == "metas":
            df = prepare_metas(df)
        elif spec.get("prepare") == "factura":
            df = prepare_factura(df, children)
        by_entity.setdefault(entity, []).append((table, df))
    for entity, frames in children.items():
        by_entity.setdefault(entity, []).extend((f"{entity}<-ventas", df) for df in frames)
    return {e: [to_typed(df, e, t) for t, df in frames] for e, frames in by_entity.items()}


# ------------------------------------------------------------------- rules and derived columns ---

def add_derived(df, entity, divipola, facturas):
    """Columns silver adds to an entity: Colombian date and hour of a sale, DIVIPOLA names, the
    hash of a client's document, and the date of the factura of a line or payment."""
    from pyspark.sql import functions as F

    if entity == "factura":
        final = F.col("cliente_num_doc").isNull() | (F.col("cliente_num_doc") == CONSUMIDOR_FINAL)
        local = F.from_utc_timestamp("fecha_hora", TZ)
        df = (df.withColumn("es_consumidor_final", final)
                .withColumn("cliente_tipo_doc", F.when(~final, F.col("cliente_tipo_doc")))
                .withColumn("cliente_num_doc", F.when(~final, F.col("cliente_num_doc")))
                .withColumn("es_anulada", F.col("estado") == "A")
                .withColumn("fecha", F.to_date(local))
                .withColumn("hora", F.hour(local))
                .withColumn("anio", F.year("fecha"))
                .withColumn("mes", F.month("fecha")))
    if entity == "cliente":
        df = df.withColumn("cliente_hash", F.sha2(F.concat_ws("|", "tipo_documento", "numero_documento"), 256))
    if ENTITIES[entity].get("divipola"):
        names = divipola.select("cod_municipio_dane", "municipio", "departamento",
                                *(["cod_departamento", "region"] if entity == "tienda" else []))
        df = df.join(F.broadcast(names), "cod_municipio_dane", "left")
    if ENTITIES[entity].get("parent"):
        df = df.join(facturas.withColumn("_tiene_factura", F.lit(True)), FACTURA_KEY, "left")
    return df


def apply_rules(df, entity):
    """Marks every row: _motivo (why it is rejected, or null), _dup (exact duplicate) and _vieja
    (an older version of its key). The silver table is the rows with none of them."""
    from pyspark.sql import Window, functions as F

    spec = ENTITIES[entity]
    key = spec["key"]
    required = key + spec.get("required", [])
    motivo = (F.when(F.size("_errores") > 0, F.concat(F.lit("tipo_invalido:"), F.array_join("_errores", ",")))
               .when(reduce(lambda a, b: a | b, [F.col(c).isNull() for c in required]),
                     F.concat(F.lit("nulo:"), F.concat_ws(",", *[F.when(F.col(c).isNull(), F.lit(c)) for c in required]))))
    if spec.get("parent"):
        motivo = motivo.when(F.col("_tiene_factura").isNull(), F.lit("factura_inexistente"))
    df = df.withColumn("_motivo", motivo)

    data = sorted(spec["columns"])
    df = df.withColumn("_hash", F.when(F.col("_motivo").isNull(), F.sha2(F.to_json(F.struct(*data)), 256)))
    first_landed = Window.partitionBy("_hash").orderBy(F.col("_fecha_ingesta").asc(), F.col("_lote").asc_nulls_first())
    df = df.withColumn("_dup", F.col("_hash").isNotNull() & (F.row_number().over(first_landed) > 1))

    candidate = F.col("_motivo").isNull() & ~F.col("_dup")
    order = ([F.col(spec["version"]).desc_nulls_last()] if spec.get("version") else []) + \
            [F.col("_fecha_ingesta").desc(), F.col("_lote").desc_nulls_last(), F.col("_fuente").desc()]
    newest = Window.partitionBy(candidate, *[F.col(c) for c in key]).orderBy(*order)
    df = df.withColumn("_vieja", candidate & (F.row_number().over(newest) > 1))
    # a line or payment without factura was typed fine, so its raw record was not kept: use the typed one
    return df.withColumn("_registro", F.when(F.col("_motivo").isNotNull(),
                                             F.coalesce("_registro", F.to_json(F.struct(*data)))))


def silver_columns(entity, df):
    spec = ENTITIES[entity]
    extra = [c for c in df.columns if c not in spec["columns"] and not c.startswith("_")]
    return list(spec["columns"]) + extra + CONTROL


def write(df, target, partition):
    from pyspark.sql import functions as F
    writer = df.writeTo(target).using("iceberg")
    if partition:
        writer = writer.partitionedBy(F.col("anio"), F.col("mes"))
    writer.createOrReplace()


def build(spark, bronze_db, silver_db, run_ts=None):
    """Rebuilds every silver table from glue_catalog.<bronze_db>. Returns the quality counts."""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    run_ts = run_ts or datetime.now(timezone.utc).replace(tzinfo=None)
    tables = [r.tableName for r in spark.sql(f"SHOW TABLES IN glue_catalog.{bronze_db}").collect()]
    sources = gather(spark, bronze_db, sorted(tables))
    missing = [e for e in ENTITIES if e not in sources]
    if missing:
        logger.warning("no bronze table for: %s", ", ".join(missing))

    empty_divipola = spark.createDataFrame([], "cod_municipio_dane string, municipio string, departamento string, "
                                               "cod_departamento string, region string")
    counts, rejected = [], []
    for entity in ENTITIES:  # catalogs first, then dimensions, factura before its lines and payments
        if entity not in sources:
            continue
        spec = ENTITIES[entity]
        if spec.get("parent") and not spark.catalog.tableExists(f"glue_catalog.{silver_db}.{spec['parent']}"):
            raise RuntimeError(f"{entity} needs silver {spec['parent']}, which has no bronze source")
        divipola = None
        if spec.get("divipola"):
            divipola = (spark.table(f"glue_catalog.{silver_db}.divipola") if "divipola" in sources
                        else empty_divipola)
        facturas = (spark.table(f"glue_catalog.{silver_db}.factura").select(*FACTURA_KEY, "fecha", "anio", "mes")
                    if spec.get("parent") else None)

        df = reduce(lambda a, b: a.unionByName(b), sources[entity])
        df = apply_rules(add_derived(df, entity, divipola, facturas), entity)
        df = df.persist(StorageLevel.MEMORY_AND_DISK)

        clean = df.filter(F.col("_motivo").isNull() & ~F.col("_dup") & ~F.col("_vieja"))
        target = f"glue_catalog.{silver_db}.{entity}"
        write(clean.select(*silver_columns(entity, df)), target, spec.get("partition"))

        stats = df.agg(F.count(F.lit(1)).alias("bronze"),
                       F.sum(F.col("_motivo").isNotNull().cast("int")).alias("rechazadas"),
                       F.sum(F.col("_dup").cast("int")).alias("duplicados_exactos"),
                       F.sum(F.col("_vieja").cast("int")).alias("versiones_descartadas")).first()
        silver = stats["bronze"] - stats["rechazadas"] - stats["duplicados_exactos"] - stats["versiones_descartadas"]
        note = ""
        if spec.get("divipola"):
            lost = clean.filter(F.col("cod_municipio_dane").isNotNull() & F.col("municipio").isNull()).count()
            note = f"sin DIVIPOLA: {lost}" if lost else ""
        counts.append((run_ts, entity, stats["bronze"], stats["rechazadas"] or 0, stats["duplicados_exactos"] or 0,
                       stats["versiones_descartadas"] or 0, silver, note))
        logger.info("%s: bronze %d, rechazadas %d, duplicados %d, versiones %d -> silver %d %s",
                    entity, *counts[-1][2:7], note)

        rejected.append(df.filter(F.col("_motivo").isNotNull()).select(
            F.lit(entity).alias("tabla"), F.col("_motivo").alias("motivo"), F.col("_registro").alias("registro"),
            *CONTROL))
        df.unpersist()

    if rejected:
        write(reduce(lambda a, b: a.unionByName(b), rejected), f"glue_catalog.{silver_db}.rechazos", False)
    control = spark.createDataFrame(counts, "run_ts timestamp, tabla string, filas_bronze bigint, "
                                            "rechazadas bigint, duplicados_exactos bigint, "
                                            "versiones_descartadas bigint, filas_silver bigint, observacion string")
    target = f"glue_catalog.{silver_db}.control_calidad"
    if spark.catalog.tableExists(target):
        control.writeTo(target).append()
    else:
        control.writeTo(target).using("iceberg").create()
    return counts


def configure(spark):
    """Session settings the typing relies on: timestamps without offset and TIME values are read in
    UTC, and a cast that fails gives null (it is then reported as tipo_invalido) instead of an error.
    Constraint propagation is off: on metas_venta (24 month columns exploded, plus the filters on the
    control columns) the optimizer's inferred filters grow exponentially and the driver runs out of
    memory before reading a row."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.ansi.enabled", "false")
    spark.conf.set("spark.sql.constraintPropagation.enabled", "false")



# ------------------------------------------------------------------------ CloudWatch metrics --

def publish_metrics(metrics):
    """Sends [(name, tabla or None, value, unit)] to CloudWatch, namespace Lakehouse, dimension Job =
    the Glue job name (to_silver_dev...), for the pipeline dashboard (infrastructure/terraform/
    dashboard.tf). A metric that does not get through must not fail the run: errors are only logged."""
    job = sys.argv[sys.argv.index("--JOB_NAME") + 1] if "--JOB_NAME" in sys.argv else logger.name
    data = [{"MetricName": name, "Value": float(value), "Unit": unit,
             "Dimensions": [{"Name": "Job", "Value": job}] + ([{"Name": "Tabla", "Value": tabla}] if tabla else [])}
            for name, tabla, value, unit in metrics]
    try:
        import boto3
        client = boto3.client("cloudwatch")
        for i in range(0, len(data), 500):
            client.put_metric_data(Namespace="Lakehouse", MetricData=data[i:i + 500])
    except Exception:
        logger.warning("could not publish %d metrics to CloudWatch", len(data), exc_info=True)


def main():
    from awsglue.context import GlueContext
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    logging.basicConfig(level=logging.INFO, stream=sys.stdout, force=True,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = getResolvedOptions(sys.argv, ["JOB_NAME", "bronze_database", "silver_database"])
    spark = GlueContext(SparkContext.getOrCreate()).spark_session
    configure(spark)
    counts = build(spark, args["bronze_database"], args["silver_database"])
    names = ["FilasBronze", "Rechazadas", "DuplicadosExactos", "VersionesDescartadas", "FilasSilver"]
    publish_metrics([(name, row[1], value, "Count") for row in counts for name, value in zip(names, row[2:7])])


if __name__ == "__main__":
    _started = time.monotonic()
    try:
        main()
    finally:  # also for a failed run: the dashboard shows how long it ran before failing
        publish_metrics([("DuracionSegundos", None, time.monotonic() - _started, "Seconds")])
