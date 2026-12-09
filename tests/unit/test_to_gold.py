import datetime as dt
import importlib.util
import pathlib
from decimal import Decimal

import pytest

spec = importlib.util.spec_from_file_location(
    "to_gold", pathlib.Path(__file__).parents[2] / "src/jobs/to_gold/to_gold.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


@pytest.mark.parametrize("hora, franja", [
    (0, "madrugada"), (5, "madrugada"), (6, "mañana"), (11, "mañana"),
    (12, "tarde"), (17, "tarde"), (18, "noche"), (23, "noche"),
])
def test_franja_splits_the_day_in_four_bands(hora, franja):
    assert mod.franja(hora) == franja


@pytest.mark.parametrize("edad, rango", [
    (None, None), (17, "menor de 18"), (18, "18-25"), (25, "18-25"), (26, "26-35"),
    (45, "36-45"), (46, "46-55"), (65, "56-65"), (66, "66 o más"), (90, "66 o más"),
])
def test_rango_edad_bands(edad, rango):
    assert mod.rango_edad(edad) == rango


def test_fecha_sk_is_aaaammdd():
    assert mod.fecha_sk(dt.date(2026, 9, 1)) == 20260901


# ------------------------------------------------------------------------------------- Spark --

@pytest.fixture(scope="module")
def spark():
    pyspark = pytest.importorskip("pyspark")
    try:
        session = pyspark.sql.SparkSession.builder.master("local[1]").getOrCreate()
        session.range(1).count()
    except Exception as e:  # no Java, or one Hadoop does not support
        pytest.skip(f"no local Spark: {e}")
    mod.configure(session)
    return session


def test_spark_bands_match_the_python_ones(spark):
    from pyspark.sql import functions as F
    hours = spark.range(24).select(mod._bands(F.col("id"), mod.FRANJAS).alias("f"), "id").orderBy("id")
    assert [r.f for r in hours.collect()] == [mod.franja(h) for h in range(24)]
    ages = spark.createDataFrame([(e,) for e in (None, 17, 18, 35, 36, 66)], "e int")
    got = [r[0] for r in ages.select(mod._bands(F.col("e"), mod.RANGOS_EDAD)).collect()]
    assert got == [mod.rango_edad(e) for e in (None, 17, 18, 35, 36, 66)]


def test_dim_fecha_counts_days_from_monday_and_joins_two_holidays(spark):
    factura = spark.createDataFrame([(dt.date(2025, 6, 30),)], "fecha date")
    metas = spark.createDataFrame([], "anio int, mes int")
    festivo = spark.createDataFrame([(dt.date(2025, 6, 30), "San Pedro y San Pablo"),
                                     (dt.date(2025, 6, 30), "Sagrado Corazón")], "fecha date, nombre string")
    days = {r.fecha: r for r in mod.dim_fecha(spark, factura, metas, festivo).collect()}
    assert len(days) == 365  # the whole year of the sales
    monday = days[dt.date(2025, 6, 30)]
    assert (monday.fecha_sk, monday.dia_semana, monday.nombre_dia, monday.es_fin_semana) == \
        (20250630, 1, "lunes", False)
    assert monday.es_festivo and monday.nombre_festivo == "Sagrado Corazón / San Pedro y San Pablo"
    sunday = days[dt.date(2025, 7, 6)]
    assert (sunday.dia_semana, sunday.es_fin_semana, sunday.es_festivo) == (7, True, False)


def test_horario_keeps_the_schedule_in_force(spark):
    horario = spark.createDataFrame([
        ("T1", 1, dt.date(2020, 1, 1), dt.date(2026, 1, 31), "08:00:00", "20:00:00", False),
        ("T1", 1, dt.date(2026, 2, 1), None, "07:00:00", "22:00:00", False),
        ("T1", 2, dt.date(2027, 1, 1), None, "09:00:00", "18:00:00", None),  # only one, starts later
    ], "cod_tienda string, dia_semana int, vigente_desde date, vigente_hasta date, hora_apertura string, "
       "hora_cierre string, es_24h boolean")
    tiendas = spark.createDataFrame([(1, "T1")], "tienda_sk int, cod_tienda string")
    rows = {r.dia_semana: r for r in mod.dim_tienda_horario(horario, tiendas, dt.date(2026, 12, 8)).collect()}
    assert rows[1].hora_apertura == "07:00:00"
    assert rows[2].hora_apertura == "09:00:00" and rows[2].es_24h is False


def _star(spark):
    """A tiny silver: two facturas (one annulled, one to a consumidor final), a client that is not
    in cliente, a sku that is not in producto."""
    D = Decimal
    key = "cod_tienda string, prefijo string, numero bigint"
    factura = spark.createDataFrame([
        ("T1", "FE", 1, dt.date(2026, 9, 1), 20, "TIE", "CC", "1", False, False, 2026, 9),
        ("T1", "FE", 2, dt.date(2026, 9, 1), 21, "APP", None, None, True, False, 2026, 9),
        ("T1", "FE", 3, dt.date(2026, 9, 2), 9, "TIE", "CC", "999", False, True, 2026, 9),
    ], f"{key}, fecha date, hora int, cod_canal string, cliente_tipo_doc string, cliente_num_doc string, "
       "es_consumidor_final boolean, es_anulada boolean, anio int, mes int")
    detalle = spark.createDataFrame([
        ("T1", "FE", 1, 1, "P1", D("2.000"), D("1000.00"), D("100.00"), D("303.36"), D("1900.00"),
         dt.date(2026, 9, 1), 2026, 9),
        ("T1", "FE", 2, 1, "P9", D("1.000"), D("500.00"), None, D("0.00"), D("500.00"), dt.date(2026, 9, 1), 2026, 9),
        ("T1", "FE", 3, 1, "P1", D("1.000"), D("1000.00"), None, D("159.66"), D("1000.00"),
         dt.date(2026, 9, 2), 2026, 9),
    ], f"{key}, linea int, sku string, cantidad decimal(10,3), precio_unitario decimal(12,2), "
       "descuento_linea decimal(12,2), iva_linea decimal(12,2), total_linea decimal(14,2), fecha date, "
       "anio int, mes int")
    pagos = spark.createDataFrame([
        ("T1", "FE", 1, 1, "EFE", D("1900.00"), None), ("T1", "FE", 2, 1, "TCR", D("500.00"), 3),
        ("T1", "FE", 3, 1, "EFE", D("1000.00"), None),
    ], f"{key}, secuencia int, cod_medio_pago string, valor decimal(14,2), cuotas int")
    cliente = spark.createDataFrame([("CC", "1", None, None, None, None, None, True)],
                                    "tipo_documento string, numero_documento string, cliente_hash string, "
                                    "genero string, fecha_nacimiento date, municipio string, "
                                    "departamento string, autoriza_datos boolean")
    tienda = spark.createDataFrame([("T1", "Tienda 1", "SUPER", "A", None, None, None, "Z1", "05001", "Medellín",
                                     "Antioquia", "Andina", None, None)],
                                   "cod_tienda string, nombre string, formato string, estado string, "
                                   "fecha_apertura date, fecha_cierre date, area_venta_m2 decimal(8,2), "
                                   "cod_zona string, cod_municipio_dane string, municipio string, "
                                   "departamento string, region string, latitud decimal(9,6), "
                                   "longitud decimal(9,6)")
    zona = spark.createDataFrame([("Z1", "Antioquia", None)], "cod_zona string, nombre string, gerente_zona string")
    caja = spark.createDataFrame([("T1", True), ("T1", False)], "cod_tienda string, activa boolean")
    producto = spark.createDataFrame([("P1", None, "Arroz", "C0101", None, "UND", False, D("5.00"))],
                                     "sku string, ean13 string, descripcion string, cod_categoria string, "
                                     "cod_marca string, unidad_medida string, es_granel boolean, "
                                     "tarifa_iva decimal(4,2)")
    categoria = spark.createDataFrame([("C01", "Despensa", None), ("C0101", "Granos", "C01")],
                                      "cod_categoria string, nombre string, cod_categoria_padre string")
    marca = spark.createDataFrame([], "cod_marca string, nombre string, es_marca_propia boolean")
    canal = spark.createDataFrame([("TIE", "Tienda", False), ("APP", "App", True)],
                                  "cod_canal string, nombre string, es_digital boolean")
    medio = spark.createDataFrame([("EFE", "Efectivo", "EFECTIVO"), ("TCR", "Tarjeta", "TARJETA")],
                                  "cod_medio_pago string, nombre string, tipo string")

    today = dt.date(2026, 12, 8)
    dims = {"dim_tienda": mod.dim_tienda(tienda, zona, caja),
            "dim_producto": mod.dim_producto(producto, categoria, marca),
            "dim_cliente": mod.dim_cliente(cliente, today),
            "dim_canal": mod.dim_canal(canal), "dim_medio_pago": mod.dim_medio_pago(medio)}
    context = mod.factura_context(factura, dims)
    return dims, mod.fact_ventas(detalle, context, dims), mod.fact_pagos(pagos, context, dims)


def test_dimensions_get_surrogate_keys_and_unknown_members(spark):
    dims, _, _ = _star(spark)
    tienda = {r.tienda_sk: r for r in dims["dim_tienda"].collect()}
    assert tienda[1].cod_tienda == "T1" and tienda[1].num_cajas == 1 and tienda[1].gerente_zona == "SIN ASIGNAR"
    assert tienda[-1].cod_tienda == "DESCONOCIDO"
    producto = {r.sku: r for r in dims["dim_producto"].collect()}
    assert (producto["P1"].categoria, producto["P1"].subcategoria, producto["P1"].marca) == \
        ("Despensa", "Granos", "SIN MARCA")
    clientes = {r.cliente_sk: r for r in dims["dim_cliente"].collect()}
    assert clientes[-1].tipo_persona == "CONSUMIDOR FINAL" and clientes[-2].tipo_persona == "DESCONOCIDO"
    assert len(clientes[1].cliente_hash) == 64  # the document never reaches gold


def test_facts_resolve_every_key_and_keep_the_measures(spark):
    _, ventas, pagos = _star(spark)
    rows = {r.factura_id: r for r in ventas.collect()}
    first = rows["T1-FE-1"]
    assert (first.fecha_sk, first.hora_sk, first.tienda_sk, first.cliente_sk) == (20260901, 20, 1, 1)
    assert (first.valor_bruto, first.descuento, first.iva, first.valor_neto) == \
        (Decimal("2000.00"), Decimal("100.00"), Decimal("303.36"), Decimal("1900.00"))
    assert rows["T1-FE-2"].cliente_sk == mod.CONSUMIDOR_FINAL_SK
    assert rows["T1-FE-2"].producto_sk == mod.DESCONOCIDO      # P9 is not in producto
    assert rows["T1-FE-3"].cliente_sk == mod.CLIENTE_DESCONOCIDO_SK
    assert rows["T1-FE-3"].es_anulada
    assert {r.cuotas for r in pagos.collect()} == {None, 3}


def test_aggregates_leave_annulled_facturas_out(spark):
    dims, ventas, pagos = _star(spark)
    aggs = mod.aggregates(ventas, pagos, dims["dim_producto"])
    dia = aggs["agg_ventas_dia"].groupBy().sum("venta_neta", "num_facturas").first()
    assert (dia[0], dia[1]) == (Decimal("2400.00"), 2)
    assert aggs["agg_pagos_dia"].groupBy().sum("valor").first()[0] == Decimal("2400.00")
    categorias = {r.categoria: r.venta_neta for r in aggs["agg_ventas_categoria"].collect()}
    assert categorias == {"Despensa": Decimal("1900.00"), "DESCONOCIDO": Decimal("500.00")}
