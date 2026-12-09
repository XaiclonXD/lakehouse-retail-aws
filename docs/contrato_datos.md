# Contrato de datos del esquema `dw`

Describe las tablas del modelo estrella que consume la API: columnas, tipos, grano
y de qué tabla sale cada campo de cada endpoint. Aún no hay SQL; este documento es
el acuerdo entre quien construye gold/dw (Didier) y quien construye la API.

## 1. Inventario de tablas

| Tabla | Tipo | Grano (una fila por…) | Lo consumen |
|---|---|---|---|
| dim_fecha | Dimensión | día | /kpis/horas-pico |
| dim_hora | Dimensión | hora del día (0-23) | /kpis/horas-pico |
| dim_tienda | Dimensión | tienda | /kpis/tiendas, /kpis/territorio |
| dim_tienda_horario | Dimensión | tienda × día de la semana | /kpis/tiendas |
| dim_canal | Dimensión | canal de venta | /kpis/canales-pagos |
| dim_medio_pago | Dimensión | medio de pago | /kpis/canales-pagos |
| agg_ventas_dia | Agregado | fecha × tienda × canal | /kpis/ventas, /kpis/tiendas, /kpis/territorio, /kpis/canales-pagos |
| agg_ventas_categoria | Agregado | fecha × tienda × canal × categoría | /kpis/productos |
| agg_ventas_hora | Agregado | fecha × hora × tienda | /kpis/horas-pico (por definir) |
| agg_pagos_dia | Agregado | fecha × tienda × medio de pago | /kpis/canales-pagos (por definir) |
| fact_metas | Hecho | tienda × mes | /kpis/ventas, /kpis/tiendas (por definir) |
| agg_ventas_marca | Agregado | fecha × tienda × canal × marca | /kpis/productos |
| dim_producto | Dimensión | producto | (ninguno por ahora; en dw porque el PDF pide todas las dimensiones) |
| dim_cliente | Dimensión | cliente, solo con el hash del documento | (ninguno por ahora) |

`fact_ventas` (una línea de factura) y `fact_pagos` (un pago) no van al dw. Se quedan en gold, en
S3, y se consultan con Athena. Así lo pide el PDF: Neon tiene un límite de 1 GB, la carga con
`dw_carga` y swap necesita dos copias a la vez mientras corre, y ningún endpoint necesita el grano
atómico.

### 1.1 Diferencias con el modelo estrella del PDF

Este contrato es el que se implementa (`to_gold` y `load_serving`). En estos puntos se aparta a
propósito del diagrama *Modelo estrella · Gold (S3 Parquet) y serving (Neon)* del enunciado.

**Agregados del dw.** El PDF pide tres agregados: `agg_ventas_dia` (fecha, tienda, canal,
categoría), `agg_ventas_hora` y `agg_pagos_dia`. El dw tiene cinco:

| PDF | dw | Por qué |
|---|---|---|
| `agg_ventas_dia` con grano fecha × tienda × canal × **categoría** | `agg_ventas_dia` (fecha × tienda × canal) y `agg_ventas_categoria` (fecha × tienda × canal × categoría) | `num_facturas` no se puede sumar por categoría: una factura con productos de tres categorías se contaría tres veces en el ticket promedio. Sin la categoría, `agg_ventas_dia` da el número exacto de facturas. La venta por categoría queda en su propia tabla, sin `num_facturas` |
| — | `agg_ventas_marca` (fecha × tienda × canal × marca) | La pregunta *Productos* del tablero pide top de marcas y el peso de la marca propia, y ninguno de los agregados del PDF tiene marca |
| `agg_ventas_hora`, `agg_pagos_dia` | iguales | — |

Las dos tablas de ventas por producto suman lo mismo que `agg_ventas_dia`: las tres excluyen las
facturas anuladas y salen de `fact_ventas`.

**Tipos.**

| Columna | PDF | dw | Por qué |
|---|---|---|---|
| `dim_tienda.cod_tienda` | VARCHAR(10) | VARCHAR(20) | La fila `-1` lleva el código `DESCONOCIDO` (11 caracteres) |
| `dim_producto.sku` | VARCHAR(12) | VARCHAR(20) | Igual que `cod_tienda` |
| `dim_canal.cod_canal`, `dim_medio_pago.cod_medio_pago` | VARCHAR | VARCHAR(20) | Igual que `cod_tienda` |
| `dim_fecha.nombre_festivo` | VARCHAR(60) | VARCHAR(120) | Dos festivos el mismo día van juntos: `A / B` |
| `dim_cliente.cliente_hash` | CHAR(64) | VARCHAR(64) | Los clientes reales llevan el SHA-256 en hexadecimal (64 caracteres), pero las filas `-1` y `-2` llevan `CONSUMIDOR FINAL` y `DESCONOCIDO`. Con CHAR(64) quedarían rellenas con espacios |
| `dim_tienda.area_venta_m2` | NUMERIC | NUMERIC(8,2) | Se fija la precisión |
| `dim_tienda.cod_municipio_dane` | VARCHAR | VARCHAR(5) | El código DIVIPOLA siempre tiene 5 dígitos |
| `dim_fecha.nombre_dia` | VARCHAR | VARCHAR(12) | Se fija el tamaño |

**Filas especiales.** Cada dimensión tiene la fila `-1` (DESCONOCIDO). El PDF solo la muestra en
`dim_cliente`, como consumidor final. En `dim_cliente` se agrega además la fila `-2`, para un
documento que no está en el catálogo de clientes, y así no se confunde con el consumidor final.

## 2. Dimensiones (SCD tipo 1: se sobrescriben)

Todas las dimensiones son SCD tipo 1, como pide el PDF. `to_gold` las reconstruye completas en cada
corrida con el último estado de silver, sin historial. Si cambia, por ejemplo, la zona o el formato
de una tienda, sus ventas pasadas también quedan con el valor nuevo. `dim_tienda_horario` guarda solo
el horario vigente en la fecha de la corrida, aunque silver tenga `vigente_desde` y `vigente_hasta`.
El tipo 2 era opcional (bonificación) y no se implementó.

**Las llaves sustitutas no son estables entre corridas.** `fecha_sk` (aaaammdd) y `hora_sk` (0-23)
salen de su valor y no cambian. Las demás se numeran por la llave natural en cada corrida, así que
una tienda nueva puede correr el `tienda_sk` de las siguientes. Los hechos y los agregados se
reconstruyen en la misma corrida y `load_serving` reemplaza el dw completo, así que dentro del dw
siempre cuadran. La API debe filtrar por los códigos naturales (`cod_tienda`, `cod_canal`, etc.) y
nunca guardar un `_sk` entre peticiones.

Llaves: `_sk` sustituta · NK natural. Cada dimensión tiene una fila `-1` (DESCONOCIDO) para los
hechos cuya llave natural falta o no está en la dimensión; en `dim_cliente`, `-1` es consumidor final
y `-2` un cliente que no está en el catálogo. Los códigos naturales son `VARCHAR(20)` para que quepa
`DESCONOCIDO`. Las columnas y llaves de cada tabla en `dw` están en `DW` de
`src/jobs/load_serving/load_serving.py` ([neon_dw.md](neon_dw.md)).

### dim_tienda · grano: una tienda
| Columna | Tipo | Nulo | Llave | Nota |
|---|---|---|---|---|
| tienda_sk | INTEGER | NO | PK | |
| cod_tienda | VARCHAR(20) | NO | NK | |
| nombre | VARCHAR | NO | | |
| formato | VARCHAR | NO | | dominio cerrado; es el filtro `formato_tienda` |
| estado | VARCHAR | NO | | un carácter; significado por confirmar |
| fecha_apertura | DATE | SÍ | | |
| fecha_cierre | DATE | SÍ | | |
| area_venta_m2 | NUMERIC | SÍ | | |
| num_cajas | SMALLINT | SÍ | | |
| cod_zona | VARCHAR | NO | | |
| zona | VARCHAR | NO | | |
| gerente_zona | VARCHAR | NO | | opcional en el OLTP (`zona_comercial`); si viene nulo, gold escribe `SIN ASIGNAR` |
| cod_municipio_dane | VARCHAR | NO | | texto de 5 dígitos, conserva el cero inicial |
| municipio | VARCHAR | NO | | |
| departamento | VARCHAR | NO | | nombre. El código de 2 dígitos es `LEFT(cod_municipio_dane, 2)` (acordado) |
| region | VARCHAR | NO | | |
| latitud | NUMERIC(9,6) | SÍ | | |
| longitud | NUMERIC(9,6) | SÍ | | |

### dim_tienda_horario · grano: tienda × día de la semana
| Columna | Tipo | Nulo | Llave | Nota |
|---|---|---|---|---|
| tienda_sk | INTEGER | NO | PK, FK → dim_tienda | |
| dia_semana | SMALLINT | NO | PK | 1 = lunes … 7 = domingo |
| hora_apertura | TIME | SÍ | | |
| hora_cierre | TIME | SÍ | | |
| es_24h | BOOLEAN | NO | | |

### dim_fecha · grano: un día
| Columna | Tipo | Nulo | Llave | Nota |
|---|---|---|---|---|
| fecha_sk | INTEGER | NO | PK | formato aaaammdd |
| fecha | DATE | NO | NK | |
| anio | SMALLINT | NO | | |
| trimestre | SMALLINT | NO | | |
| mes | SMALLINT | NO | | |
| nombre_mes | VARCHAR(12) | NO | | |
| semana_iso | SMALLINT | NO | | |
| dia_semana | SMALLINT | NO | | 1 = lunes … 7 = domingo, igual que dim_tienda_horario |
| nombre_dia | VARCHAR | NO | | |
| es_fin_semana | BOOLEAN | NO | | |
| es_festivo | BOOLEAN | NO | | filtro `tipo_dia` de /kpis/horas-pico |
| nombre_festivo | VARCHAR(120) | SÍ | | dos festivos el mismo día van juntos: `A / B` |

### dim_hora · grano: una hora del día
| Columna | Tipo | Nulo | Llave | Nota |
|---|---|---|---|---|
| hora_sk | SMALLINT | NO | PK | 0 a 23, hora local de Colombia |
| hora_etiqueta | CHAR(5) | NO | | por ejemplo "08:00" |
| franja | VARCHAR(10) | NO | | |

### dim_canal · grano: un canal de venta
| Columna | Tipo | Nulo | Llave | Nota |
|---|---|---|---|---|
| canal_sk | SMALLINT | NO | PK | |
| cod_canal | VARCHAR(20) | NO | NK | el filtro `canal` usa este código |
| nombre | VARCHAR | NO | | |
| es_digital | BOOLEAN | NO | | |

### dim_medio_pago · grano: un medio de pago
| Columna | Tipo | Nulo | Llave | Nota |
|---|---|---|---|---|
| medio_pago_sk | SMALLINT | NO | PK | |
| cod_medio_pago | VARCHAR(20) | NO | NK | |
| nombre | VARCHAR | NO | | |
| tipo | VARCHAR(12) | NO | | |

## 3. Agregados (serving en Neon)

### agg_ventas_dia · grano: fecha × tienda × canal
| Columna | Tipo | Nulo | Llave | Nota |
|---|---|---|---|---|
| fecha_sk | INTEGER | NO | PK, FK → dim_fecha | |
| tienda_sk | INTEGER | NO | PK, FK → dim_tienda | |
| canal_sk | SMALLINT | NO | PK, FK → dim_canal | |
| venta_neta | NUMERIC(18,2) | NO | | COP, incluye IVA; suma de `valor_neto` de fact_ventas sin líneas anuladas |
| num_facturas | INTEGER | NO | | facturas distintas; exacto porque una factura tiene un solo canal y una sola tienda |
| unidades | NUMERIC(14,3) | NO | | suma de `cantidad`; admite granel |

### agg_ventas_categoria · grano: fecha × tienda × canal × categoría
| Columna | Tipo | Nulo | Llave | Nota |
|---|---|---|---|---|
| fecha_sk | INTEGER | NO | PK, FK → dim_fecha | |
| tienda_sk | INTEGER | NO | PK, FK → dim_tienda | |
| canal_sk | SMALLINT | NO | PK, FK → dim_canal | |
| categoria | VARCHAR(60) | NO | PK | viene de dim_producto.categoria |
| venta_neta | NUMERIC(18,2) | NO | | COP, incluye IVA; igual regla que agg_ventas_dia |
| unidades | NUMERIC(14,3) | NO | | no lleva num_facturas: no es sumable por categoría |

### agg_ventas_hora · grano: fecha × hora × tienda
| Columna | Tipo | Nulo | Llave | Nota |
|---|---|---|---|---|
| fecha_sk | INTEGER | NO | PK, FK → dim_fecha | |
| hora_sk | SMALLINT | NO | PK, FK → dim_hora | hora local de Colombia |
| tienda_sk | INTEGER | NO | PK, FK → dim_tienda | |
| venta_neta | NUMERIC(18,2) | NO | | COP, incluye IVA; sin líneas anuladas. No tiene canal |

### agg_pagos_dia · grano: fecha × tienda × medio de pago
| Columna | Tipo | Nulo | Llave | Nota |
|---|---|---|---|---|
| fecha_sk | INTEGER | NO | PK, FK → dim_fecha | |
| tienda_sk | INTEGER | NO | PK, FK → dim_tienda | |
| medio_pago_sk | SMALLINT | NO | PK, FK → dim_medio_pago | |
| valor | NUMERIC(18,2) | NO | | suma de `valor` de fact_pagos. No tiene canal |

### agg_ventas_marca · grano: fecha × tienda × canal × marca
| Columna | Tipo | Nulo | Llave | Nota |
|---|---|---|---|---|
| fecha_sk | INTEGER | NO | PK, FK → dim_fecha | |
| tienda_sk | INTEGER | NO | PK, FK → dim_tienda | |
| canal_sk | SMALLINT | NO | PK, FK → dim_canal | |
| marca | VARCHAR | NO | PK | viene de dim_producto.marca; si el producto no tiene marca, gold escribe `SIN MARCA` |
| es_marca_propia | BOOLEAN | NO | | viene de dim_producto.es_marca_propia |
| venta_neta | NUMERIC(18,2) | NO | | COP, incluye IVA; sin líneas anuladas |
| unidades | NUMERIC(14,3) | NO | | |

## 4. Hechos expuestos a la API

### fact_metas · grano: tienda × mes
| Columna | Tipo | Nulo | Llave | Nota |
|---|---|---|---|---|
| fecha_sk | INTEGER | NO | PK, FK → dim_fecha | día 1 del mes (aaaamm01) |
| tienda_sk | INTEGER | NO | PK, FK → dim_tienda | |
| meta_venta | NUMERIC(16,2) | NO | | COP; no se reparte por canal |

## 5. Pendientes por verificar con datos reales

- ~~Los pagos de facturas anuladas: la suma de `agg_pagos_dia.valor` puede no coincidir con `venta_neta` de `agg_ventas_dia`.~~ Resuelto en `to_gold`: `agg_pagos_dia` también deja por fuera los pagos de facturas anuladas. Con los datos del laboratorio, la suma de pagos es igual a la venta neta.
- Una factura sin líneas no suma a `venta_neta` ni a `num_facturas`, porque la venta sale de las líneas (`fact_ventas`).

## 6. Trazabilidad: campo de la API → tabla del dw

### 6.1 Reglas comunes

**Filtros (parámetros de consulta)**

| Parámetro | Columna del dw | Cómo se aplica |
|---|---|---|
| desde, hasta | dim_fecha.fecha | join por `fecha_sk`; ambos extremos incluidos |
| zona | dim_tienda.cod_zona | join por `tienda_sk` |
| departamento | `LEFT(dim_tienda.cod_municipio_dane, 2)` | join por `tienda_sk` |
| formato_tienda | dim_tienda.formato | join por `tienda_sk` |
| canal | dim_canal.cod_canal | join por `canal_sk`; solo en tablas que tienen canal |

**Campo `filtros` de cada respuesta:** devuelve los parámetros recibidos; no sale del dw.

**Periodo:** se filtra con `fecha_sk BETWEEN desde AND hasta` (aaaammdd), sin unir con `dim_fecha`.
Si falta un extremo, se usa la primera o la última fecha con ventas de `agg_ventas_dia`. No se usa
`fact_metas` para esto, porque sus metas llegan hasta meses que todavía no tienen ventas.

**Miembro desconocido:** las listas de tiendas y de territorio dejan fuera la tienda `-1`
(DESCONOCIDO). Los totales sí la incluyen.

**Códigos:** `cod_municipio` y `cod_departamento` salen de `dim_tienda` y se devuelven como texto, nunca como número.

### 6.2 GET /health
No consulta el dw.

### 6.3 GET /kpis/ventas
| Campo de la API | Tabla.columna | Cálculo |
|---|---|---|
| kpis.venta_neta | agg_ventas_dia.venta_neta | `SUM` |
| kpis.num_facturas | agg_ventas_dia.num_facturas | `SUM` |
| kpis.ticket_promedio | agg_ventas_dia | `venta_neta / num_facturas`; 0 si no hay facturas |
| kpis.unidades_por_ticket | agg_ventas_dia.unidades, num_facturas | `SUM(unidades) / SUM(num_facturas)`; 0 si no hay facturas |
| cumplimiento.venta_real | agg_ventas_dia.venta_neta | igual a `kpis.venta_neta` |
| cumplimiento.meta | fact_metas.meta_venta | `SUM` de los meses cuyo día 1 cae en el periodo; `null` si se filtra por canal o no hay metas |
| cumplimiento.razon | agg_ventas_dia, fact_metas | `venta_real / meta`; `null` si no hay meta |
| evolucion_mensual[].mes | dim_fecha.anio, dim_fecha.mes | formato `YYYY-MM`; orden ascendente |
| evolucion_mensual[].venta_real | agg_ventas_dia.venta_neta | `SUM` agrupado por mes |
| evolucion_mensual[].meta | fact_metas.meta_venta | `SUM` por mes; `null` si se filtra por canal |

### 6.4 GET /kpis/tiendas
| Campo de la API | Tabla.columna | Cálculo |
|---|---|---|
| tiendas[].cod_tienda | dim_tienda.cod_tienda | directo |
| tiendas[].nombre | dim_tienda.nombre | directo |
| tiendas[].estado | dim_tienda.estado | directo |
| tiendas[].formato_tienda | dim_tienda.formato | directo |
| tiendas[].cod_zona, zona | dim_tienda.cod_zona, zona | directo |
| tiendas[].cod_municipio | dim_tienda.cod_municipio_dane | directo |
| tiendas[].municipio | dim_tienda.municipio | directo |
| tiendas[].cod_departamento | dim_tienda.cod_municipio_dane | `LEFT(…, 2)` |
| tiendas[].departamento | dim_tienda.departamento | directo |
| tiendas[].area_venta_m2 | dim_tienda.area_venta_m2 | directo; `null` si no hay dato |
| tiendas[].venta_neta | agg_ventas_dia.venta_neta | `SUM` por tienda |
| tiendas[].meta | fact_metas.meta_venta | `SUM` por tienda; `null` si se filtra por canal |
| tiendas[].cumplimiento | agg_ventas_dia, fact_metas | `venta_neta / meta`; `null` si no hay meta |
| tiendas[].venta_por_m2 | agg_ventas_dia, dim_tienda | `venta_neta / area_venta_m2`; `null` si no hay área |
| tiendas[].horario[].dia_semana | dim_tienda_horario.dia_semana | directo (1 = lunes) |
| tiendas[].horario[].hora_apertura, hora_cierre | dim_tienda_horario.hora_apertura, hora_cierre | `TIME` → texto `HH:MM`; `null` si no hay |
| tiendas[].horario[].es_24h | dim_tienda_horario.es_24h | directo |

### 6.5 GET /kpis/territorio (no recibe `departamento`)
| Campo de la API | Tabla.columna | Cálculo |
|---|---|---|
| departamentos[].cod_departamento | dim_tienda.cod_municipio_dane | `LEFT(…, 2)` |
| departamentos[].nombre | dim_tienda.departamento | directo |
| departamentos[].venta_neta | agg_ventas_dia.venta_neta | `SUM` por departamento |
| municipios[].cod_municipio | dim_tienda.cod_municipio_dane | directo |
| municipios[].nombre | dim_tienda.municipio | directo |
| municipios[].cod_departamento | dim_tienda.cod_municipio_dane | `LEFT(…, 2)` |
| municipios[].venta_neta | agg_ventas_dia.venta_neta | `SUM` por municipio |

Las coordenadas no vienen en la respuesta: el front las toma del catálogo DIVIPOLA con `cod_municipio` como llave.

### 6.6 GET /kpis/canales-pagos (no recibe `canal`)
| Campo de la API | Tabla.columna | Cálculo |
|---|---|---|
| canales[].codigo | dim_canal.cod_canal | directo |
| canales[].nombre | dim_canal.nombre | directo |
| canales[].venta_neta | agg_ventas_dia.venta_neta | `SUM` por canal |
| canales[].participacion | agg_ventas_dia.venta_neta | `venta_neta del canal / total de canales` |
| medios_pago[].codigo | dim_medio_pago.cod_medio_pago | directo |
| medios_pago[].nombre | dim_medio_pago.nombre | directo |
| medios_pago[].venta_neta | agg_pagos_dia.valor | `SUM` por medio de pago |
| medios_pago[].participacion | agg_pagos_dia.valor | `valor del medio / total de medios` |

### 6.7 GET /kpis/horas-pico (no recibe `canal`)
| Campo de la API | Tabla.columna | Cálculo |
|---|---|---|
| tipo_dia | dim_fecha.es_festivo | `normal` = false, `festivo` = true |
| cod_tienda | dim_tienda.cod_tienda | filtra por tienda; `null` si son todas |
| celdas[].dia_semana | dim_fecha.dia_semana | directo (1 = lunes) |
| celdas[].hora | agg_ventas_hora.hora_sk | directo (0 a 23, hora de Colombia) |
| celdas[].venta_neta | agg_ventas_hora.venta_neta | `SUM` por día de la semana y hora |

### 6.8 GET /kpis/productos
| Campo de la API | Tabla.columna | Cálculo |
|---|---|---|
| categorias[].nombre | agg_ventas_categoria.categoria | directo |
| categorias[].venta_neta | agg_ventas_categoria.venta_neta | `SUM` por categoría |
| categorias[].participacion | agg_ventas_categoria.venta_neta | `venta_neta de la categoría / total` |
| marcas[].nombre | agg_ventas_marca.marca | directo; las 10 marcas con más venta |
| marcas[].venta_neta | agg_ventas_marca.venta_neta | `SUM` por marca |
| marcas[].participacion | agg_ventas_marca.venta_neta | `venta_neta de la marca / total` |
| marcas[].es_marca_propia | agg_ventas_marca.es_marca_propia | directo |
| participacion_marca_propia | agg_ventas_marca.venta_neta, es_marca_propia | `SUM` donde `es_marca_propia` / `SUM` total |