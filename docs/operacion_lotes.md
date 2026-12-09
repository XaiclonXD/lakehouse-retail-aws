# Operación de los lotes en landing

Cada lote aterriza en su propia partición y en la carpeta del día en que se copió, para que bronze
sepa de qué lote y de qué día viene cada fila (`_lote`, `_fecha_ingesta`). Landing es inmutable: un
archivo que cambia en Drive se copia otra vez en la carpeta del nuevo día, sin pisar la anterior.

```
landing/lotes/lote=lote_01/ingest_date=<día>/   4 CSV
landing/lotes/lote=lote_02/ingest_date=<día>/   2 JSON Lines
landing/lotes/lote=lote_03/ingest_date=<día>/   CSV regional (solo el día de la sustentación)
landing/catalogos/ingest_date=<día>/            catálogos; cada .xlsx queda junto a su CSV
```

`to_bronze` lee solo las carpetas `ingest_date=<día de la ejecución>/`. Cada nombre de archivo es
una tabla de bronze (`lotes_<archivo>`, `catalogos_<archivo>`), así que un archivo nuevo no
requiere cambios en el job.

## Migración a las carpetas por fecha (una sola vez, después de desplegar)

Lo que se aterrizó antes (`landing/lotes/<archivo>`, `landing/lotes/lote=<lote>/<archivo>`,
`landing/catalogos/<archivo>`) no tiene fecha y bronze no lo lee.

1. **Copiar a las carpetas por fecha.** Iniciar el pipeline con la entrada
   ```json
   {"full_refresh": true}
   ```
   Copia completos los lotes y la carpeta de catálogos a `ingest_date=<hoy>/`, sin tocar el cursor
   de Drive, y en la misma ejecución `to_bronze` los carga.
2. **Borrar las tablas viejas de bronze** (`bronze_<env>`, las que no tienen prefijo `neon_`,
   `lotes_` ni `catalogos_`) desde la consola de Glue o con `DROP TABLE` en Athena.
3. **Opcional:** borrar las rutas viejas sin fecha de landing. Bronze las ignora, así que pueden
   quedarse. El bucket tiene versionado: un borrado se deshace desde la consola de S3
   (*Show versions*).

## Reprocesar bronze

Si se corrige `to_bronze`, se vuelve a cargar un rango de días corriendo el job de Glue con
`--reprocesar_desde <AAAA-MM-DD>` (y opcionalmente `--ingest_date <AAAA-MM-DD>` como último día).
Cada día del rango reemplaza su partición; los demás no se tocan.

Desde Step Functions, sin volver a ingerir, y siguiendo con silver y gold:
```json
{"desde": "bronze", "reprocesar_desde": "2026-12-02"}
```
El último día del rango es la fecha de la ejecución.

## Probar el pipeline hasta gold

Cada capa se reconstruye desde la anterior, así que una prueba puede empezar en cualquier paso
con la entrada `desde`. Así no se vuelve a sacar todo Neon (≈ 9 M filas) en cada intento:

| Entrada | Corre | Para qué |
|---|---|---|
| `{"full_refresh": true}` | ingesta → bronze → silver → gold → serving | la primera prueba completa: copia otra vez lotes y catálogos y saca Neon |
| `{"desde": "bronze", "reprocesar_desde": "<primer día de landing>"}` | bronze → silver → gold → serving | rehacer bronze con lo que ya está en landing |
| `{"desde": "silver"}` | silver → gold → serving | probar un cambio de `to_silver` |
| `{"desde": "gold"}` | gold → serving | probar un cambio de `to_gold` |
| `{"desde": "serving"}` | serving | volver a cargar Neon `dw` desde gold ([neon_dw.md](neon_dw.md)) |

Un valor que no sea `ingesta`, `bronze`, `silver`, `gold` o `serving` hace fallar la ejecución con el
error `EntradaInvalida`, en vez de correr la ingesta completa. La ejecución guarda el paso de
inicio en el campo `desde` de su ítem `RUN#…` en la tabla de estado.

Qué revisar en Athena al terminar:
```sql
SELECT * FROM silver_dev.control_calidad ORDER BY run_ts DESC, tabla;   -- conteos y descartes por tabla
SELECT tabla, motivo, count(*) FROM silver_dev.rechazos GROUP BY 1, 2;  -- filas rechazadas
SELECT * FROM gold_dev.control_carga ORDER BY run_ts DESC, tabla;       -- filas de gold y llaves sin dimensión
```

## Día de la sustentación: lote 3

La Lambda trae por defecto `lote_01,lote_02,lote_03` (variable `LOTES`). Mientras la carpeta
`lote_03` no exista en Drive, se omite sin error y se informa en `skipped_lotes`. Por eso:

1. Subir la carpeta **`lote_03`** (nombre exacto) a `lakehouse-datos/lotes/` en Drive.
2. Iniciar la ejecución en Step Functions con la entrada **`{}`**. No hace falta escribir nada más.

**Por qué no se pide solo `lote_03`:** el cursor de Drive es uno solo para todas las carpetas.
Si una ejecución mira solo `lote_03`, el cursor avanza y los cambios hechos en `lote_01` o `lote_02`
no se copian nunca. Con los tres lotes por defecto, cada ejecución vigila todos.

Si se pasa `{"lotes": [...]}` se reemplaza la lista por defecto, y todos los lotes nombrados deben
existir en Drive (si no, la ejecución falla con la lista de los disponibles). Para no equivocarse,
mejor no pasar `lotes`.

## Entradas de la ejecución

| Campo | Valor | Efecto |
|---|---|---|
| (vacía) `{}` | — | Lotes por defecto, solo se copia lo nuevo o cambiado |
| `full_refresh` | `true` (booleano JSON) | Vuelve a copiar completos los lotes pedidos y los catálogos. Un texto como `"true"` no cuenta |
| `lotes` | lista, o texto separado por comas | Reemplaza la lista por defecto; todos deben existir |
| `desde` | `"ingesta"`, `"bronze"`, `"silver"`, `"gold"` o `"serving"` | Empieza en ese paso y se salta los anteriores (ver *Probar el pipeline hasta gold*) |
| `reprocesar_desde` | fecha `"AAAA-MM-DD"` | `to_bronze` carga todos los días de landing desde esa fecha hasta la de la ejecución |

## Tiempo

La Lambda tiene un límite de 300 s. Los tres lotes pesan ~80 MB (lote 1 ≈ 19 MB, lote 2 ≈ 44 MB,
lote 3 ≈ 18 MB) y la copia es en streaming: una corrida que copió el lote 1 con los catálogos
(~19 MB) tardó 2 s. Aun un `full_refresh` de todo cabe con mucho margen.
