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

## Tiempo

La Lambda tiene un límite de 300 s. Los tres lotes pesan ~80 MB (lote 1 ≈ 19 MB, lote 2 ≈ 44 MB,
lote 3 ≈ 18 MB) y la copia es en streaming: una corrida que copió el lote 1 con los catálogos
(~19 MB) tardó 2 s. Aun un `full_refresh` de todo cabe con mucho margen.
