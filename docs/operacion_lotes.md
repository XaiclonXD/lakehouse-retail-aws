# Operación de los lotes en landing

Cada lote aterriza en su propia partición, `landing/lotes/lote=<lote>/<archivo>`, para que bronze
sepa de qué lote viene cada fila (`_lote`) y archivos con el mismo nombre no se sobrescriban.

```
landing/lotes/lote=lote_01/   4 CSV
landing/lotes/lote=lote_02/   2 JSON Lines
landing/lotes/lote=lote_03/   CSV regional (solo el día de la sustentación)
```

Bronze lee únicamente `landing/lotes/lote=*/`.

## Migración desde la ruta plana (una sola vez)

El lote 1 se aterrizó antes de que existieran las particiones, en `landing/lotes/<archivo>`. Como ya
figura en `synced_lotes` (DynamoDB), la Lambda no lo vuelve a copiar sola.

1. **Copiar a las particiones.** Iniciar el pipeline con la entrada
   ```json
   {"full_refresh": true}
   ```
   Copia los lotes completos a `lote=lote_01/` y `lote=lote_02/` sin tocar el cursor de Drive.
2. **Comprobar en S3** que `lote=lote_01/` tiene 4 archivos y `lote=lote_02/` tiene 2.
3. **Borrar los archivos de la ruta plana**: los `.csv` y `.jsonl` que están directamente en
   `landing/lotes/` (no las carpetas `lote=…`). Mientras existan, el crawler de landing ve cada fila
   dos veces. El bucket tiene versionado: un borrado se deshace desde la consola de S3
   (*Show versions*).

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
| `full_refresh` | `true` (booleano JSON) | Vuelve a copiar completos los lotes pedidos. Un texto como `"true"` no cuenta |
| `lotes` | lista, o texto separado por comas | Reemplaza la lista por defecto; todos deben existir |

## Tiempo

La Lambda tiene un límite de 300 s. Los tres lotes pesan ~80 MB (lote 1 ≈ 19 MB, lote 2 ≈ 44 MB,
lote 3 ≈ 18 MB) y la copia es en streaming: una corrida que copió el lote 1 con los catálogos
(~19 MB) tardó 2 s. Aun un `full_refresh` de todo cabe con mucho margen.
