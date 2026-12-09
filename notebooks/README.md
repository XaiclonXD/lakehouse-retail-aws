# Pruebas de concepto con Spark

Entorno local para probar ideas antes de llevarlas a Glue, sin pagar sesiones. Usa Spark 3.5 (la misma
base que Glue) e Iceberg, y corre **el mismo código de `src/jobs/`** sobre una copia de landing.

## Preparar (una vez, en WSL)

```bash
bash notebooks/setup_lab.sh <bucket de datos>     # p. ej. didier-lakehouse-dev-data-bucket-<cuenta>
```

Instala en `~/lakehouse-lab` un JDK 21 y un venv con PySpark y Jupyter, y copia `s3://<bucket>/landing/`
a `~/lakehouse-lab/data/landing` con el `aws.exe` de Windows. Volver a correrlo solo trae lo nuevo.

## Usar

Abre Jupyter (`~/lakehouse-lab/venv/bin/jupyter lab --notebook-dir notebooks`) o VS Code con la
extensión WSL y el kernel `~/lakehouse-lab/venv/bin/python`, y crea un notebook en esta carpeta:

```python
import lab

spark = lab.spark()                    # Iceberg con el catálogo glue_catalog, como en Glue
to_bronze = lab.job("to_bronze")       # el mismo archivo que corre Glue
to_bronze.load(spark, lab.landing_keys(), lab.ROOT, "bronze_dev", "2026-12-02", "2026-12-02")
spark.table("glue_catalog.bronze_dev.neon_tienda").show()
```

`lab.reset_warehouse()` borra las tablas locales para empezar de cero; la copia de landing no se toca.

Los datos y las tablas quedan fuera del repo, en `~/lakehouse-lab/data` y `~/lakehouse-lab/warehouse`.
La única diferencia con Glue es el catálogo: aquí es un catálogo de archivos en vez del Glue Data Catalog.
Una carga completa de Neon (~134 MB por día) tarda unos 5 minutos en local.
