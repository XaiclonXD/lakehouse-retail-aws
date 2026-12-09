#!/usr/bin/env bash
# Prepara el laboratorio local de Spark en WSL: JDK 21, un venv con PySpark 3.5 + Jupyter y una copia
# de landing. Todo queda en ~/lakehouse-lab (disco de Linux: Spark sobre /mnt/c es muy lento).
#
# Uso, desde WSL en la raíz del repo:
#   bash notebooks/setup_lab.sh <bucket de datos>     # p. ej. didier-lakehouse-dev-data-bucket-009377924228
# Sin bucket solo instala; con bucket además copia s3://<bucket>/landing/ (usa el aws.exe de Windows,
# así aprovecha la sesión de AWS que ya tienes ahí). Volver a correrlo solo trae lo nuevo.
set -euo pipefail

LAB="${LAKEHOUSE_LAB:-$HOME/lakehouse-lab}"
HERE="$(cd "$(dirname "$0")" && pwd)"
UV="$(command -v uv || echo "$HOME/.local/bin/uv")"
mkdir -p "$LAB"

if [ ! -x "$LAB/jdk/bin/java" ]; then
  echo "Descargando JDK 21 (Temurin) en $LAB/jdk ..."
  curl -sSL -o "$LAB/jdk.tgz" "https://api.adoptium.net/v3/binary/latest/21/ga/linux/x64/jdk/hotspot/normal/eclipse"
  mkdir -p "$LAB/jdk" && tar -xzf "$LAB/jdk.tgz" -C "$LAB/jdk" --strip-components=1 && rm "$LAB/jdk.tgz"
fi

if [ ! -x "$LAB/venv/bin/jupyter" ]; then
  echo "Creando el venv en $LAB/venv ..."
  "$UV" venv -q "$LAB/venv" --python 3.11  # la versión de Python de Glue
  "$UV" pip install -q --python "$LAB/venv/bin/python" -r "$HERE/requirements.txt"
fi

if [ -n "${1:-}" ]; then
  echo "Copiando s3://$1/landing/ a $LAB/data/landing ..."
  mkdir -p "$LAB/data/landing"
  aws.exe s3 sync "s3://$1/landing/" "$(wslpath -w "$LAB/data/landing")" --only-show-errors
fi

echo "Listo. Para abrir Jupyter:  $LAB/venv/bin/jupyter lab --notebook-dir \"$HERE\""
