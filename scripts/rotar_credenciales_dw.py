"""Cambia las contraseñas de los roles del Neon dw (proyecto 2) y las guarda en GitHub, sin que
pasen por la pantalla, el portapapeles ni el historial de la terminal.

    python3 scripts/rotar_credenciales_dw.py [--env dev]

1. Pide el host directo del proyecto 2 (Neon > Connect, sin "-pooler") y la base.
2. Genera dos contraseñas aleatorias (neondb_owner y api_lectura).
3. Deja el SQL que las cambia en un archivo que solo tu usuario puede leer. Lo abres, lo pegas en el
   SQL Editor del proyecto 2 y lo ejecutas.
4. Si hay Docker, prueba que los dos roles entren con su contraseña nueva.
5. Guarda los secretos del environment de GitHub:
     NEON_DW_CREDENTIALS      neondb_owner, host directo (load_serving por JDBC)
     NEON_DW_API_CREDENTIALS  api_lectura, host -pooler (la Lambda de la API)
6. Borra el archivo del SQL.

Después hay que subir secret_string_wo_version de los dos secretos en Terraform (main.tf y api.tf):
sin eso, el apply no vuelve a enviar los valores a Secrets Manager.
Mientras tanto, Glue y la API siguen con la contraseña anterior y fallan, así que conviene hacerlo
cuando no corra el pipeline.
"""
import argparse
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import tempfile

HOST = re.compile(r"^ep-[a-z0-9-]+\.[a-z0-9.-]+\.neon\.tech$")
GH_WINDOWS = "/mnt/c/Program Files/GitHub CLI/gh.exe"


def pooler(host):
    """ep-abc-123.us-east-2.aws.neon.tech -> ep-abc-123-pooler.us-east-2.aws.neon.tech"""
    endpoint, rest = host.split(".", 1)
    return host if endpoint.endswith("-pooler") else f"{endpoint}-pooler.{rest}"


def direct(host):
    endpoint, rest = host.split(".", 1)
    return f"{endpoint.removesuffix('-pooler')}.{rest}"


def gh_command():
    gh = shutil.which("gh") or (GH_WINDOWS if os.path.exists(GH_WINDOWS) else None)
    if not gh:
        sys.exit("No encuentro gh (GitHub CLI). Instálalo e inicia sesión con: gh auth login")
    return gh


def repo_slug():
    url = subprocess.run(["git", "remote", "get-url", "origin"], capture_output=True, text=True, check=True).stdout
    match = re.search(r"github\.com[:/](.+?)(?:\.git)?\s*$", url)
    if not match:
        sys.exit(f"El remoto origin no es de GitHub: {url.strip()}")
    return match.group(1)


def probar(host, dbname, user, password):
    """True/False si el rol entra; None si no hay Docker para probarlo."""
    if not shutil.which("docker"):
        return None
    env = dict(os.environ, PGPASSWORD=password)  # por el entorno, nunca en la línea de comandos
    result = subprocess.run(
        ["docker", "run", "--rm", "-e", "PGPASSWORD", "postgres:17", "psql",
         f"host={host} dbname={dbname} user={user} sslmode=require", "-tAc", "select current_user"],
        env=env, capture_output=True, text=True)
    return result.returncode == 0 and result.stdout.strip() == user


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--env", default="dev", help="environment de GitHub (dev o prod)")
    args = parser.parse_args()

    gh, repo = gh_command(), repo_slug()
    host = direct(input("Host del proyecto 2 de Neon (ep-....neon.tech): ").strip())
    if not HOST.match(host):
        sys.exit(f"No parece un host de Neon: {host}")
    dbname = input("Base de datos [neondb]: ").strip() or "neondb"

    owner_password, reader_password = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    fd, sql_path = tempfile.mkstemp(prefix="rotar_dw_", suffix=".sql")  # 0600: solo tu usuario
    try:
        with os.fdopen(fd, "w") as f:
            f.write(f"ALTER ROLE api_lectura WITH PASSWORD '{reader_password}';\n"
                    f"ALTER ROLE neondb_owner WITH PASSWORD '{owner_password}';\n")
        print(f"\n1. Abre el archivo con el SQL:  code {sql_path}")
        print("2. Pega su contenido en el SQL Editor del proyecto 2 de Neon y ejecútalo.")
        input("3. Cuando termine sin error, presiona Enter (Ctrl+C para cancelar sin cambiar nada)... ")

        for label, h, user, password in (("neondb_owner", host, "neondb_owner", owner_password),
                                         ("api_lectura (pooler)", pooler(host), "api_lectura", reader_password)):
            ok = probar(h, dbname, user, password)
            if ok is None:
                print(f"   sin Docker: no pruebo {label}")
            elif not ok:
                sys.exit(f"{label} no entra con la contraseña nueva: revisa que el SQL se ejecutó. "
                         f"No guardé nada en GitHub; el archivo sigue en {sql_path}")
            else:
                print(f"   {label}: entra con la contraseña nueva")

        for name, value in (
                ("NEON_DW_CREDENTIALS", {"host": host, "port": 5432, "dbname": dbname,
                                         "username": "neondb_owner", "password": owner_password}),
                ("NEON_DW_API_CREDENTIALS", {"host": pooler(host), "port": 5432, "dbname": dbname,
                                             "username": "api_lectura", "password": reader_password})):
            subprocess.run([gh, "secret", "set", name, "--env", args.env, "--repo", repo],
                           input=json.dumps(value), text=True, check=True, stdout=subprocess.DEVNULL)
            print(f"   {name} guardado en el environment {args.env}")
    except KeyboardInterrupt:
        sys.exit(f"\nCancelado. Si no ejecutaste el SQL no cambió nada; borra {sql_path}")
    os.remove(sql_path)
    print("\nListo. Falta subir secret_string_wo_version de neon_dw (main.tf) y neon_dw_api (api.tf) "
          "y desplegar; hasta entonces Glue y la API usan la contraseña anterior.")


if __name__ == "__main__":
    main()
