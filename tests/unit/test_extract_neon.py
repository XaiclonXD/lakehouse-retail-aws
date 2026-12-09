import importlib.util
import pathlib

spec = importlib.util.spec_from_file_location(
    "extract_neon", pathlib.Path(__file__).parents[2] / "src/jobs/extract_neon/extract_neon.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


def test_jdbc_options_take_url_from_connection_and_login_from_secret():
    connection = {"ConnectionProperties": {"JDBC_CONNECTION_URL": "jdbc:postgresql://h:5432/db?sslmode=require",
                                           "SECRET_ID": "s"}}
    opts = mod.jdbc_options(connection, {"username": "u", "password": "p", "host": "ignored"})
    assert opts["url"] == "jdbc:postgresql://h:5432/db?sslmode=require"
    assert (opts["user"], opts["password"], opts["driver"]) == ("u", "p", "org.postgresql.Driver")
    assert int(opts["fetchsize"]) > 0  # 0 makes the driver buffer whole tables


def test_quoting_escapes_embedded_quotes():
    assert mod.quote_ident('we"ird') == '"we""ird"'
    assert mod.quote_literal("o'neil") == "'o''neil'"


def test_short_error_skips_py4j_first_line():
    err = Exception("An error occurred while calling o9.load.\n: org.postgresql.util.PSQLException: timeout\n\tat x")
    assert mod.short_error(err) == "Exception: org.postgresql.util.PSQLException: timeout"
