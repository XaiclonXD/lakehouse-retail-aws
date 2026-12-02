import importlib.util
import io
import pathlib
import sys
import types
from datetime import date

from openpyxl import Workbook

sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None))
spec = importlib.util.spec_from_file_location(
    "xlsx_to_csv", pathlib.Path(__file__).parents[2] / "src/lambdas/xlsx_to_csv/handler.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


def _book(*sheets):
    wb = Workbook()
    wb.remove(wb.active)
    for title, rows in sheets:
        ws = wb.create_sheet(title)
        for r in rows:
            ws.append(r)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def test_single_sheet_keeps_name():
    out = mod.xlsx_to_csvs(_book(("Hoja1", [["fecha", "nombre"], [date(2026, 1, 1), "Año Nuevo"], [None, "x"]])),
                           "landing/catalogos/festivos_colombia")
    assert list(out) == ["landing/catalogos/festivos_colombia.csv"]
    assert out["landing/catalogos/festivos_colombia.csv"].splitlines() == [
        "fecha,nombre", "2026-01-01 00:00:00,Año Nuevo", ",x"]


def test_multi_sheet_one_csv_each():
    out = mod.xlsx_to_csvs(_book(("a", [[1]]), ("b", [[2]])), "landing/x")
    assert sorted(out) == ["landing/x__a.csv", "landing/x__b.csv"]


def test_handler_deletes_xlsx_after_writing_csv():
    calls = []
    body = _book(("Hoja1", [[1]]))
    mod.s3 = types.SimpleNamespace(
        get_object=lambda **k: {"Body": io.BytesIO(body)},
        put_object=lambda **k: calls.append(("put", k["Key"])),
        delete_object=lambda **k: calls.append(("delete", k["Key"])),
    )
    event = {"Records": [{"s3": {"bucket": {"name": "b"}, "object": {"key": "landing/c/f+x.xlsx"}}}]}
    mod.handler(event, None)
    assert calls == [("put", "landing/c/f x.csv"), ("delete", "landing/c/f x.xlsx")]


if __name__ == "__main__":
    test_single_sheet_keeps_name()
    test_multi_sheet_one_csv_each()
    test_handler_deletes_xlsx_after_writing_csv()
    print("ok")
