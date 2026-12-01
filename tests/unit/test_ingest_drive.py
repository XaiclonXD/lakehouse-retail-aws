"""ingest_drive's lote layout logic: pure functions, no AWS, Google or moto needed."""
import importlib.util
import pathlib
import sys
import types

# The handler imports these at module level; stub only what is missing so the test runs anywhere
for name in ("google", "google.auth", "google.auth.transport", "google.auth.transport.requests", "google.oauth2"):
    sys.modules.setdefault(name, types.ModuleType(name))
if not hasattr(sys.modules["google.auth.transport.requests"], "AuthorizedSession"):
    sys.modules["google.auth.transport.requests"].AuthorizedSession = object
if not hasattr(sys.modules["google.oauth2"], "service_account"):
    sys.modules["google.oauth2"].service_account = None
try:
    import boto3  # noqa: F401
except ImportError:
    sys.modules["boto3"] = types.SimpleNamespace(client=lambda *a, **k: None, resource=lambda *a, **k: None)

ROOT = pathlib.Path(__file__).parents[2]
spec = importlib.util.spec_from_file_location("ingest_drive_layout", ROOT / "src/lambdas/ingest_drive/handler.py")
drive = importlib.util.module_from_spec(spec)
spec.loader.exec_module(drive)


def test_each_lote_lands_in_its_own_partition():
    prefixes = drive.lote_prefixes({"lote_01": "id1", "lote_02": "id2", "lote_03": "id3"}, ["lote_01", "lote_02"])
    assert prefixes == {"id1": "landing/lotes/lote=lote_01/", "id2": "landing/lotes/lote=lote_02/"}


def test_only_unsynced_lotes_are_copied_whole():
    assert drive.full_copy_lotes(["lote_01", "lote_02"], ["lote_01"], False) == ["lote_02"]


def test_full_refresh_copies_every_requested_lote_again():
    assert drive.full_copy_lotes(["lote_01", "lote_02"], ["lote_01", "lote_02"], True) == ["lote_01", "lote_02"]
