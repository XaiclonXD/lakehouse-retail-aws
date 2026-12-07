"""ingest_drive's lote logic: pure functions, no AWS, Google or moto needed."""
import importlib.util
import pathlib
import sys
import types
from datetime import datetime, timezone
from unittest import mock

import pytest

ROOT = pathlib.Path(__file__).parents[2]


def _load_handler():
    """Load the handler with stand-ins for the libraries it imports at module level, only for the
    duration of the import: sys.modules is restored afterwards so other tests see the real ones."""
    stubs = {}
    for name in ("google", "google.auth", "google.auth.transport", "google.auth.transport.requests", "google.oauth2"):
        stubs[name] = types.ModuleType(name)
    stubs["google.auth.transport.requests"].AuthorizedSession = object
    stubs["google.oauth2"].service_account = None
    try:
        import boto3  # noqa: F401
    except ImportError:
        stubs["boto3"] = types.SimpleNamespace(client=lambda *a, **k: None, resource=lambda *a, **k: None)
    spec = importlib.util.spec_from_file_location("ingest_drive_lotes", ROOT / "src/lambdas/ingest_drive/handler.py")
    module = importlib.util.module_from_spec(spec)
    with mock.patch.dict(sys.modules, stubs):
        spec.loader.exec_module(module)
    return module


drive = _load_handler()


def test_each_lote_lands_in_its_own_partition_by_day():
    prefixes = drive.lote_prefixes({"lote_01": "id1", "lote_02": "id2", "lote_03": "id3"}, ["lote_01", "lote_02"],
                                   "2026-12-07")
    assert prefixes == {"id1": "landing/lotes/lote=lote_01/ingest_date=2026-12-07/",
                        "id2": "landing/lotes/lote=lote_02/ingest_date=2026-12-07/"}


def test_ingest_day_comes_from_the_event_else_today_and_must_be_a_date():
    now = datetime(2026, 12, 7, 23, 59, tzinfo=timezone.utc)
    assert drive.ingest_day({"ingest_date": "2026-12-06"}, now) == "2026-12-06"
    assert drive.ingest_day({}, now) == "2026-12-07"
    for bad in ("../../x", "2026-13-01", "hoy"):
        with pytest.raises(ValueError):
            drive.ingest_day({"ingest_date": bad}, now)


def test_only_unsynced_lotes_are_copied_whole():
    assert drive.full_copy_lotes(["lote_01", "lote_02"], ["lote_01"], False) == ["lote_02"]


def test_full_refresh_copies_every_requested_lote_again():
    assert drive.full_copy_lotes(["lote_01", "lote_02"], ["lote_01", "lote_02"], True) == ["lote_01", "lote_02"]


def test_full_refresh_only_counts_a_real_json_true():
    assert drive.is_full_refresh({"full_refresh": True}) is True
    for value in ("false", "true", "", 0, 1, None):
        assert drive.is_full_refresh({"full_refresh": value}) is False, value
    assert drive.is_full_refresh({}) is False


def test_lotes_default_comes_from_the_env_var():
    assert drive.requested_lotes({}, "lote_01, lote_02,lote_03") == (["lote_01", "lote_02", "lote_03"], False)
    assert drive.requested_lotes({"lotes": None}, "lote_01") == (["lote_01"], False)
    assert drive.requested_lotes({"lotes": []}, "lote_01") == (["lote_01"], False)


def test_lotes_in_the_event_override_the_default():
    assert drive.requested_lotes({"lotes": ["lote_03"]}, "lote_01,lote_02") == (["lote_03"], True)


def test_lotes_as_text_are_not_iterated_letter_by_letter():
    assert drive.requested_lotes({"lotes": "lote_03"}, "lote_01") == (["lote_03"], True)
    assert drive.requested_lotes({"lotes": "lote_02, lote_03"}, "lote_01") == (["lote_02", "lote_03"], True)


def test_a_default_lote_missing_from_drive_is_skipped_not_an_error():
    present, skipped = drive.resolve_lotes(["lote_01", "lote_02", "lote_03"], False, {"lote_01": "a", "lote_02": "b"})
    assert (present, skipped) == (["lote_01", "lote_02"], ["lote_03"])


def test_a_lote_named_explicitly_must_exist():
    with pytest.raises(ValueError, match="lote_09"):
        drive.resolve_lotes(["lote_09"], True, {"lote_01": "a"})
