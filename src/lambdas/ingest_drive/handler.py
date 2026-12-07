"""Copies the catalog files and the selected lote folders from Google Drive to landing/.

Incremental: the Drive changes cursor (startPageToken / newStartPageToken) lives in the
STATE_TABLE item SOURCE#GOOGLE_DRIVE / STATE#RETAIL_FILES. The first run (no cursor) and
any lote not synced before copy everything; later runs copy only files changed since the
cursor. The cursor only moves after every copy succeeded, so a failed run is retried whole.

Drive access uses the service account key in Secrets Manager; the Drive folders must be
shared with that service account's email. Step Functions sends {"run_id"} and forwards the
execution input.

LOTES. The default lotes come from the LOTES env var and include lote_03, which Drive only gets on
demo day: a default lote whose folder does not exist yet is skipped (and reported), not an error.
So the demo needs no input at all: upload lote_03 to Drive and start the execution with {}.
Passing {"lotes": [...]} overrides the default (a comma-separated string is accepted too) and
every lote named there must exist.

One cursor for all folders. The Drive changes cursor is shared, so each run must watch EVERY lote
that can change; asking only for lote_03 would advance the cursor past changes made in lote_01 or
lote_02, and they would never be copied. That is why the default lists all three lotes.

Layout. Landing is immutable: every copy goes to the folder of its ingest date, so a file changed
in Drive lands again next to (never over) the earlier copy, and bronze can reprocess any day.
    landing/lotes/lote=<lote>/ingest_date=<D>/<file>
    landing/catalogos/ingest_date=<D>/<file>
<D> is event["ingest_date"] (Step Functions sends the execution's start date, the same one
extract_neon and to_bronze get), else today UTC.

MIGRATION to the dated layout. Files landed before it (landing/lotes/<file>,
landing/lotes/lote=<lote>/<file>, landing/catalogos/<file>) are not read by bronze. Run the
pipeline once with {"full_refresh": true}: it copies the requested lotes and the catalog folder
whole into today's folders, without touching the cursor. The old undated files can then be
deleted or kept; bronze ignores them.
{"full_refresh": true} is also how to re-copy everything after any change to the landing layout.

Timing. Copies are streamed from Drive to S3, one file at a time. All three lotes are ~80 MB; a
run that copied lote_01 plus the catalogs (~19 MB) took 2 s, so even a full refresh of every lote
finishes far inside the 300 s timeout.
"""
import json
import os
from datetime import date, datetime, timezone

import boto3
from google.auth.transport.requests import AuthorizedSession
from google.oauth2 import service_account

DRIVE = "https://www.googleapis.com/drive/v3"
FOLDER = "application/vnd.google-apps.folder"
GOOGLE_NATIVE = "application/vnd.google-apps."  # folders, Docs, Sheets: no binary content to download
ALL_DRIVES = {"supportsAllDrives": True, "includeItemsFromAllDrives": True}
STATE_KEY = {"PK": "SOURCE#GOOGLE_DRIVE", "SK": "STATE#RETAIL_FILES"}
BUCKET = os.environ.get("BUCKET", "")

s3 = boto3.client("s3")


def _session():
    secret = boto3.client("secretsmanager").get_secret_value(SecretId=os.environ["GCP_SECRET_ID"])
    creds = service_account.Credentials.from_service_account_info(
        json.loads(secret["SecretString"]),
        scopes=["https://www.googleapis.com/auth/drive.readonly"],
    )
    return AuthorizedSession(creds)


def _get(session, path, params):
    r = session.get(f"{DRIVE}/{path}", params=params)
    r.raise_for_status()
    return r.json()


def _children(session, folder_id):
    items, token = [], None
    while True:
        body = _get(session, "files", {
            "q": f"'{folder_id}' in parents and trashed = false",
            "fields": "nextPageToken, files(id, name, mimeType)",
            "pageSize": 1000,
            "pageToken": token,
            **ALL_DRIVES,
        })
        items += body["files"]
        token = body.get("nextPageToken")
        if not token:
            return items


def _changes(session, token):
    """Files changed since token (removed/trashed left out) and the newStartPageToken for next run."""
    files = []
    while True:
        body = _get(session, "changes", {
            "pageToken": token,
            "fields": "nextPageToken, newStartPageToken, changes(removed, file(id, name, mimeType, parents, trashed))",
            "pageSize": 1000,
            "spaces": "drive",
            **ALL_DRIVES,
        })
        files += [c["file"] for c in body["changes"]
                  if not c.get("removed") and c.get("file") and not c["file"].get("trashed")]
        if "newStartPageToken" in body:  # only on the last page
            return files, body["newStartPageToken"]
        token = body["nextPageToken"]


def _copy(session, f, prefix):
    key = f"{prefix}{f['name']}"
    with session.get(f"{DRIVE}/files/{f['id']}", params={"alt": "media"}, stream=True) as r:
        r.raise_for_status()
        r.raw.decode_content = True
        s3.upload_fileobj(r.raw, BUCKET, key)  # streamed: large files never sit in memory
    return key


def sync(session, cursor, folders, full_folders):
    """Copies files changed since cursor inside folders ({folder id: landing prefix}), plus every
    file of full_folders. No cursor = first run, everything. Returns (copied keys, next cursor)."""
    if cursor is None:
        # Taken before copying, so files changed while we copy are picked up next run
        next_cursor = _get(session, "changes/startPageToken", {"supportsAllDrives": True})["startPageToken"]
        changed, full_folders = [], list(folders)
    else:
        changed, next_cursor = _changes(session, cursor)

    todo = {}  # file id -> (file, prefix); a file both changed and in a full folder is copied once
    for f in changed:
        prefix = next((folders[p] for p in f.get("parents", []) if p in folders), None)
        if prefix:
            todo[f["id"]] = (f, prefix)
    for folder_id in full_folders:
        for f in _children(session, folder_id):
            todo[f["id"]] = (f, folders[folder_id])

    copied = [_copy(session, f, prefix) for f, prefix in todo.values() if not f["mimeType"].startswith(GOOGLE_NATIVE)]
    return copied, next_cursor


def lote_prefixes(lote_ids, lotes, day):
    """{Drive folder id: landing prefix}, one Hive-style partition per lote and ingest date
    (landing/lotes/lote=lote_02/ingest_date=2026-12-07/), so later layers know which lote and day
    each file came from."""
    return {lote_ids[lote]: f"landing/lotes/lote={lote}/ingest_date={day}/" for lote in lotes}


def ingest_day(event, now):
    """The ingest date as YYYY-MM-DD: the event's, else now's. It becomes part of an S3 key, so
    anything that is not a date is refused."""
    return date.fromisoformat(event.get("ingest_date") or now.date().isoformat()).isoformat()


def requested_lotes(event, default):
    """(lotes, explicit): the lotes named in the event, else the comma-separated default.
    Accepts a list or a comma-separated string, so "lote_03" is not iterated letter by letter."""
    raw = event.get("lotes")
    if isinstance(raw, str):
        raw = raw.split(",")
    names = [str(x).strip() for x in (raw or []) if str(x).strip()]
    if names:
        return names, True
    return [x.strip() for x in default.split(",") if x.strip()], False


def resolve_lotes(lotes, explicit, available):
    """Split lotes into (present in Drive, skipped). A lote named explicitly that is missing is an
    error; a default lote that does not exist yet (lote_03 before demo day) is just skipped."""
    present = [lote for lote in lotes if lote in available]
    skipped = [lote for lote in lotes if lote not in available]
    if skipped and explicit:
        raise ValueError(f"lotes {skipped} not found in Drive; available: {sorted(available)}")
    return present, skipped


def is_full_refresh(event):
    """Only a real JSON true counts: bool("false") is True, so truthiness would be wrong."""
    return event.get("full_refresh") is True


def full_copy_lotes(lotes, synced_lotes, full_refresh):
    """Lotes to copy whole. A lote added after the cursor exists has no "changes" for its old
    files, so it is copied whole; full_refresh re-copies every requested lote (e.g. after the
    landing layout changes), without touching the stored cursor."""
    if full_refresh:
        return list(lotes)
    return [lote for lote in lotes if lote not in synced_lotes]


def save_state(table, state, cursor, lotes, run_id, now):
    """Writes the new cursor only if no other run moved it since we read it."""
    item = {
        **STATE_KEY,
        "entity_type": "SOURCE_STATE",
        "source_name": "google_drive",
        "resource_name": "retail_files",
        "cursor_type": "GOOGLE_DRIVE_PAGE_TOKEN",
        "cursor_value": cursor,
        "synced_lotes": sorted(set(state.get("synced_lotes", [])) | set(lotes)),
        "last_successful_sync": now,
        "updated_at": now,
    }
    if run_id:
        item["last_successful_run"] = f"RUN#{run_id}"
    old = state.get("cursor_value")
    try:
        if old is None:
            table.put_item(Item=item, ConditionExpression="attribute_not_exists(PK)")
        else:
            table.put_item(Item=item, ConditionExpression="cursor_value = :old", ExpressionAttributeValues={":old": old})
        return True
    except table.meta.client.exceptions.ConditionalCheckFailedException:
        # A concurrent run saved first; keeping its cursor only means some files get copied again
        print(json.dumps({"warning": "cursor moved by another run; not overwritten"}))
        return False


def handler(event, context):
    event = event or {}
    session = _session()
    table = boto3.resource("dynamodb").Table(os.environ["STATE_TABLE"])
    state = table.get_item(Key=STATE_KEY, ConsistentRead=True).get("Item", {})

    lote_ids = {f["name"]: f["id"] for f in _children(session, os.environ["LOTES_FOLDER_ID"]) if f["mimeType"] == FOLDER}
    requested, explicit = requested_lotes(event, os.environ["LOTES"])
    # Only lotes that exist are copied AND recorded as synced: a skipped lote must not be marked synced
    lotes, skipped = resolve_lotes(requested, explicit, lote_ids)

    now = datetime.now(timezone.utc)
    day = ingest_day(event, now)
    catalog_id = os.environ["CATALOG_FOLDER_ID"]
    folders = {catalog_id: f"landing/catalogos/ingest_date={day}/"}
    folders.update(lote_prefixes(lote_ids, lotes, day))
    full_refresh = is_full_refresh(event)
    full = [lote_ids[lote] for lote in full_copy_lotes(lotes, state.get("synced_lotes", []), full_refresh)]
    if full_refresh:
        full.append(catalog_id)

    copied, cursor = sync(session, state.get("cursor_value"), folders, full)
    save_state(table, state, cursor, lotes, event.get("run_id"), now.strftime("%Y-%m-%dT%H:%M:%SZ"))

    print(json.dumps({"copied": copied, "skipped_lotes": skipped}))
    return {"copied": len(copied), "keys": copied, "skipped_lotes": skipped}
