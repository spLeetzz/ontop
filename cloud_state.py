"""Cloud mirror of the bot's mutable registration state, stored in a hidden
Google Sheets tab.

The bot already uses Google Sheets for enrollments, so this adds no account,
credential or paid service: every state change can be mirrored to a hidden
``_bot_state`` tab in the same spreadsheet. Each file is compressed and
checksummed independently, then split across cells because Google Sheets
allows at most 50,000 characters per cell. A damaged file is skipped instead
of discarding every other file; the previous whole-bundle format is also
salvaged on a best-effort basis.

Local files are always written first and stay authoritative. Cloud reads and
writes are best-effort: a network or Sheets failure only prints a line and
never blocks a booking. On startup the cloud copy is restored when it is
newer than local state, when the local snapshot is missing or unusable, or
when ``CLOUD_STATE_FORCE_RESTORE=1`` asks for a one-boot forced restore.
That makes a cold machine boot from the last mirror while a normal restart
keeps its newer local state.

Only data files are mirrored: ``.env``, the Google service-account key and the
bot log are deliberately left out.
"""

from __future__ import annotations

import asyncio
import base64
import datetime as _dt
import fnmatch
import glob
import hashlib
import json
import os
import re
import shutil
import threading
import time
import zlib

TAB_NAME = "_bot_state"
FORMAT_VERSION = 2
LEGACY_FORMAT_VERSION = 1
CELL_CHUNK = 40_000  # Google Sheets hard limit is 50,000 chars per cell
NEW_TAB_ROWS = 200  # plenty for the current bundle; outliers extend it on write
PUSH_DEBOUNCE_SECONDS = 1.0
PUSH_RETRY_SECONDS = 30.0

CORE_FILES = (
    "state_snapshot.json",
    "cancelled_slots.json",
    "lobby_details.json",
    "lobby_details2.json",
    "mod_panel.json",
    "bgmi_air_answers.json",
    "bgmi_air_answers.jsonl",
    "bgmi_air_answers.csv",
    "player_discord_ids.csv",
    "timestamps.csv",
    "registered_teams.csv",
    "special_registered_teams.csv",
)
FILE_PATTERNS = ("lobby_*_teams.json", "alt_lobby_*_teams.json")
_FILE_PRIORITY = {
    "state_snapshot.json": 0,
    "cancelled_slots.json": 1,
    "lobby_details.json": 2,
    "lobby_details2.json": 3,
    "mod_panel.json": 4,
}

_push_task = None
_push_timer = None
_worksheet_cache = None
_dirty = threading.Event()
_push_lock = threading.Lock()


def enabled():
    """Cloud mirror is on by default; STATE_CLOUD=0 turns it off (local dev)."""
    value = os.environ.get("STATE_CLOUD", "1")
    return str(value).strip().lower() not in ("0", "false", "no", "off")


def _state_dir():
    return os.environ.get("STATE_DIR") or os.path.dirname(os.path.abspath(__file__))


def _allowed_name(name):
    """Only our own flat data files, never a path from the cloud payload."""
    if not name or os.path.basename(name) != name:
        return False
    return name in CORE_FILES or any(fnmatch.fnmatch(name, p) for p in FILE_PATTERNS)


def _state_files():
    names = [name for name in CORE_FILES if os.path.exists(os.path.join(_state_dir(), name))]
    for pattern in FILE_PATTERNS:
        for path in glob.glob(os.path.join(_state_dir(), pattern)):
            name = os.path.basename(path)
            if name not in names:
                names.append(name)
    return sorted(names)


def _parse_ts(value):
    if not value:
        return None
    try:
        ts = _dt.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except Exception:
        return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=_dt.timezone.utc)
    return ts


def _force_restore():
    return str(os.environ.get("CLOUD_STATE_FORCE_RESTORE", "")).strip().lower() in ("1", "true", "yes", "on")


def _local_snapshot_state():
    """Return (timestamp_or_none, usable) for the local snapshot.

    A snapshot is usable only when it parses and has both state sections.
    Its file mtime is still returned for logging when the contents are bad,
    but that timestamp must not block a cloud restore.
    """
    path = os.path.join(_state_dir(), "state_snapshot.json")
    try:
        mtime = _dt.datetime.fromtimestamp(os.path.getmtime(path), tz=_dt.timezone.utc)
    except Exception:
        return None, False
    try:
        with open(path, "r", encoding="utf-8") as fh:
            payload = json.load(fh)
    except Exception:
        return mtime, False
    if not isinstance(payload, dict):
        return mtime, False
    if not isinstance(payload.get("open"), dict) or not isinstance(payload.get("t3"), dict):
        return mtime, False
    return _parse_ts(payload.get("saved_at")) or mtime, True


def _valid_file_content(name, content):
    if not isinstance(content, str):
        return False
    if not name.endswith(".json"):
        return True
    try:
        parsed = json.loads(content)
    except Exception:
        return False
    if name == "state_snapshot.json":
        return isinstance(parsed, dict) and isinstance(parsed.get("open"), dict) and isinstance(parsed.get("t3"), dict)
    return True


def _ordered_names(names):
    return sorted(names, key=lambda name: (_FILE_PRIORITY.get(name, 5), name))


def _read_state_files():
    files = {}
    for name in _ordered_names(_state_files()):
        try:
            with open(os.path.join(_state_dir(), name), "r", encoding="utf-8") as fh:
                files[name] = fh.read()
        except FileNotFoundError:
            continue
        except Exception as e:
            print(f"[cloud-state] read {name} failed (non-fatal): {e}")
    return files


def _encode_values(saved_at, files):
    """Encode each file independently so one bad file cannot sink the rest."""
    entries = []
    chunks = []
    for name, content in files.items():
        raw = content.encode("utf-8")
        encoded = base64.b64encode(zlib.compress(raw, 9)).decode("ascii")
        encoded_chunks = [encoded[i:i + CELL_CHUNK] for i in range(0, len(encoded), CELL_CHUNK)] or [""]
        entries.append({
            "name": name,
            "sha256": hashlib.sha256(raw).hexdigest(),
            "chunks": len(encoded_chunks),
        })
        chunks.extend(encoded_chunks)
    header = json.dumps({
        "v": FORMAT_VERSION,
        "saved_at": saved_at,
        "files": entries,
    }, separators=(",", ":"))
    return [[header]] + [[chunk] for chunk in chunks]


def _decode_v2(header, values):
    entries = header.get("files")
    if not isinstance(entries, list):
        print("[cloud-state] cloud header has no file table; ignoring it")
        return None
    files = {}
    skipped = 0
    cursor = 1
    for entry in entries:
        if not isinstance(entry, dict):
            skipped += 1
            continue
        name = entry.get("name")
        try:
            count = int(entry.get("chunks") or 0)
        except Exception:
            count = 0
        rows = values[cursor:cursor + count] if count > 0 else []
        cursor += count
        if not _allowed_name(name) or count <= 0:
            skipped += 1
            continue
        encoded = "".join(row[0] for row in rows if row and row[0])
        try:
            raw = zlib.decompress(base64.b64decode(encoded, validate=True))
            content = raw.decode("utf-8")
        except Exception as e:
            print(f"[cloud-state] skipping unreadable cloud file {name}: {e}")
            skipped += 1
            continue
        if hashlib.sha256(raw).hexdigest() != entry.get("sha256") or not _valid_file_content(name, content):
            print(f"[cloud-state] skipping cloud file {name}: checksum or content check failed")
            skipped += 1
            continue
        files[name] = content
    return {
        "saved_at": header.get("saved_at"),
        "files": files,
        "partial": skipped > 0,
        "skipped": skipped,
    }


def _salvage_zlib_text(compressed):
    """Decompress in small blocks, keeping the good prefix before damage."""
    decompressor = zlib.decompressobj()
    parts = []
    for offset in range(0, len(compressed), 256):
        try:
            parts.append(decompressor.decompress(compressed[offset:offset + 256]))
        except zlib.error:
            break
        if decompressor.eof:
            break
    return b"".join(parts).decode("utf-8", errors="ignore")


def _extract_v1_files(text):
    """Extract complete filename/content strings from partial bundle JSON."""
    match = re.search(r'"files"\s*:\s*\{', text)
    if not match:
        return {}
    decoder = json.JSONDecoder()
    files = {}
    pos = match.end()
    while pos < len(text):
        while pos < len(text) and text[pos] in " \t\r\n,":
            pos += 1
        if pos >= len(text) or text[pos] == "}":
            break
        try:
            name, pos = decoder.raw_decode(text, pos)
            while pos < len(text) and text[pos] in " \t\r\n":
                pos += 1
            if pos >= len(text) or text[pos] != ":":
                break
            pos += 1
            while pos < len(text) and text[pos] in " \t\r\n":
                pos += 1
            content, pos = decoder.raw_decode(text, pos)
        except Exception:
            break
        if isinstance(name, str) and isinstance(content, str):
            files[name] = content
    return files


def _decode_v1(header, values):
    try:
        count = int(header.get("chunks") or 0)
    except Exception:
        count = 0
    chunks = []
    for row in values[1:]:
        if row and row[0]:
            chunks.append(row[0])
        if count > 0 and len(chunks) >= count:
            break

    candidates = {}
    damaged = count <= 0 or len(chunks) != count
    try:
        compressed = base64.b64decode("".join(chunks), validate=True)
        if hashlib.sha256(compressed).hexdigest() != header.get("sha256"):
            damaged = True
        payload = json.loads(zlib.decompress(compressed).decode("utf-8"))
        if isinstance(payload.get("files"), dict):
            candidates = payload["files"]
            saved_at = payload.get("saved_at") or header.get("saved_at")
        else:
            damaged = True
            saved_at = header.get("saved_at")
    except Exception:
        damaged = True
        saved_at = header.get("saved_at")
        encoded = "".join(chunks).strip()
        encoded += "=" * (-len(encoded) % 4)
        try:
            text = _salvage_zlib_text(base64.b64decode(encoded, validate=False))
        except Exception:
            text = ""
        candidates = _extract_v1_files(text)

    files = {}
    skipped = 0
    for name, content in candidates.items():
        if _allowed_name(name) and _valid_file_content(name, content):
            files[name] = content
        else:
            skipped += 1
    if damaged or skipped:
        print(f"[cloud-state] legacy cloud bundle is damaged; salvaged {len(files)} file(s), skipped {skipped}")
    return {
        "saved_at": saved_at,
        "files": files,
        "partial": damaged or skipped > 0,
        "skipped": skipped,
    }


def _decode_values(values):
    if not values or not values[0] or not values[0][0]:
        return None
    try:
        header = json.loads(values[0][0])
    except Exception as e:
        print(f"[cloud-state] cloud header is unreadable: {e}")
        return None
    if not isinstance(header, dict):
        print("[cloud-state] cloud header is not an object; ignoring it")
        return None
    if header.get("v") == FORMAT_VERSION:
        return _decode_v2(header, values)
    if header.get("v") == LEGACY_FORMAT_VERSION:
        return _decode_v1(header, values)
    print(f"[cloud-state] unsupported cloud format {header.get('v')!r}; ignoring it")
    return None


def _spreadsheet():
    from constants import constants
    sheet = getattr(constants, "sheet", None)
    return getattr(sheet, "spreadsheet", None) if sheet is not None else None


def _worksheet(spreadsheet):
    global _worksheet_cache
    if _worksheet_cache is not None:
        return _worksheet_cache
    try:
        ws = spreadsheet.worksheet(TAB_NAME)
    except Exception:
        try:
            ws = spreadsheet.add_worksheet(title=TAB_NAME, rows=NEW_TAB_ROWS, cols=1)
        except Exception:
            # Another process may have created it between the two calls.
            ws = spreadsheet.worksheet(TAB_NAME)
    try:
        ws.hide()
    except Exception:
        pass
    _worksheet_cache = ws
    return ws


def _push_sync():
    # Serialize pushes so a slow older write can't land after a newer one.
    with _push_lock:
        return _push_sync_locked()


def _push_sync_locked():
    global _worksheet_cache
    spreadsheet = _spreadsheet()
    if spreadsheet is None:
        return False

    files = _read_state_files()
    local_at, _usable = _local_snapshot_state()
    saved_at = local_at.isoformat(timespec="seconds") if local_at else _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds")
    values = _encode_values(saved_at, files)

    for attempt in (0, 1):
        try:
            ws = _worksheet(spreadsheet)
            if len(values) > (ws.row_count or 0):
                try:
                    ws.resize(rows=len(values))
                except Exception:
                    pass  # update below may still work if Sheets auto-expands
            ws.update(values=values, range_name="A1:A%d" % len(values), raw=True)
            return True
        except Exception as e:
            _worksheet_cache = None
            if attempt == 0:
                time.sleep(1)
            else:
                print(f"[cloud-state] push failed (non-fatal): {e}")
    return False


def _pull_sync():
    spreadsheet = _spreadsheet()
    if spreadsheet is None:
        return None
    try:
        ws = spreadsheet.worksheet(TAB_NAME)
    except Exception:
        return None
    try:
        return _decode_values(ws.get_all_values())
    except Exception as e:
        print(f"[cloud-state] pull failed (non-fatal): {e}")
        return None


def _backup_existing(path):
    """Keep one copy of a file about to be replaced by a cloud restore."""
    try:
        root, ext = os.path.splitext(path)
        shutil.copy2(path, f"{root}.precloudrestore{ext}")
    except Exception as e:
        print(f"[cloud-state] backup of {os.path.basename(path)} failed (non-fatal): {e}")


def _restore_sync():
    payload = _pull_sync()
    if not payload:
        return False
    files = payload.get("files") or {}
    if not files:
        print("[cloud-state] cloud copy has no salvageable files; keeping local state")
        return False

    cloud_at = _parse_ts(payload.get("saved_at"))
    local_at, local_usable = _local_snapshot_state()
    forced = _force_restore()
    if not forced and local_usable:
        if cloud_at is None:
            print("[cloud-state] cloud timestamp is unreadable; keeping usable local state")
            return False
        if local_at is not None and local_at >= cloud_at:
            print("[cloud-state] local state is as new as cloud; keeping local")
            return False

    written = 0
    skipped = int(payload.get("skipped") or 0)
    for name, content in files.items():
        if not _allowed_name(name) or not _valid_file_content(name, content):
            skipped += 1
            continue
        try:
            path = os.path.join(_state_dir(), name)
            if os.path.exists(path):
                _backup_existing(path)
            tmp = path + ".cloudtmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                fh.write(content)
                fh.flush()
                try:
                    os.fsync(fh.fileno())
                except Exception:
                    pass
            os.replace(tmp, path)
            written += 1
        except Exception as e:
            print(f"[cloud-state] restore {name} failed (non-fatal): {e}")
            skipped += 1

    if written:
        note = f" ({payload.get('saved_at')})"
        if skipped:
            note += f" partial: skipped {skipped} damaged/invalid file(s)"
        elif payload.get("partial"):
            note += " partial"
        print(f"[cloud-state] restored {written} file(s) from cloud{note}")
    return written > 0


async def restore_on_startup():
    """Restore cloud state when newer, local state is unusable, or forced."""
    try:
        return await asyncio.to_thread(_restore_sync)
    except Exception as e:
        print(f"[cloud-state] restore failed (non-fatal): {e}")
        return False


def request_push():
    """Schedule a debounced push. Safe from the event loop or any thread."""
    if not enabled():
        return
    _dirty.set()
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        _schedule_thread_push()
        return

    global _push_task
    if _push_task is None or _push_task.done():
        _push_task = loop.create_task(_push_loop())


async def _push_loop():
    while True:
        _dirty.clear()
        await asyncio.sleep(PUSH_DEBOUNCE_SECONDS)
        try:
            ok = await asyncio.to_thread(_push_sync)
        except Exception as e:
            print(f"[cloud-state] push loop failed (non-fatal): {e}")
            ok = False
        if ok and not _dirty.is_set():
            return
        if not ok:
            await asyncio.sleep(PUSH_RETRY_SECONDS)


def _thread_push_loop():
    _dirty.clear()
    _push_sync()
    if _dirty.is_set():
        _schedule_thread_push()


def _schedule_thread_push():
    global _push_timer
    if _push_timer is not None and _push_timer.is_alive():
        return
    _push_timer = threading.Timer(PUSH_DEBOUNCE_SECONDS, _thread_push_loop)
    _push_timer.daemon = True
    _push_timer.start()


def flush(timeout=5.0):
    """Best-effort push while shutting down, without hanging systemd."""
    if not enabled():
        return False
    worker = threading.Thread(target=_push_sync, name="cloud-state-flush", daemon=True)
    worker.start()
    worker.join(timeout)
    if worker.is_alive():
        print("[cloud-state] shutdown push still running; leaving it to exit")
    return not worker.is_alive()
