"""Cloud mirror of the bot's mutable registration state, stored in a hidden
Google Sheets tab.

The bot already uses Google Sheets for enrollments, so this adds no account,
credential or paid service: every state change can be mirrored to a hidden
``_bot_state`` tab in the same spreadsheet. The bundle is zlib-compressed JSON,
base64-encoded, and split across cells because Google Sheets allows at most
50,000 characters per cell.

Local files are always written first and stay authoritative. Cloud reads and
writes are best-effort: a network or Sheets failure only prints a line and
never blocks a booking. On startup the cloud copy is restored only when it is
newer than the local snapshot, or when this is a fresh machine with no local
snapshot. That makes a cold machine boot from the last mirror while a normal
restart keeps its newer local state.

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
import threading
import time
import zlib

TAB_NAME = "_bot_state"
BUNDLE_VERSION = 1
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
    "timestamps.csv",
    "registered_teams.csv",
    "special_registered_teams.csv",
)
FILE_PATTERNS = ("lobby_*_teams.json", "alt_lobby_*_teams.json")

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


def _local_saved_at():
    path = os.path.join(_state_dir(), "state_snapshot.json")
    try:
        with open(path, "r", encoding="utf-8") as fh:
            payload = json.load(fh)
        ts = _parse_ts(payload.get("saved_at"))
        if ts is not None:
            return ts
    except Exception:
        pass
    try:
        return _dt.datetime.fromtimestamp(os.path.getmtime(path), tz=_dt.timezone.utc)
    except Exception:
        return None


def _build_bundle():
    """Return (saved_at_iso, compressed_bytes) for the current state files."""
    files = {}
    for name in _state_files():
        try:
            with open(os.path.join(_state_dir(), name), "r", encoding="utf-8") as fh:
                files[name] = fh.read()
        except FileNotFoundError:
            continue
        except Exception as e:
            print(f"[cloud-state] read {name} failed (non-fatal): {e}")

    local_at = _local_saved_at()
    saved_at = local_at.isoformat(timespec="seconds") if local_at else _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds")
    payload = {"version": BUNDLE_VERSION, "saved_at": saved_at, "files": files}
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return saved_at, zlib.compress(raw, 9)


def _encode_bundle(saved_at, compressed):
    digest = hashlib.sha256(compressed).hexdigest()
    encoded = base64.b64encode(compressed).decode("ascii")
    chunks = [encoded[i:i + CELL_CHUNK] for i in range(0, len(encoded), CELL_CHUNK)] or [""]
    header = json.dumps({
        "v": BUNDLE_VERSION,
        "saved_at": saved_at,
        "sha256": digest,
        "chunks": len(chunks),
    }, separators=(",", ":"))
    return header, chunks


def _decode_bundle(values):
    if not values or not values[0] or not values[0][0]:
        return None
    try:
        header = json.loads(values[0][0])
        count = int(header.get("chunks") or 0)
        chunks = []
        for row in values[1:]:
            if not row:
                continue
            chunk = row[0]
            if chunk:
                chunks.append(chunk)
            if len(chunks) >= count:
                break
        if count <= 0 or len(chunks) != count:
            raise ValueError("chunk count mismatch")
        compressed = base64.b64decode("".join(chunks), validate=True)
        if hashlib.sha256(compressed).hexdigest() != header.get("sha256"):
            raise ValueError("checksum mismatch")
        payload = json.loads(zlib.decompress(compressed).decode("utf-8"))
        if not isinstance(payload.get("files"), dict):
            raise ValueError("bundle has no files")
        return payload
    except Exception as e:
        print(f"[cloud-state] cloud bundle is unreadable: {e}")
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

    saved_at, compressed = _build_bundle()
    header, chunks = _encode_bundle(saved_at, compressed)
    values = [[header]] + [[chunk] for chunk in chunks]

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
        return _decode_bundle(ws.get_all_values())
    except Exception as e:
        print(f"[cloud-state] pull failed (non-fatal): {e}")
        return None


def _restore_sync():
    payload = _pull_sync()
    if not payload:
        return False
    files = payload.get("files") or {}
    if "state_snapshot.json" not in files:
        return False

    cloud_at = _parse_ts(payload.get("saved_at"))
    local_at = _local_saved_at()
    if local_at is not None and cloud_at is not None and local_at >= cloud_at:
        print("[cloud-state] local state is as new as cloud; keeping local")
        return False

    written = 0
    for name, content in files.items():
        if not _allowed_name(name) or not isinstance(content, str):
            continue
        try:
            path = os.path.join(_state_dir(), name)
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

    if written:
        print(f"[cloud-state] restored {written} file(s) from cloud ({payload.get('saved_at')})")
    return written > 0


async def restore_if_newer():
    """Pull the cloud bundle when it is newer than local state. Never raises."""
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
