"""Buffered command log with periodic flush.

`log()` is called from the event loop and only appends to memory. A background
task calls `flush()` through ``asyncio.to_thread`` every few minutes, so disk
I/O never blocks command handling. A crash can lose at most one flush interval;
a clean shutdown flushes everything.
"""

from __future__ import annotations

import os
import threading


class CommandLog:
    """Thread-safe append-only log with a bounded in-memory buffer."""

    def __init__(self, path="command_log.txt", max_bytes=10 * 1024 * 1024, max_buffer=5000):
        self.path = path
        self.max_bytes = max_bytes
        self.max_buffer = max_buffer
        self._buffer = []
        self._lock = threading.Lock()

    def log(self, line):
        """Queue one line. Cheap enough to call from the event loop."""
        line = (line or "").replace("\n", " ").strip()
        if not line:
            return
        with self._lock:
            if len(self._buffer) >= self.max_buffer:
                # Keep the newest entries; a command storm can't eat memory.
                del self._buffer[0]
            self._buffer.append(line)

    def flush(self):
        """Write buffered lines to disk. Safe to call from any thread."""
        with self._lock:
            if not self._buffer:
                return 0
            batch = self._buffer
            self._buffer = []
        try:
            self._rotate_if_needed()
            with open(self.path, "a", encoding="utf-8") as fh:
                fh.write("\n".join(batch) + "\n")
            return len(batch)
        except Exception as exc:
            # Keep the entries for the next flush; a full disk is not a reason
            # to silently lose the audit trail.
            with self._lock:
                self._buffer[0:0] = batch
            print(f"[command-log] flush failed: {exc}")
            return 0

    def _rotate_if_needed(self):
        try:
            if os.path.getsize(self.path) > self.max_bytes:
                os.replace(self.path, self.path + ".1")
        except FileNotFoundError:
            pass
