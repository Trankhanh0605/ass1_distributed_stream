"""Persistent chat history so messages survive a server restart.

Messages are appended to a JSON Lines file (one JSON object per line). The
file is created readable only by its owner because it holds private messages.
Only chat text, names and timestamps are stored: never tokens or passwords.
The server relays chat in plaintext internally, so the file is plaintext too;
protect it with file permissions or disk encryption.

Pass ``path=None`` to keep the history in memory only (lost on restart).
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from collections import deque
from typing import Optional

logger = logging.getLogger(__name__)

DEFAULT_MAX_MESSAGES = 1000   # messages kept in memory and on disk
DEFAULT_REPLAY_LIMIT = 50     # messages replayed to a client at login
_MAX_TEXT_LENGTH = 8192       # defensive cap when loading a damaged file


class ChatHistory:
    """Thread-safe bounded chat log with optional file persistence."""

    def __init__(self, path: Optional[str] = None,
                 max_messages: int = DEFAULT_MAX_MESSAGES) -> None:
        if max_messages <= 0:
            raise ValueError("max_messages must be positive")
        self.path = path
        self.max_messages = max_messages
        self._messages: deque[dict] = deque(maxlen=max_messages)
        self._lock = threading.Lock()
        self._file = None
        if path:
            self._load(path)
            self._file = self._open_append(path)

    @staticmethod
    def _valid(entry: object) -> bool:
        if not isinstance(entry, dict):
            return False
        kind, sender = entry.get("kind"), entry.get("sender")
        message, recipient = entry.get("message"), entry.get("recipient")
        ts = entry.get("ts")
        if kind not in ("broadcast", "unicast"):
            return False
        if not isinstance(sender, str) or not sender:
            return False
        if not isinstance(message, str) or not message or len(message) > _MAX_TEXT_LENGTH:
            return False
        if isinstance(ts, bool) or not isinstance(ts, (int, float)):
            return False
        if kind == "unicast":
            return isinstance(recipient, str) and bool(recipient)
        return recipient is None

    def _load(self, path: str) -> None:
        """Read the last ``max_messages`` valid lines; compact if the file is longer."""
        if not os.path.exists(path):
            return
        total = skipped = 0
        try:
            with open(path, "r", encoding="utf-8") as handle:
                for line in handle:
                    line = line.strip()
                    if not line:
                        continue
                    total += 1
                    try:
                        entry = json.loads(line)
                    except ValueError:
                        skipped += 1
                        continue
                    if self._valid(entry):
                        self._messages.append(entry)
                    else:
                        skipped += 1
        except OSError:
            logger.warning("Could not read chat history file", exc_info=True)
            return
        if skipped:
            logger.warning("Skipped %d damaged line(s) in the chat history file", skipped)
        if total - skipped > len(self._messages) or skipped:
            self._rewrite(path)

    def _rewrite(self, path: str) -> None:
        """Atomically replace the file with just the retained messages."""
        temp = f"{path}.tmp"
        try:
            fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                for entry in self._messages:
                    handle.write(json.dumps(entry, ensure_ascii=False, separators=(",", ":")) + "\n")
            os.replace(temp, path)
        except OSError:
            logger.warning("Could not compact the chat history file", exc_info=True)

    @staticmethod
    def _open_append(path: str):
        directory = os.path.dirname(os.path.abspath(path))
        os.makedirs(directory, exist_ok=True)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        return os.fdopen(fd, "a", encoding="utf-8")

    def append(self, kind: str, sender: str, message: str,
               recipient: Optional[str] = None, ts: Optional[float] = None) -> dict:
        """Record one delivered chat message and return the stored entry."""
        entry = {"ts": float(time.time() if ts is None else ts), "kind": kind,
                 "sender": sender, "recipient": recipient, "message": message}
        if not self._valid(entry):
            raise ValueError("invalid chat history entry")
        with self._lock:
            self._messages.append(entry)
            if self._file is not None:
                try:
                    self._file.write(json.dumps(entry, ensure_ascii=False,
                                                separators=(",", ":")) + "\n")
                    self._file.flush()
                except OSError:
                    logger.warning("Could not write chat history", exc_info=True)
        return entry

    def recent_for(self, username: str, limit: int = DEFAULT_REPLAY_LIMIT) -> list[dict]:
        """Return up to ``limit`` newest messages ``username`` may see, oldest first.

        Everyone sees broadcasts; a private message is visible only to its
        sender and its recipient.
        """
        if limit <= 0:
            return []
        with self._lock:
            visible = [dict(e) for e in self._messages
                       if e["kind"] == "broadcast"
                       or username in (e["sender"], e["recipient"])]
        return visible[-limit:]

    def __len__(self) -> int:
        with self._lock:
            return len(self._messages)

    def close(self) -> None:
        with self._lock:
            if self._file is not None:
                try:
                    self._file.close()
                except OSError:
                    pass
                self._file = None
