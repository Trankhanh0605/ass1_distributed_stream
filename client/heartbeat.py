"""Client-side keepalive: send HEARTBEAT periodically and detect a dead server.

The TCP control server drops a client that stays silent for
``HEARTBEAT_TIMEOUT`` seconds, so every connected client runs one monitor.
The monitor does not know about sockets: the owner supplies a
``send_heartbeat`` callable and calls ``notify_alive()`` whenever *any* packet
arrives from the server (the server echoes each heartbeat, and roster updates
also count). If nothing arrives within ``timeout`` seconds, or sending fails,
``on_timeout`` is called once and the monitor stops.
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Callable, Optional

from common.constants import HEARTBEAT_INTERVAL, HEARTBEAT_TIMEOUT

logger = logging.getLogger(__name__)


class HeartbeatMonitor:
    """Background thread that sends keepalives and watches for server silence."""

    def __init__(
        self,
        send_heartbeat: Callable[[], None],
        on_timeout: Callable[[], None],
        interval: float = HEARTBEAT_INTERVAL,
        timeout: float = HEARTBEAT_TIMEOUT,
    ) -> None:
        if not (interval > 0 and timeout > interval):
            raise ValueError("Invalid interval and timeout variables")
        self.send_heartbeat = send_heartbeat
        self.on_timeout = on_timeout
        self.interval = interval
        self.timeout = timeout

        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        self._last_alive = time.monotonic()

    def start(self) -> HeartbeatMonitor:
        """Start the background thread once; the silence clock begins now."""
        with self._lock:
            if self._thread is None:
                self._last_alive = time.monotonic()
                self._thread = threading.Thread(
                    target=self._run, name="heartbeat-monitor", daemon=True
                )
                self._thread.start()
        return self

    def stop(self) -> None:
        """Stop sending; safe to call repeatedly and from inside ``on_timeout``."""
        self._stop_event.set()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=self.interval + 0.5)

    def notify_alive(self) -> None:
        """Record that the server was heard from; call on every received packet."""
        with self._lock:
            self._last_alive = time.monotonic()

    def _silent_for(self) -> float:
        with self._lock:
            return time.monotonic() - self._last_alive

    def _run(self) -> None:
        # Event.wait doubles as the sleep, so stop() interrupts it immediately.
        while not self._stop_event.wait(self.interval):
            try:
                self.send_heartbeat()
            except (OSError, ValueError) as exc:
                logger.warning("Heartbeat send failed: %s", exc)
                self._fire_timeout()
                return
            if self._silent_for() > self.timeout:
                logger.warning("No packet from server for %.1fs", self.timeout)
                self._fire_timeout()
                return

    def _fire_timeout(self) -> None:
        self._stop_event.set()
        try:
            self.on_timeout()
        except Exception:
            logger.exception("Heartbeat on_timeout callback failed")
