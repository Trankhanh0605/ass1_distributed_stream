"""Thread-safe session manager tracking authenticated clients and their endpoints."""

from __future__ import annotations

from dataclasses import dataclass, field
import logging
import threading
import time
from typing import Iterable, Optional
import uuid

logger = logging.getLogger(__name__)
Address = tuple[str, int]


@dataclass(frozen=True)
class Session:
    """Authenticated identity and its endpoints, supplied by the TCP control layer."""

    username: str
    token: str
    udp_address: Address
    tcp_address: Optional[Address] = None
    created_at: float = field(default_factory=time.time)


class SessionManager:
    """Thread-safe registry for active user sessions across TCP and UDP channels."""

    def __init__(self) -> None:
        self._by_username: dict[str, Session] = {}
        self._by_token: dict[str, Session] = {}
        self._last_seen: dict[str, float] = {}
        self._lock = threading.Lock()

    def register(self, username: str, udp_port: int, client_ip: str,
                 tcp_address: Optional[Address] = None) -> Session:
        """Register a new authenticated user, returning their unique Session."""
        if not username or not isinstance(username, str):
            raise ValueError("Username must be a non-empty string")
        if not (1 <= udp_port <= 65535):
            raise ValueError("UDP port must be between 1 and 65535")

        with self._lock:
            if username in self._by_username:
                raise ValueError(f"Username '{username}' is already in use")

            token = uuid.uuid4().hex
            udp_address = (client_ip, udp_port)

            # Ensure unique UDP endpoint
            for s in self._by_username.values():
                if s.udp_address == udp_address:
                    raise ValueError(f"UDP endpoint {udp_address} already bound to '{s.username}'")

            session = Session(
                username=username,
                token=token,
                udp_address=udp_address,
                tcp_address=tcp_address,
            )

            self._by_username[username] = session
            self._by_token[token] = session
            self._last_seen[token] = time.time()
            logger.info("Registered session for '%s' (UDP %s:%d, token %s)",
                        username, client_ip, udp_port, token[:8])
            return session

    def remove(self, username: str) -> Optional[Session]:
        """Revoke a session by username."""
        with self._lock:
            session = self._by_username.pop(username, None)
            if session:
                self._by_token.pop(session.token, None)
                self._last_seen.pop(session.token, None)
                logger.info("Removed session for '%s'", username)
            return session

    def remove_by_token(self, token: str) -> Optional[Session]:
        """Revoke a session by token."""
        with self._lock:
            session = self._by_token.pop(token, None)
            if session:
                self._by_username.pop(session.username, None)
                self._last_seen.pop(token, None)
                logger.info("Removed session for '%s' by token", session.username)
            return session

    def get_by_token(self, token: str) -> Optional[Session]:
        """Lookup session by authentication token."""
        with self._lock:
            return self._by_token.get(token)

    def get_by_username(self, username: str) -> Optional[Session]:
        """Lookup session by username."""
        with self._lock:
            return self._by_username.get(username)

    def list_sessions(self) -> list[Session]:
        """Return a snapshot list of all active sessions."""
        with self._lock:
            return list(self._by_username.values())

    def update_last_seen(self, token: str) -> bool:
        """Update last seen timestamp for a session."""
        with self._lock:
            if token in self._by_token:
                self._last_seen[token] = time.time()
                return True
            return False

    def get_stale_sessions(self, timeout_seconds: float) -> list[Session]:
        """Return sessions that have not checked in within timeout_seconds."""
        now = time.time()
        stale = []
        with self._lock:
            for token, last in self._last_seen.items():
                if now - last > timeout_seconds:
                    session = self._by_token.get(token)
                    if session:
                        stale.append(session)
        return stale
