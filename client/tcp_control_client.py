"""TCP Control Client handling handshake, authentication, and state synchronization."""

from __future__ import annotations

import json
import logging
import queue
import socket
import threading
from typing import Callable, Optional

from common.constants import (
    CONNECTION_TIMEOUT,
    DEFAULT_HOST,
    DEFAULT_TCP_PORT,
    STATUS_OK,
)
from common.protocol import (
    MsgType,
    Packet,
    recv_tcp_packet,
    send_tcp_packet,
)

logger = logging.getLogger(__name__)


class TCPControlClient:
    """Client worker managing connection to the TCP Control Server."""

    def __init__(
        self,
        server_host: str = DEFAULT_HOST,
        server_port: int = DEFAULT_TCP_PORT,
        on_user_list_update: Optional[Callable[[list[dict]], None]] = None,
    ) -> None:
        self.server_host = server_host
        self.server_port = server_port
        self.on_user_list_update = on_user_list_update
        self.user_list_queue: queue.Queue = queue.Queue()
        self.token: Optional[str] = None
        self.username: Optional[str] = None

        self._sock: Optional[socket.socket] = None
        self._stopping = threading.Event()
        self._listen_thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()

    def connect(self) -> TCPControlClient:
        """Establish TCP connection with the control server."""
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.settimeout(CONNECTION_TIMEOUT)
        self._sock.connect((self.server_host, self.server_port))
        logger.info("Connected to TCP Control Server at %s:%d", self.server_host, self.server_port)
        return self

    def authenticate(self, username: str, udp_port: int) -> str:
        """Send AUTH_REQ and await AUTH_RESP from server; returns session token."""
        if not (1<=udp_port<=65535): 
            raise ValueError("A bound UDP port (1-65535) is required for authentication")
        if self._sock is None:
            raise RuntimeError("Not connected to server. Call connect() first.")

        req_payload = json.dumps({
            "username": username,
            "udp_port": udp_port,
        }).encode("utf-8")
        req_packet = Packet(MsgType.AUTH_REQ, payload=req_payload)

        send_tcp_packet(self._sock, req_packet)
        resp_packet = recv_tcp_packet(self._sock)

        if resp_packet.msg_type != MsgType.AUTH_RESP:
            raise ValueError(f"Expected AUTH_RESP, got MsgType: {resp_packet.msg_type}")

        resp_data = json.loads(resp_packet.payload.decode("utf-8"))
        if resp_data.get("status") != STATUS_OK:
            raise ValueError(resp_data.get("message", "Authentication rejected by server"))

        self.token = resp_data["token"]
        self.username = username
        logger.info("Authenticated successfully as '%s' (token: %s)", username, self.token[:8])

        # Switch to persistent background listener for server notifications (e.g., USER_LIST_UPDATE)
        self._sock.settimeout(None)
        self._stopping.clear()
        self._listen_thread = threading.Thread(
            target=self._listen_loop, name=f"tcp-listener-{username}", daemon=True
        )
        self._listen_thread.start()
        return self.token

    def _listen_loop(self) -> None:
        """Background loop receiving server notifications."""
        while not self._stopping.is_set():
            try:
                packet = recv_tcp_packet(self._sock)
            except (ConnectionResetError, BrokenPipeError, OSError):
                break

            if packet.msg_type == MsgType.USER_LIST_UPDATE:
                try:
                    data = json.loads(packet.payload.decode("utf-8"))
                    users = data.get("users", [])
                    self.user_list_queue.put(users)
                    if self.on_user_list_update:
                        self.on_user_list_update(users)
                except Exception as exc:
                    logger.warning("Failed to decode user list update: %s", exc)

    def disconnect(self) -> None:
        """Gracefully disconnect from the control server."""
        self._stopping.set()
        if self._sock:
            try:
                send_tcp_packet(self._sock, Packet(MsgType.DISCONNECT))
            except Exception:
                pass
            try:
                self._sock.close()
            except Exception:
                pass
            self._sock = None

        if self._listen_thread and self._listen_thread.is_alive():
            self._listen_thread.join(timeout=0.5)
        logger.info("Disconnected from TCP Control Server")
