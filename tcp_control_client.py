"""TCP Control Client handling handshake, authentication, and state synchronization."""

from __future__ import annotations

import json
import logging
import queue
import socket
import threading
from typing import Callable, Optional

from client.heartbeat import HeartbeatMonitor
from common.constants import (
    CONNECTION_TIMEOUT,
    DEFAULT_HOST,
    DEFAULT_TCP_PORT,
    HEARTBEAT_INTERVAL,
    HEARTBEAT_TIMEOUT,
    STATUS_OK,
)
from common.crypto import open_packet, seal_packet
from common.protocol import (
    MsgType,
    Packet,
    recv_tcp_packet,
    send_tcp_packet,
)

logger = logging.getLogger(__name__)


class TCPControlClient:
    """Client worker managing connection to the TCP Control Server.

    ``key`` (from ``common.crypto.derive_key``) turns on AES-256-GCM for every
    packet; it must match the server's key. ``on_disconnect(reason)`` is called
    once if the connection is lost (server gone, heartbeat timeout), but not
    after a deliberate ``disconnect()``.
    """

    def __init__(
        self,
        server_host: str = DEFAULT_HOST,
        server_port: int = DEFAULT_TCP_PORT,
        on_user_list_update: Optional[Callable[[list[dict]], None]] = None,
        key: Optional[bytes] = None,
        on_disconnect: Optional[Callable[[str], None]] = None,
        heartbeat_interval: float = HEARTBEAT_INTERVAL,
        heartbeat_timeout: float = HEARTBEAT_TIMEOUT,
    ) -> None:
        self.server_host = server_host
        self.server_port = server_port
        self.on_user_list_update = on_user_list_update
        self.key = key
        self.on_disconnect = on_disconnect
        self.user_list_queue: queue.Queue = queue.Queue()
        self.token: Optional[str] = None
        self.username: Optional[str] = None

        self._heartbeat_interval = heartbeat_interval
        self._heartbeat_timeout = heartbeat_timeout
        self._heartbeat: Optional[HeartbeatMonitor] = None
        self._sock: Optional[socket.socket] = None
        self._stopping = threading.Event()
        self._listen_thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        # Heartbeat, login and disconnect all write to the same socket.
        self._send_lock = threading.Lock()

    def _send(self, packet: Packet) -> None:
        """Encrypt (if a key is set) and send one packet; writers are serialized."""
        sock = self._sock
        if sock is None:
            raise ConnectionError("Not connected to server")
        if self.key is not None:
            packet = seal_packet(self.key, packet)
        with self._send_lock:
            send_tcp_packet(sock, packet)

    def _recv(self) -> Packet:
        """Receive one packet and decrypt it if a key is set."""
        packet = recv_tcp_packet(self._sock)
        return open_packet(self.key, packet) if self.key is not None else packet

    def _connection_lost(self, reason: str) -> None:
        """Clean up after an unexpected loss and notify the owner exactly once."""
        with self._lock:
            if self._stopping.is_set():
                return
            self._stopping.set()
        logger.warning("Lost connection to server: %s", reason)
        if self._heartbeat is not None:
            self._heartbeat.stop()
        sock = self._sock
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass
        if self.on_disconnect is not None:
            try:
                self.on_disconnect(reason)
            except Exception:
                logger.exception("on_disconnect callback failed")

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

        try:
            self._send(req_packet)
            resp_packet = self._recv()
        except OSError as exc:
            # The server closes silently when it cannot decrypt our packet.
            raise ValueError(
                "Server closed the connection during login (wrong room password or server unavailable)"
            ) from exc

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
        self._heartbeat = HeartbeatMonitor(
            send_heartbeat=lambda: self._send(Packet(MsgType.HEARTBEAT)),
            on_timeout=lambda: self._connection_lost("server heartbeat timed out"),
            interval=self._heartbeat_interval,
            timeout=self._heartbeat_timeout,
        ).start()
        return self.token

    def _listen_loop(self) -> None:
        """Background loop receiving server notifications."""
        while not self._stopping.is_set():
            try:
                packet = self._recv()
            except (ConnectionResetError, BrokenPipeError, OSError):
                break
            except ValueError as exc:
                # Undecryptable or malformed data on a TCP stream cannot be resynchronized.
                logger.warning("Invalid packet from server: %s", exc)
                break

            if self._heartbeat is not None:
                self._heartbeat.notify_alive()
            if packet.msg_type == MsgType.USER_LIST_UPDATE:
                try:
                    data = json.loads(packet.payload.decode("utf-8"))
                    users = data.get("users", [])
                    self.user_list_queue.put(users)
                    if self.on_user_list_update:
                        self.on_user_list_update(users)
                except Exception as exc:
                    logger.warning("Failed to decode user list update: %s", exc)

        # Reached when the stream ends; a no-op after a deliberate disconnect().
        self._connection_lost("connection to server closed")

    def disconnect(self) -> None:
        """Gracefully disconnect from the control server."""
        self._stopping.set()
        if self._heartbeat is not None:
            self._heartbeat.stop()
        if self._sock:
            try:
                self._send(Packet(MsgType.DISCONNECT))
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
