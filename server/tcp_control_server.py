"""TCP Control Server managing connection handshakes, authentication, and state."""
from __future__ import annotations

import json
import logging
import socket
import threading
from typing import Callable, Optional

from common.constants import (
    DEFAULT_BIND_HOST,
    DEFAULT_TCP_PORT,
    SOCKET_TIMEOUT,
    STATUS_ERROR,
    STATUS_OK,
    HEARTBEAT_TIMEOUT
)
from common.crypto import open_packet, seal_packet
from common.protocol import (
    MsgType,
    Packet,
    recv_tcp_packet,
    send_tcp_packet,
)
from server.session_manager import Session, SessionManager

logger = logging.getLogger(__name__)


class TCPControlServer:
    """Multi-threaded TCP server handling authentication and active user tracking.

    ``key`` (from ``common.crypto.derive_key``) turns on AES-256-GCM for every
    packet. Clients holding a different key cannot log in; the server drops
    their connection without a reply.
    """

    def __init__(
        self,
        host: str = DEFAULT_BIND_HOST,
        port: int = DEFAULT_TCP_PORT,
        session_manager: Optional[SessionManager] = None,
        key: Optional[bytes] = None,
        on_login: Optional[Callable[[Session], None]] = None,
    ) -> None:
        self.host = host
        self.port = port
        self.key = key
        # Called with the new Session after a successful login (e.g. history replay).
        self.on_login = on_login
        self.session_manager = session_manager or SessionManager()
        self._server_socket: Optional[socket.socket] = None
        self._stopping = threading.Event()
        self._accept_thread: Optional[threading.Thread] = None
        self._client_sockets: dict[str, socket.socket] = {}  # username -> socket
        # One write lock per socket: the roster broadcast and the heartbeat reply
        # run on different threads and must not interleave their bytes.
        self._send_locks: dict[socket.socket, threading.Lock] = {}
        self._lock = threading.Lock()

    def _send(self, sock: socket.socket, packet: Packet) -> None:
        """Encrypt (if a key is set) and send one packet on ``sock``, serialized per socket."""
        with self._lock:
            send_lock = self._send_locks.get(sock)
        if send_lock is None:
            raise ConnectionError("Connection is closed")
        if self.key is not None:
            packet = seal_packet(self.key, packet)
        with send_lock:
            send_tcp_packet(sock, packet)

    def _recv(self, sock: socket.socket) -> Packet:
        """Receive one packet and decrypt it if a key is set."""
        packet = recv_tcp_packet(sock)
        return open_packet(self.key, packet) if self.key is not None else packet

    @property
    def address(self) -> tuple[str, int]:
        """Return the bound (host, port) address of the listening socket."""
        if self._server_socket is None:
            raise RuntimeError("Server is not running")
        return self._server_socket.getsockname()

    def start(self) -> TCPControlServer:
        """Bind TCP socket and begin accepting client connections in the background."""
        self._server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_socket.bind((self.host, self.port))
        self._server_socket.listen(128)
        self._server_socket.settimeout(SOCKET_TIMEOUT)
        self._stopping.clear()

        self._accept_thread = threading.Thread(
            target=self._accept_loop, name="tcp-accept-worker", daemon=True
        )
        self._accept_thread.start()
        bound_ip, bound_port = self.address
        logger.info("TCP Control Server listening on %s:%d", bound_ip, bound_port)
        return self

    def _accept_loop(self) -> None:
        """Accept loop running on a background thread."""
        while not self._stopping.is_set():
            try:
                client_sock, client_addr = self._server_socket.accept()
            except socket.timeout:
                continue
            except OSError:
                break

            logger.info("Incoming TCP connection from %s:%d", client_addr[0], client_addr[1])
            worker = threading.Thread(
                target=self._handle_client,
                args=(client_sock, client_addr),
                daemon=True,
            )
            worker.start()

    def _handle_client(self, client_sock: socket.socket, client_addr: tuple[str, int]) -> None:
        """Handle control channel communication for a single connected client."""
        client_sock.settimeout(HEARTBEAT_TIMEOUT)
        username: Optional[str] = None
        session: Optional[Session] = None
        with self._lock:
            self._send_locks[client_sock] = threading.Lock()

        try:
            while not self._stopping.is_set():
                try:
                    packet = self._recv(client_sock)
                except (ConnectionResetError, BrokenPipeError, EOFError, OSError):
                    break
                except ValueError as err:
                    # Includes CryptoError: wrong room password or a tampered packet.
                    logger.warning("Rejected packet from %s: %s", client_addr, err)
                    break

                # 1. Handle Authentication Handshake (AUTH_REQ)
                if packet.msg_type == MsgType.AUTH_REQ:
                    try:
                        req_data = json.loads(packet.payload.decode("utf-8"))
                        req_username = req_data.get("username", "").strip()
                        udp_port = int(req_data.get("udp_port", 0))

                        # Register with SessionManager
                        session = self.session_manager.register(
                            username=req_username,
                            udp_port=udp_port,
                            client_ip=client_addr[0],
                            tcp_address=client_addr,
                        )
                        username = req_username

                        with self._lock:
                            self._client_sockets[username] = client_sock

                        # Return successful AUTH_RESP
                        resp_payload = json.dumps({
                            "status": STATUS_OK,
                            "token": session.token,
                            "message": "Authentication successful",
                        }).encode("utf-8")
                        self._send(client_sock, Packet(MsgType.AUTH_RESP, payload=resp_payload))

                        # Notify all clients of new roster
                        self.broadcast_user_list()
                        if self.on_login is not None:
                            try:
                                self.on_login(session)
                            except Exception:
                                # A failed replay must never drop a valid login.
                                logger.exception("on_login callback failed for '%s'", username)
                    except (ValueError, TypeError, AttributeError) as exc:
                        # Bad JSON, bad fields, duplicate username, invalid UDP port.
                        # Socket errors are deliberately not caught here; see below.
                        logger.warning("Auth failure for %s: %s", client_addr, exc)
                        err_payload = json.dumps({
                            "status": STATUS_ERROR,
                            "message": str(exc),
                        }).encode("utf-8")
                        self._send(client_sock, Packet(MsgType.AUTH_RESP, payload=err_payload))
                        break

                # 2. Handle Heartbeat Ping
                elif packet.msg_type == MsgType.HEARTBEAT:
                    if session:
                        self.session_manager.update_last_seen(session.token)
                    self._send(client_sock, Packet(MsgType.HEARTBEAT))

                # 3. Handle Graceful Disconnect
                elif packet.msg_type == MsgType.DISCONNECT:
                    logger.info("Client '%s' requested disconnect", username or client_addr)
                    break

        except OSError as exc:
            # A send to this client failed (reset, broken pipe, timeout): drop only this client.
            logger.info("Connection error for %s: %s", username or client_addr, exc)
        finally:
            with self._lock:
                self._send_locks.pop(client_sock, None)
                if username and username in self._client_sockets:
                    del self._client_sockets[username]

            if username:
                self.session_manager.remove(username)
                self.broadcast_user_list()

            try:
                client_sock.close()
            except Exception:
                pass
            logger.info("Closed TCP connection for %s", username or client_addr)

    def broadcast_user_list(self) -> None:
        """Broadcast updated online roster (MsgType.USER_LIST_UPDATE) to all connected clients."""
        sessions = self.session_manager.list_sessions()
        user_list = [
            # udp_port lets clients message each other directly if the server is lost.
            {"username": s.username, "ip": s.udp_address[0],
             "udp_port": s.udp_address[1], "status": "online"}
            for s in sessions
        ]
        payload = json.dumps({"users": user_list}).encode("utf-8")
        packet = Packet(MsgType.USER_LIST_UPDATE, payload=payload)

        with self._lock:
            sockets = list(self._client_sockets.values())

        for s in sockets:
            try:
                self._send(s, packet)
            except Exception as exc:
                logger.debug("Failed sending roster update to socket: %s", exc)

    def stop(self) -> None:
        """Stop TCP listener and close all client connections."""
        self._stopping.set()
        with self._lock:
            for s in self._client_sockets.values():
                try:
                    s.close()
                except Exception:
                    pass
            self._client_sockets.clear()

        if self._server_socket:
            try:
                self._server_socket.close()
            except Exception:
                pass

        if self._accept_thread and self._accept_thread.is_alive():
            self._accept_thread.join(timeout=1.0)
        logger.info("TCP Control Server stopped")
