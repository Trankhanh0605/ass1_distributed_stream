"""UDP chat router and an integration point for the file-transfer engine.

The TCP control layer must supply a registry of authenticated sessions with
verified UDP endpoints. This module does not perform login or key exchange.
Chat datagrams contain a session token and are accepted only from that
session's registered UDP address. File packets are handed to a separate,
bounded worker queue so a slow file handler cannot block chat reception.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import logging
import queue
import socket
import threading
from typing import Callable, Iterable, Optional, Protocol

from common.constants import (
    DEFAULT_HOST,
    FILE_QUEUE_SIZE,
    SOCKET_TIMEOUT,
    UDP_BUFFER_SIZE,
    DEFAULT_UDP_PORT
)
from common.crypto import open_packet, seal_packet
from common.protocol import MsgType, Packet, pack_packet, unpack_packet

logger = logging.getLogger(__name__)
Address = tuple[str, int]


@dataclass(frozen=True)
class Session:
    """Authenticated identity and its endpoint, supplied by the control layer."""

    username: str
    token: str
    udp_address: Address


class SessionRegistry(Protocol):
    """Adapter implemented by the TCP session manager."""

    def get_by_token(self, token: str) -> Optional[Session]: ...
    def get_by_username(self, username: str) -> Optional[Session]: ...
    def list_sessions(self) -> Iterable[Session]: ...


class InMemorySessionRegistry:
    """Small thread-safe registry for integration and standalone tests.

    Real deployments should populate and revoke sessions through the TCP
    authentication/session manager, rather than accepting these values from
    an unauthenticated UDP datagram.
    """

    def __init__(self) -> None:
        self._sessions: dict[str, Session] = {}
        self._lock = threading.Lock()

    def add(self, session: Session) -> None:
        if not session.username or not session.token:
            raise ValueError("username and token must be nonempty")
        with self._lock:
            for existing in self._sessions.values():
                if existing.username != session.username and (
                    existing.token == session.token
                    or existing.udp_address == session.udp_address
                ):
                    raise ValueError("token and UDP endpoint must be unique")
            self._sessions[session.username] = session

    def remove(self, username: str) -> None:
        with self._lock:
            self._sessions.pop(username, None)

    def get_by_token(self, token: str) -> Optional[Session]:
        with self._lock:
            return next((s for s in self._sessions.values() if s.token == token), None)

    def get_by_username(self, username: str) -> Optional[Session]:
        with self._lock:
            return self._sessions.get(username)

    def list_sessions(self) -> list[Session]:
        with self._lock:
            return list(self._sessions.values())


_FILE_TYPES = frozenset((
    MsgType.FILE_OFFER, MsgType.FILE_ACCEPT, MsgType.FILE_REJECT,
    MsgType.FILE_DATA, MsgType.FILE_ACK, MsgType.FILE_COMPLETE,
))
FileHandler = Callable[[Packet, Session, Address], None]


class UDPStreamingServer:
    """Route independent UDP chat datagrams without waiting for missing ones.

    ``file_handler`` receives file packets in a separate daemon thread. Its
    bounded queue may drop datagrams under load; the reliable file-transfer
    engine is responsible for acknowledgements and retransmission. It must
    also provide its own per-packet authentication and file routing policy.

    ``key`` (from ``common.crypto.derive_key``) turns on AES-256-GCM for every
    datagram. Packets that fail to decrypt, such as plaintext or wrongly keyed
    ones, are dropped like any other malformed datagram. ``file_handler`` and
    ``send_packet`` always see and take plaintext packets; encryption is
    applied at the socket boundary.
    """

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_UDP_PORT,
        sessions: Optional[SessionRegistry] = None,
        file_handler: Optional[FileHandler] = None,
        file_queue_size: int = FILE_QUEUE_SIZE,
        key: Optional[bytes] = None,
        history=None,
    ) -> None:
        if sessions is None:
            raise ValueError("a session registry is required")
        if file_queue_size <= 0:
            raise ValueError("file_queue_size must be positive")
        self.key = key
        # Optional ChatHistory: delivered chat is recorded and replayed at login.
        self.history = history
        self.sessions = sessions
        self.file_handler = file_handler
        self._file_queue: queue.Queue[tuple[Packet, Session, Address]] = queue.Queue(file_queue_size)
        self._running = threading.Event()
        self._started = False
        self._closed = False
        self._receiver: Optional[threading.Thread] = None
        self._file_worker: Optional[threading.Thread] = None
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            self._socket.bind((host, port))
            self._socket.settimeout(SOCKET_TIMEOUT)
        except Exception:
            self._socket.close()
            raise

    @property
    def address(self) -> Address:
        return self._socket.getsockname()

    def start(self) -> None:
        if self._closed:
            raise RuntimeError("server is closed")
        if self._started:
            return
        self._started = True
        self._running.set()
        if self.file_handler is not None:
            self._file_worker = threading.Thread(target=self._run_file_worker, name="udp-file-worker", daemon=True)
            self._file_worker.start()
        self._receiver = threading.Thread(target=self._receive_loop, name="udp-stream-server", daemon=True)
        self._receiver.start()

    def stop(self) -> None:
        """Stop accepting datagrams and close the socket; safe to call twice."""
        if self._closed:
            return
        self._closed = True
        self._running.clear()
        self._socket.close()
        for thread in (self._receiver, self._file_worker):
            if thread is not None and thread is not threading.current_thread():
                thread.join(timeout=1.0)

    def send_packet(self, packet: Packet, address: Address) -> bool:
        """Send a file packet from the server socket for an authorized relay.

        The caller is responsible for authenticating the packet and verifying
        the destination. Returns False when the socket cannot send the packet.
        """
        if packet.msg_type not in _FILE_TYPES:
            raise ValueError("only file packets can be sent via this relay")
        if self.key is not None:
            packet = seal_packet(self.key, packet)
        data = pack_packet(packet)
        try:
            self._socket.sendto(data, address)
        except OSError:
            logger.debug("Could not send UDP file packet to %s", address, exc_info=True)
            return False
        return True

    def _receive_loop(self) -> None:
        while self._running.is_set():
            try:
                data, address = self._socket.recvfrom(UDP_BUFFER_SIZE)
            except socket.timeout:
                continue
            except ConnectionResetError:
                # Windows may report an ICMP error for a previous datagram.
                continue
            except OSError:
                if self._running.is_set():
                    logger.warning("UDP receive failed", exc_info=True)
                break
            try:
                packet = unpack_packet(data)
                if self.key is not None:
                    # CryptoError is a ValueError, so a forged packet is dropped below.
                    packet = open_packet(self.key, packet)
                if packet.msg_type in (MsgType.CHAT_BROADCAST, MsgType.CHAT_UNICAST):
                    self._route_chat(packet, address)
                elif packet.msg_type in _FILE_TYPES and self.file_handler is not None:
                    self._queue_file(packet, address)
            except (ValueError, TypeError, UnicodeError, json.JSONDecodeError):
                # Invalid input is isolated to this datagram, not the worker.
                logger.debug("Ignoring malformed UDP packet from %s", address)
            except Exception:
                # Integration adapters and callbacks must not take down the receiver.
                logger.exception("Could not process UDP packet from %s", address)

    def _route_chat(self, packet: Packet, address: Address) -> None:
        body = json.loads(packet.payload.decode("utf-8"))
        if not isinstance(body, dict):
            return
        token, message = body.get("token"), body.get("message")
        if not isinstance(token, str) or not isinstance(message, str) or not message:
            return
        sender = self.sessions.get_by_token(token)
        if sender is None or sender.udp_address != address:
            return
        recipient = body.get("recipient")
        if packet.msg_type == MsgType.CHAT_BROADCAST:
            if recipient is not None:
                return
            targets = [s for s in self.sessions.list_sessions() if s.username != sender.username]
        else:
            if not isinstance(recipient, str) or not recipient:
                return
            target = self.sessions.get_by_username(recipient)
            targets = [target] if target is not None else []
        if self.history is not None and (
                packet.msg_type == MsgType.CHAT_BROADCAST or targets):
            try:
                self.history.append(
                    "broadcast" if packet.msg_type == MsgType.CHAT_BROADCAST else "unicast",
                    sender.username, message, recipient)
            except ValueError:
                logger.debug("Chat message not recorded in history", exc_info=True)
        outgoing = json.dumps(
            {"sender": sender.username, "recipient": recipient, "message": message},
            ensure_ascii=False, separators=(",", ":"),
        ).encode("utf-8")
        forwarded = Packet(packet.msg_type, sequence=packet.sequence, payload=outgoing)
        if self.key is not None:
            forwarded = seal_packet(self.key, forwarded)
        data = pack_packet(forwarded)
        for target in targets:
            try:
                self._socket.sendto(data, target.udp_address)
            except OSError:
                logger.debug("Could not send UDP chat to %s", target.username, exc_info=True)

    def send_history(self, session: Session, limit: int = 50) -> int:
        """Replay recent chat to a freshly logged-in client; return messages sent.

        Called by the TCP control layer right after login. Each message is an
        ordinary chat datagram carrying ``"history": true`` and its original
        timestamp. Delivery is best effort, like all chat.
        """
        if self.history is None or self._closed:
            return 0
        sent = 0
        for entry in self.history.recent_for(session.username, limit):
            kind = (MsgType.CHAT_BROADCAST if entry["kind"] == "broadcast"
                    else MsgType.CHAT_UNICAST)
            body = json.dumps(
                {"sender": entry["sender"], "recipient": entry["recipient"],
                 "message": entry["message"], "history": True, "ts": entry["ts"]},
                ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            outgoing = Packet(kind, payload=body)
            if self.key is not None:
                outgoing = seal_packet(self.key, outgoing)
            try:
                self._socket.sendto(pack_packet(outgoing), session.udp_address)
                sent += 1
            except OSError:
                logger.debug("Could not replay history to %s", session.username, exc_info=True)
                break
        return sent

    def _queue_file(self, packet: Packet, address: Address) -> None:
        # File payloads may be binary. The endpoint identifies the session for
        # dispatch only; the file engine must authenticate its own packets.
        session = next((s for s in self.sessions.list_sessions() if s.udp_address == address), None)
        if session is None:
            return
        try:
            self._file_queue.put_nowait((packet, session, address))
        except queue.Full:
            logger.debug("Dropping file packet from %s: worker queue full", address)

    def _run_file_worker(self) -> None:
        while self._running.is_set():
            try:
                packet, session, address = self._file_queue.get(timeout=SOCKET_TIMEOUT)
            except queue.Empty:
                continue
            try:
                assert self.file_handler is not None
                self.file_handler(packet, session, address)
            except Exception:
                logger.exception("File handler failed for %s", address)
            finally:
                self._file_queue.task_done()
