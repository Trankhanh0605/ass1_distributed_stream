"""Authenticated-endpoint UDP file relay for Member 3's selective-repeat engine.

Use with UDPStreamingServer(file_handler=relay), then relay.bind(server).
The TCP authentication layer owns session creation. This relay authorizes each
file message by the already-registered UDP source endpoint plus session token
for JSON control/ACK messages. Binary FILE_DATA is tied to an authorized
accepted transfer and registered UDP endpoint. It is NOT NAT traversal or
cryptographic per-client authentication: enable UDPStreamingServer(key=...).
"""

from __future__ import annotations

import json
import logging
import math
import threading
import time
from dataclasses import dataclass
from typing import Optional

from common.constants import FILE_CHUNK_SIZE
from common.protocol import MsgType, Packet

log = logging.getLogger(__name__)


@dataclass
class _Route:
    sender: str
    recipient: str
    token: str
    size: int
    total_chunks: int
    sha256: str
    filename: str
    created: float
    accepted: bool = False


class ReliableFileRelay:
    """Server-side FILE_OFFER/DATA/ACK/COMPLETE router, with sender checks.

    32-bit transfer IDs are globally unique among active routes, so binary
    FILE_DATA needs no extra recipient/transfer-ID bytes in its payload.
    Retains completed routes for ``route_ttl`` to permit retries of lost
    FILE_COMPLETE packets. Call after auth service starts and before UDP use.
    """

    def __init__(self, sessions, *, route_ttl: float = 600.0,
                 max_routes: int = 256, max_file_size: int = 2**31):
        self.sessions = sessions
        self.server = None
        self.route_ttl = route_ttl
        self.max_routes = max_routes
        self.max_file_size = max_file_size
        self._routes: dict[int, _Route] = {}
        self._lock = threading.Lock()

    def bind(self, server) -> "ReliableFileRelay":
        """Bind a UDPStreamingServer (uses its send_packet for AES protection)."""
        self.server = server
        return self

    @staticmethod
    def _json(packet: Packet) -> Optional[dict]:
        if len(packet.payload) > 4096:
            return None
        try:
            body = json.loads(packet.payload.decode('utf-8'))
        except (ValueError, UnicodeError):
            return None
        return body if isinstance(body, dict) else None

    def _send(self, packet: Packet, username: str) -> None:
        if self.server is None:
            raise RuntimeError('file relay must be bound to UDP server')
        target = self.sessions.get_by_username(username)
        if target is not None:
            self.server.send_packet(packet, target.udp_address)

    def _expire(self, now: float) -> None:
        for file_id, route in list(self._routes.items()):
            if now - route.created > self.route_ttl or (
                self.sessions.get_by_username(route.sender) is None or
                self.sessions.get_by_username(route.recipient) is None
            ):
                self._routes.pop(file_id, None)

    def __call__(self, packet: Packet, session, address) -> None:
        with self._lock:
            self._expire(time.monotonic())
            self._route(packet, session)

    def _route(self, packet: Packet, session) -> None:
        kind = packet.msg_type
        if kind == MsgType.FILE_OFFER:
            body = self._json(packet)
            if body is None or body.get('token') != session.token:
                return
            file_id = packet.sequence
            name, recipient = body.get('name'), body.get('recipient')
            size, chunks, digest = body.get('size'), body.get('total_chunks'), body.get('sha256')
            if (file_id == 0 or not isinstance(name, str) or not name or len(name) > 255
                or not isinstance(recipient, str) or recipient == session.username
                or self.sessions.get_by_username(recipient) is None
                or not isinstance(size, int) or isinstance(size, bool)
                or not (0 <= size <= self.max_file_size)
                or not isinstance(chunks, int) or isinstance(chunks, bool)
                or chunks != math.ceil(size / FILE_CHUNK_SIZE)
                or not isinstance(digest, str) or len(digest) != 64
                or any(c not in '0123456789abcdef' for c in digest)):
                return
            existing = self._routes.get(file_id)
            if existing is None:
                if len(self._routes) >= self.max_routes:
                    return
                existing = _Route(session.username, recipient, session.token,
                                  size, chunks, digest, name, time.monotonic())
                self._routes[file_id] = existing
            elif ((existing.sender, existing.recipient, existing.size,
                   existing.total_chunks, existing.sha256, existing.token) !=
                  (session.username, recipient, size, chunks, digest, session.token)):
                return  # never steal an ID already used by another transfer
            payload = json.dumps({'transfer_id': file_id, 'sender': session.username,
                                  'name': existing.filename, 'size': existing.size,
                                  'total_chunks': existing.total_chunks,
                                  'sha256': existing.sha256}, separators=(',', ':')).encode()
            self._send(Packet(MsgType.FILE_OFFER, sequence=file_id, payload=payload), recipient)
            return

        if kind == MsgType.FILE_DATA:
            file_id = packet.acknowledgement
        else:
            file_id = packet.sequence
        route = self._routes.get(file_id)
        if route is None:
            return
        # Long transfers remain active as long as valid packets are exchanged.
        route.created = time.monotonic()
        if kind == MsgType.FILE_DATA:
            if session.username != route.sender or not route.accepted:
                return
            if not 8 <= len(packet.payload) <= 8 + FILE_CHUNK_SIZE:
                return
            import struct
            chunk_index, total_chunks = struct.unpack_from('!II', packet.payload)
            if (not route.total_chunks or chunk_index >= route.total_chunks or
                chunk_index != packet.sequence or total_chunks != route.total_chunks or
                len(packet.payload) != 8 + min(FILE_CHUNK_SIZE,
                    route.size - chunk_index * FILE_CHUNK_SIZE)):
                return
            self._send(packet, route.recipient)
            return
        body = self._json(packet)
        if body is None or body.get('token') != session.token or body.get('transfer_id') != file_id:
            return
        if kind == MsgType.FILE_ACCEPT:
            if session.username != route.recipient:
                return
            route.accepted = True
            self._send(Packet(MsgType.FILE_ACCEPT, sequence=file_id,
                              window_size=packet.window_size,
                              payload=json.dumps({'transfer_id':file_id,
                                                  'recipient':session.username}).encode()),
                       route.sender)
        elif kind == MsgType.FILE_REJECT:
            if session.username not in (route.sender, route.recipient):
                return
            other = route.recipient if session.username == route.sender else route.sender
            self._send(Packet(MsgType.FILE_REJECT, sequence=file_id,
                              payload=json.dumps({'transfer_id':file_id,
                                                  'reason':str(body.get('reason', 'rejected'))[:150]}).encode()),
                       other)
            self._routes.pop(file_id, None)
        elif kind == MsgType.FILE_ACK:
            if session.username != route.recipient or not route.accepted:
                return
            if packet.acknowledgement >= route.total_chunks:
                return
            self._send(Packet(MsgType.FILE_ACK, sequence=file_id,
                              acknowledgement=packet.acknowledgement,
                              window_size=packet.window_size), route.sender)
        elif kind == MsgType.FILE_COMPLETE:
            status = body.get('status')
            if session.username == route.recipient and status in ('OK', 'ERROR'):
                self._send(Packet(MsgType.FILE_COMPLETE, sequence=file_id,
                                  payload=json.dumps({'transfer_id':file_id,
                                                      'status':status,
                                                      'sha256':str(body.get('sha256',''))[:64]}).encode()),
                           route.sender)
            elif session.username == route.sender and status == 'CHECK':
                self._send(Packet(MsgType.FILE_COMPLETE, sequence=file_id,
                                  payload=json.dumps({'transfer_id':file_id,
                                                      'status':'CHECK'}).encode()),
                           route.recipient)
