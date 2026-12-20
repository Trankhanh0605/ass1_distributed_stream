"""UDP client worker for independent chat and file datagrams.

``message_queue`` is safe to poll from a GUI thread. File packets have their
own queue/callback so a consumer processing a large transfer does not delay
chat dispatch. UDP itself is unreliable: sequence numbers are informational
and a missing packet never prevents a later chat message from being delivered.
"""

import json
import logging
import queue
import socket
import threading
from dataclasses import dataclass

from common.constants import (
    CLIENT_UDP_PORT,
    DEFAULT_BIND_HOST,
    MESSAGE_QUEUE_SIZE,
    SOCKET_TIMEOUT,
    UDP_BUFFER_SIZE,
)
from common.crypto import open_packet, seal_packet
from common.protocol import MsgType, Packet, pack_packet, unpack_packet

logger = logging.getLogger(__name__)

# File messages are handed off, not parsed, by the streaming worker.
_FILE_TYPES = frozenset(range(0x20, 0x26))
_CHAT_TYPES = frozenset((int(MsgType.CHAT_BROADCAST), int(MsgType.CHAT_UNICAST)))


@dataclass(frozen=True)
class PeerPacket(Packet):
    """A file packet that arrived directly from another client, not the server.

    ``peer`` is the username the sender's address maps to in the roster. It is
    only set after the datagram decrypted with the room key, so the file
    engine can trust it as much as it trusts the key.
    """

    peer: str = ""


class UDPStreamClient:
    """Send chat datagrams and dispatch incoming packets on a background thread.

    ``server_address`` is an IPv4 hostname/address and port. ``token`` is the
    session credential supplied by the TCP control client. Call ``start`` after
    construction and ``stop`` at disconnect. The bound UDP address is available
    as ``local_address`` for the control channel to register.

    Chat events are dictionaries containing sender, recipient, message,
    sequence and msg_type. Callbacks run on separate workers and must not
    touch GUI widgets directly. Poll the queues from the GUI thread instead.

    ``key`` (from ``common.crypto.derive_key``) turns on AES-256-GCM for every
    datagram and must match the server's key. Datagrams that fail to decrypt
    are ignored. ``send_packet`` and ``file_queue`` always carry plaintext
    packets; encryption is applied at the socket boundary.

    Peer-to-peer fallback: ``set_peers`` stores the other clients' UDP
    endpoints (from the roster). After the server is lost, ``enter_p2p``
    switches chat to direct datagrams to those endpoints. Direct datagrams
    are accepted only when a key is set and they decrypt, so the shared room
    key is the only authentication between peers.
    """

    def __init__(self, server_address, token,
                 bind_address=(DEFAULT_BIND_HOST, CLIENT_UDP_PORT),
                 on_message=None, on_file_packet=None, key=None):
        if not isinstance(token, str) or not token:
            raise ValueError("token must be a non-empty string")
        self.key = key
        self.server_address = (socket.gethostbyname(server_address[0]),
                               int(server_address[1]))
        self.token = token
        self.username = None            # set by the application after login
        self.p2p_mode = False           # True once the server is lost
        self._peers = {}                # username -> (ip, port)
        self._peer_names = {}           # (ip, port) -> username
        self._peer_lock = threading.Lock()
        self.on_message = on_message
        self.on_file_packet = on_file_packet
        self.message_queue = queue.Queue()
        self.file_queue = queue.Queue()
        # Most recently received sequence per sender, for diagnostics only.
        self.last_sequence = {}
        self._sequence = 0
        self._send_lock = threading.Lock()
        self._lifecycle_lock = threading.Lock()
        self._stopping = threading.Event()
        self._thread = None
        self._callback_threads = []
        self._message_callbacks = queue.Queue(maxsize=MESSAGE_QUEUE_SIZE)
        self._file_callbacks = queue.Queue(maxsize=MESSAGE_QUEUE_SIZE)
        self._closed = False
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            self._socket.bind(bind_address)
            self._socket.settimeout(SOCKET_TIMEOUT)
        except Exception:
            self._socket.close()
            raise

    @property
    def local_address(self):
        return self._socket.getsockname()

    def start(self):
        """Start listening once; return the client for convenient chaining."""
        with self._lifecycle_lock:
            if self._closed:
                raise RuntimeError("client is closed")
            if self._thread is None:
                for callback, pending in ((self.on_message, self._message_callbacks),
                                          (self.on_file_packet, self._file_callbacks)):
                    if callback is not None:
                        worker = threading.Thread(target=self._callback_loop,
                                                  args=(callback, pending), daemon=True)
                        self._callback_threads.append(worker)
                        worker.start()
                self._thread = threading.Thread(target=self._receive_loop,
                                                name="udp-stream-client", daemon=True)
                self._thread.start()
        return self

    def stop(self):
        """Stop the receiver and close its socket; safe to call repeatedly."""
        with self._lifecycle_lock:
            if self._closed:
                return
            self._closed = True
            self._stopping.set()
            threads = ([self._thread] if self._thread is not None else []) + self._callback_threads
            self._socket.close()
        for thread in threads:
            if thread is not threading.current_thread():
                thread.join(timeout=0.5)

    close = stop

    def set_peers(self, peers):
        """Replace the table of other clients' UDP endpoints (username -> (ip, port))."""
        table = {}
        for name, address in dict(peers).items():
            if (isinstance(name, str) and name and name != self.username
                    and isinstance(address, tuple) and len(address) == 2):
                table[name] = (str(address[0]), int(address[1]))
        with self._peer_lock:
            self._peers = table
            self._peer_names = {address: name for name, address in table.items()}

    def peer_names(self):
        with self._peer_lock:
            return sorted(self._peers)

    def enter_p2p(self):
        """Send chat and file packets directly to peers from now on."""
        if self.key is None:
            raise RuntimeError("peer-to-peer mode requires an encryption key")
        if not self.username:
            raise RuntimeError("username must be set before peer-to-peer mode")
        self.p2p_mode = True

    def _peer_at(self, address):
        with self._peer_lock:
            return self._peer_names.get(address)

    def _peer_address(self, name):
        with self._peer_lock:
            return self._peers.get(name)

    def _next_sequence(self):
        sequence = self._sequence
        self._sequence = (sequence + 1) & 0xFFFFFFFF
        return sequence

    def _send_chat(self, msg_type, message, recipient=None):
        if not isinstance(message, str) or not message:
            raise ValueError("message must be a non-empty string")
        if recipient is not None and (not isinstance(recipient, str) or not recipient):
            raise ValueError("recipient must be a non-empty string")
        direct = self.p2p_mode
        if direct:
            # Never put the server-issued token in a datagram aimed at peers.
            payload = {"sender": self.username, "message": message}
        else:
            payload = {"token": self.token, "message": message}
        if recipient is not None:
            payload["recipient"] = recipient
        encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        with self._send_lock:
            if self._closed:
                raise RuntimeError("client is closed")
            if direct:
                if recipient is None:
                    destinations = [a for _, a in sorted(self._peers.items())]
                else:
                    address = self._peer_address(recipient)
                    if address is None:
                        raise ConnectionError(f"{recipient} is not a known peer")
                    destinations = [address]
            sequence = self._next_sequence()
            packet = Packet(msg_type=msg_type, sequence=sequence,
                            acknowledgement=0, window_size=0, payload=encoded)
            if self.key is not None:
                packet = seal_packet(self.key, packet)
            data = pack_packet(packet)
            if direct:
                for address in destinations:
                    try:
                        self._socket.sendto(data, address)
                    except OSError:
                        logger.debug("Could not send direct chat to %s", address, exc_info=True)
            else:
                self._socket.sendto(data, self.server_address)
        return sequence

    def send_broadcast(self, message):
        return self._send_chat(MsgType.CHAT_BROADCAST, message)

    def send_unicast(self, recipient, message):
        if not isinstance(recipient, str) or not recipient:
            raise ValueError("recipient must be a non-empty string")
        return self._send_chat(MsgType.CHAT_UNICAST, message, recipient)

    def send_packet(self, packet, peer=None):
        """Send a prebuilt packet (e.g. file data) without queuing chat behind it.

        File reliability, routing and authentication are owned by the file
        transfer component. This method does not alter its packet or sequence.
        With ``peer`` (a username) the packet goes straight to that client's
        endpoint instead of the server; this needs a key and a known peer.
        """
        if int(packet.msg_type) not in _FILE_TYPES:
            raise ValueError("send_packet accepts only file packet types")
        if peer is None:
            destination = self.server_address
        else:
            if self.key is None:
                raise ConnectionError("direct transfer requires an encryption key")
            destination = self._peer_address(peer)
            if destination is None:
                raise ConnectionError(f"{peer} is not a known peer")
        if self.key is not None:
            packet = seal_packet(self.key, packet)
        data = pack_packet(packet)
        with self._send_lock:
            if self._closed:
                raise RuntimeError("client is closed")
            self._socket.sendto(data, destination)

    @staticmethod
    def _notify(callback, value):
        if callback is not None:
            try:
                callback(value)
            except Exception:
                logger.exception("UDP packet callback failed")

    def _callback_loop(self, callback, pending):
        while not self._stopping.is_set():
            try:
                value = pending.get(timeout=SOCKET_TIMEOUT)
            except queue.Empty:
                continue
            self._notify(callback, value)

    @staticmethod
    def _queue_callback(callback, pending, value):
        if callback is not None:
            try:
                pending.put_nowait(value)
            except queue.Full:
                # The public queues retain packets if a callback cannot keep up.
                logger.warning("UDP callback queue full; notification dropped")

    def _receive_loop(self):
        while not self._stopping.is_set():
            try:
                data, address = self._socket.recvfrom(UDP_BUFFER_SIZE)
            except socket.timeout:
                continue
            except OSError:
                if not self._stopping.is_set():
                    logger.exception("UDP receive failed")
                break
            source = None
            if address != self.server_address:
                # Another client: only trusted when it is on the roster and the
                # datagram authenticates with the shared room key.
                source = self._peer_at(address)
                if source is None or self.key is None:
                    continue
            try:
                packet = unpack_packet(data)
                if self.key is not None:
                    # CryptoError is a ValueError, so a forged datagram is dropped below.
                    packet = open_packet(self.key, packet)
                kind = int(packet.msg_type)
                if kind in _CHAT_TYPES:
                    value = json.loads(packet.payload.decode("utf-8"))
                    if not isinstance(value, dict):
                        continue
                    sender = value.get("sender")
                    message = value.get("message")
                    recipient = value.get("recipient")
                    if (not isinstance(sender, str) or not sender or
                            not isinstance(message, str) or not message or
                            (recipient is not None and not isinstance(recipient, str))):
                        continue
                    if source is not None:
                        # A peer may only speak as itself, to us or to everyone.
                        if sender != source:
                            continue
                        if kind == int(MsgType.CHAT_UNICAST):
                            if recipient != self.username:
                                continue
                        elif recipient is not None:
                            continue
                    event = {"sender": sender, "recipient": recipient,
                             "message": message, "sequence": packet.sequence,
                             "msg_type": packet.msg_type}
                    # Replayed history is honoured only when it comes from the server.
                    if source is None and value.get("history") is True:
                        ts = value.get("ts")
                        if isinstance(ts, (int, float)) and not isinstance(ts, bool):
                            event["history"] = True
                            event["ts"] = float(ts)
                    self.last_sequence[sender] = packet.sequence
                    self.message_queue.put(event)
                    self._queue_callback(self.on_message, self._message_callbacks, event)
                elif kind in _FILE_TYPES:
                    if source is not None:
                        packet = PeerPacket(packet.msg_type, packet.sequence,
                                            packet.acknowledgement, packet.window_size,
                                            packet.payload, source)
                    self.file_queue.put(packet)
                    self._queue_callback(self.on_file_packet, self._file_callbacks, packet)
            except (ValueError, TypeError, UnicodeError, KeyError, AttributeError, RecursionError):
                # Corrupt datagrams and unexpected packet payloads are isolated.
                logger.debug("Ignoring malformed UDP packet", exc_info=True)
