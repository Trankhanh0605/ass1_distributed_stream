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

    def _next_sequence(self):
        sequence = self._sequence
        self._sequence = (sequence + 1) & 0xFFFFFFFF
        return sequence

    def _send_chat(self, msg_type, message, recipient=None):
        if not isinstance(message, str) or not message:
            raise ValueError("message must be a non-empty string")
        payload = {"token": self.token, "message": message}
        if recipient is not None:
            if not isinstance(recipient, str) or not recipient:
                raise ValueError("recipient must be a non-empty string")
            payload["recipient"] = recipient
        encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        with self._send_lock:
            if self._closed:
                raise RuntimeError("client is closed")
            sequence = self._next_sequence()
            packet = Packet(msg_type=msg_type, sequence=sequence,
                            acknowledgement=0, window_size=0, payload=encoded)
            if self.key is not None:
                packet = seal_packet(self.key, packet)
            self._socket.sendto(pack_packet(packet), self.server_address)
        return sequence

    def send_broadcast(self, message):
        return self._send_chat(MsgType.CHAT_BROADCAST, message)

    def send_unicast(self, recipient, message):
        if not isinstance(recipient, str) or not recipient:
            raise ValueError("recipient must be a non-empty string")
        return self._send_chat(MsgType.CHAT_UNICAST, message, recipient)

    def send_packet(self, packet):
        """Send a prebuilt packet (e.g. file data) without queuing chat behind it.

        File reliability, routing and authentication are owned by the file
        transfer component. This method does not alter its packet or sequence.
        """
        if int(packet.msg_type) not in _FILE_TYPES:
            raise ValueError("send_packet accepts only file packet types")
        if self.key is not None:
            packet = seal_packet(self.key, packet)
        data = pack_packet(packet)
        with self._send_lock:
            if self._closed:
                raise RuntimeError("client is closed")
            self._socket.sendto(data, self.server_address)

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
            if address != self.server_address:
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
                    event = {"sender": sender, "recipient": recipient,
                             "message": message, "sequence": packet.sequence,
                             "msg_type": packet.msg_type}
                    self.last_sequence[sender] = packet.sequence
                    self.message_queue.put(event)
                    self._queue_callback(self.on_message, self._message_callbacks, event)
                elif kind in _FILE_TYPES:
                    self.file_queue.put(packet)
                    self._queue_callback(self.on_file_packet, self._file_callbacks, packet)
            except (ValueError, TypeError, UnicodeError, KeyError, AttributeError, RecursionError):
                # Corrupt datagrams and unexpected packet payloads are isolated.
                logger.debug("Ignoring malformed UDP packet", exc_info=True)
