"""Reliable UDP file transfer for ST-Proto, integrated with UDPStreamClient.

Wire format (uses existing MsgType values and 20-byte packet header):
  FILE_OFFER/ACCEPT/REJECT/COMPLETE: short UTF-8 JSON control messages.
  FILE_DATA payload: uint32 chunk_index | uint32 total_chunks | raw bytes.
  FILE_DATA header: sequence=chunk_index, acknowledgement=transfer_id.
  FILE_ACK header: sequence=transfer_id, acknowledgement=chunk_index.

FILE_DATA is still a binary payload: only control messages carry session token.
The server.file_relay module maps each transfer_id to an authorized recipient.
This is Selective Repeat ARQ with bounded in-flight chunks, per-chunk ACKs,
adaptive RTO, CUBIC-inspired congestion control, and RTT-based pacing.

Peer-to-peer fallback: when ``udp_client.p2p_mode`` is True (the server was
lost) every packet goes straight to the other client with ``send_packet(...,
peer=name)`` and carries no session token. Packets that arrive directly are
``PeerPacket`` objects; their ``peer`` must match the transfer's counterpart.

Use one ReliableFileTransfer per UDPStreamClient; it consumes file_queue in its
own worker. Do not also consume that queue in the GUI. Progress callbacks are
invoked off the GUI thread: schedule UI changes through the GUI event loop.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import queue
import secrets
import struct
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Optional

from common.congestion_control import CubicCongestionController
from common.constants import DEFAULT_WINDOW_SIZE, FILE_CHUNK_SIZE
from common.protocol import MsgType, Packet

log = logging.getLogger(__name__)
_CHUNK_PREFIX = struct.Struct('!II')
_U32_MAX = 0xffffffff


class FileTransferError(RuntimeError):
    """Transfer denied, cancelled, interrupted or failed integrity validation."""


@dataclass(frozen=True)
class TransferProgress:
    transfer_id: int
    direction: str  # 'send' or 'receive'
    filename: str
    completed_bytes: int
    total_bytes: int
    fraction: float
    status: str


@dataclass(frozen=True)
class TransferResult:
    transfer_id: int
    direction: str
    filename: str
    path: Path
    size: int
    sha256: str
    retransmissions: int = 0
    elapsed_seconds: float = 0.0
    sender: Optional[str] = None  # Authenticated sender of an incoming transfer.


class TransferHandle:
    """Background outgoing transfer; ``wait()`` raises on failure or timeout."""

    def __init__(self, engine, transfer_id: int, path: Path, recipient: str):
        self.engine = engine
        self.transfer_id = transfer_id
        self.path = path
        self.recipient = recipient
        self._events: queue.Queue[Packet] = queue.Queue()
        self._done = threading.Event()
        self._paused = threading.Event()
        self._cancelled = threading.Event()
        self._result: Optional[TransferResult] = None
        self._error: Optional[BaseException] = None
        self._thread: Optional[threading.Thread] = None

    @property
    def done(self) -> bool:
        return self._done.is_set()

    def pause(self) -> None:
        if not self.done:
            self._paused.set()

    def resume(self) -> None:
        self._paused.clear()

    def cancel(self) -> None:
        if not self.done:
            self._cancelled.set()
            self._paused.clear()

    def wait(self, timeout: Optional[float] = None) -> TransferResult:
        if not self._done.wait(timeout):
            raise TimeoutError('file transfer has not finished')
        if self._error is not None:
            raise FileTransferError(str(self._error)) from self._error
        assert self._result is not None
        return self._result


@dataclass
class _Incoming:
    sender: str
    name: str
    size: int
    count: int
    digest: str
    temp_path: Path
    stream: object
    received: set[int]
    received_bytes: int = 0
    complete: bool = False
    result: Optional[TransferResult] = None
    last_progress: float = 0.0
    direct: bool = False  # The offer arrived straight from the peer, not via the server.


class ReliableFileTransfer:
    """File sender/receiver layered on existing UDPStreamClient and file relay.

    Starts a dispatcher worker when ``start()`` is called. The caller must
    start UDPStreamClient first. Incoming offers auto-accept by default;
    provide ``accept_file(sender, filename, size)->bool`` for authorization.
    This receiver offers no persistent resume after process restarts; in-run
    pause/resume is supported through TransferHandle.
    """

    def __init__(self, udp_client, download_dir='downloads', *,
                 progress_callback: Optional[Callable[[TransferProgress], None]] = None,
                 received_callback: Optional[Callable[[TransferResult], None]] = None,
                 accept_file: Optional[Callable[[str, str, int], bool]] = None,
                 max_file_size: int = 2**31,
                 max_retries: int = 20,
                 offer_retries: int = 12,
                 completion_retries: int = 12,
                 recv_window: int = DEFAULT_WINDOW_SIZE):
        if not (1 <= recv_window <= 65535 and max_file_size >= 0 and max_retries >= 1):
            raise ValueError('invalid reliability configuration')
        self.udp = udp_client
        self.download_dir = Path(download_dir)
        self.progress_callback = progress_callback
        self.received_callback = received_callback
        self.accept_file = accept_file
        self.max_file_size = max_file_size
        self.max_retries = max_retries
        self.offer_retries = offer_retries
        self.completion_retries = completion_retries
        self.recv_window = recv_window
        self._lock = threading.RLock()
        self._outgoing: dict[int, TransferHandle] = {}
        self._incoming: dict[int, _Incoming] = {}
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> 'ReliableFileTransfer':
        with self._lock:
            if self._stop.is_set():
                raise RuntimeError('file transfer engine was stopped')
            self.download_dir.mkdir(parents=True, exist_ok=True)
            if self._thread is None:
                self._thread = threading.Thread(target=self._dispatch_loop,
                                                name='reliable-file-dispatch',
                                                daemon=True)
                self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()
        with self._lock:
            outgoing = list(self._outgoing.values())
        for handle in outgoing:
            handle.cancel()
        if self._thread is not None and self._thread is not threading.current_thread():
            self._thread.join(timeout=1.0)
        for handle in outgoing:
            if handle._thread is not None and handle._thread is not threading.current_thread():
                handle._thread.join(timeout=1.0)
        with self._lock:
            for incoming in self._incoming.values():
                if not incoming.complete:
                    self._discard(incoming)
            self._incoming.clear()

    close = stop

    def send_file(self, path, recipient: str, *, blocking: bool = True,
                  timeout: Optional[float] = None):
        """Send file. Blocking returns TransferResult, otherwise TransferHandle.

        ``timeout`` affects the caller's wait, not the underlying transfer.
        To abort a background transfer use ``handle.cancel()``.
        """
        path = Path(path)
        if not path.is_file() or not isinstance(recipient, str) or not recipient:
            raise ValueError('path must be an existing file and recipient nonempty')
        if not self._thread or self._stop.is_set():
            raise RuntimeError('call start() first')
        size = path.stat().st_size
        if size > self.max_file_size:
            raise ValueError(f'file exceeds max_file_size ({self.max_file_size} bytes)')
        if math.ceil(size / FILE_CHUNK_SIZE) > _U32_MAX:
            raise ValueError('too many chunks')
        with self._lock:
            file_id = secrets.randbelow(_U32_MAX) + 1
            while file_id in self._outgoing or file_id in self._incoming:
                file_id = secrets.randbelow(_U32_MAX) + 1
            handle = TransferHandle(self, file_id, path, recipient)
            self._outgoing[file_id] = handle
        handle._thread = threading.Thread(target=self._run_sender, args=(handle,),
                                          name=f'file-send-{file_id:08x}', daemon=True)
        handle._thread.start()
        return handle.wait(timeout) if blocking else handle

    def _emit(self, file_id, direction, name, completed, total, status) -> None:
        if self.progress_callback is None:
            return
        try:
            self.progress_callback(TransferProgress(
                file_id, direction, name, completed, total,
                1.0 if total == 0 and status == 'completed' else
                min(1.0, completed / total) if total else 0.0, status))
        except Exception:
            log.exception('file progress callback failed')

    def _route(self, peer: Optional[str], direct: bool = False) -> Optional[str]:
        """Peer to address directly, or None to send through the server."""
        if peer and (direct or getattr(self.udp, 'p2p_mode', False)):
            return peer
        return None

    def _tx(self, packet: Packet, target: Optional[str]) -> None:
        if target is None:
            self.udp.send_packet(packet)
        else:
            self.udp.send_packet(packet, peer=target)

    def _send_control(self, kind, file_id, *, peer=None, direct=False, **kwargs) -> None:
        target = self._route(peer, direct)
        body = {'transfer_id': file_id, **kwargs}
        if target is None:
            body = {'token': self.udp.token, **body}  # never sent to peers
        self._tx(Packet(kind, sequence=file_id,
                        window_size=self.recv_window,
                        payload=json.dumps(body, separators=(',', ':'),
                                           ensure_ascii=False).encode('utf-8')), target)

    def _dispatch_loop(self) -> None:
        while not self._stop.is_set():
            try:
                packet = self.udp.file_queue.get(timeout=0.1)
            except queue.Empty:
                continue
            try:
                if packet.msg_type == MsgType.FILE_OFFER:
                    self._receive_offer(packet)
                elif packet.msg_type == MsgType.FILE_DATA:
                    self._receive_data(packet)
                elif packet.msg_type == MsgType.FILE_COMPLETE and self._is_check(packet):
                    self._receive_completion_check(packet)
                elif packet.msg_type == MsgType.FILE_REJECT:
                    self._incoming_rejection(packet)
                    self._forward_outgoing(packet)
                else:
                    self._forward_outgoing(packet)
            except Exception:
                log.exception('Unexpected error dispatching file packet')

    def _forward_outgoing(self, packet: Packet) -> None:
        with self._lock:
            handle = self._outgoing.get(packet.sequence)
        if handle is None:
            return
        peer = getattr(packet, 'peer', '')
        if peer and peer != handle.recipient:
            return  # a different client must not steer someone else's transfer
        handle._events.put(packet)

    @staticmethod
    def _body(packet: Packet) -> Optional[dict]:
        if len(packet.payload) > 4096:
            return None
        try:
            body = json.loads(packet.payload.decode('utf-8'))
            return body if isinstance(body, dict) else None
        except (UnicodeError, ValueError):
            return None

    @classmethod
    def _is_check(cls, packet: Packet) -> bool:
        body = cls._body(packet)
        return body is not None and body.get('status') == 'CHECK'

    def _receive_offer(self, packet: Packet) -> None:
        body = self._body(packet)
        if body is None:
            return
        fid = packet.sequence
        sender, name = body.get('sender'), body.get('name')
        size, count, digest = body.get('size'), body.get('total_chunks'), body.get('sha256')
        peer = getattr(packet, 'peer', '')
        if peer and sender != peer:
            return  # a direct offer may only name its true sender
        direct = bool(peer)
        if (fid == 0 or not isinstance(sender, str) or not sender
            or not isinstance(name, str) or not name or len(name) > 255
            or not isinstance(size, int) or isinstance(size, bool)
            or not (0 <= size <= self.max_file_size)
            or not isinstance(count, int) or count != math.ceil(size / FILE_CHUNK_SIZE)
            or not isinstance(digest, str) or len(digest) != 64
            or any(c not in '0123456789abcdef' for c in digest)):
            return
        name = name.replace('\\', '/').split('/')[-1]
        if name in ('', '.', '..') or '\x00' in name:
            return
        current = self._incoming.get(fid)
        if current is not None:
            # Duplicate OFFER: re-ACK without losing already received chunks.
            if (current.sender, current.name, current.size, current.digest) == (sender, name, size, digest):
                self._send_control(MsgType.FILE_ACCEPT, fid, peer=sender, direct=current.direct or direct)
                if current.complete:
                    self._notify_complete(fid, current)
            return
        allow = True
        if self.accept_file is not None:
            try:
                allow = bool(self.accept_file(sender, name, size))
            except Exception:
                log.exception('accept_file callback failed')
                allow = False
        if not allow:
            self._send_control(MsgType.FILE_REJECT, fid, peer=sender, direct=direct,
                               reason='recipient rejected file')
            return
        self.download_dir.mkdir(parents=True, exist_ok=True)
        temp_path = self.download_dir / f'.st-{fid:08x}-{uuid.uuid4().hex}.part'
        try:
            stream = open(temp_path, 'xb+')
        except OSError:
            self._send_control(MsgType.FILE_REJECT, fid, peer=sender, direct=direct,
                               reason='cannot open output file')
            return
        incoming = _Incoming(sender, name, size, count, digest, temp_path,
                             stream, set(), direct=direct)
        self._incoming[fid] = incoming
        self._send_control(MsgType.FILE_ACCEPT, fid, peer=sender, direct=direct)
        self._emit(fid, 'receive', name, 0, size, 'receiving')
        if count == 0:
            self._finalize(fid, incoming)

    def _receive_data(self, packet: Packet) -> None:
        fid = packet.acknowledgement
        state = self._incoming.get(fid)
        if state is None or len(packet.payload) < _CHUNK_PREFIX.size:
            return
        peer = getattr(packet, 'peer', '')
        if peer and peer != state.sender:
            return
        if peer:
            state.direct = True
        idx, total = _CHUNK_PREFIX.unpack_from(packet.payload)
        if (idx != packet.sequence or total != state.count or idx >= total
            or len(packet.payload) != _CHUNK_PREFIX.size + min(
                FILE_CHUNK_SIZE, state.size - idx * FILE_CHUNK_SIZE)):
            return
        if not state.complete and idx not in state.received:
            try:
                state.stream.seek(idx * FILE_CHUNK_SIZE)
                data = packet.payload[_CHUNK_PREFIX.size:]
                state.stream.write(data)
                state.received.add(idx)
                state.received_bytes += len(data)
            except OSError:
                self._send_control(MsgType.FILE_REJECT, fid, peer=state.sender,
                                   direct=state.direct, reason='disk write failed')
                self._discard(state)
                self._incoming.pop(fid, None)
                return
            now = time.monotonic()
            if now - state.last_progress >= 0.05 or len(state.received) == state.count:
                self._emit(fid, 'receive', state.name, state.received_bytes,
                           state.size, 'receiving')
                state.last_progress = now
        self._send_ack(fid, idx, state)
        if not state.complete and len(state.received) == state.count:
            self._finalize(fid, state)
        elif state.complete:
            self._notify_complete(fid, state)

    def _send_ack(self, file_id: int, index: int, state: _Incoming) -> None:
        target = self._route(state.sender, state.direct)
        body = {'transfer_id': file_id}
        if target is None:
            body = {'token': self.udp.token, **body}
        self._tx(Packet(MsgType.FILE_ACK, sequence=file_id,
                        acknowledgement=index,
                        window_size=self.recv_window,
                        payload=json.dumps(body, separators=(',', ':')).encode()), target)

    def _receive_completion_check(self, packet: Packet) -> None:
        state = self._incoming.get(packet.sequence)
        peer = getattr(packet, 'peer', '')
        if state is not None and peer and peer != state.sender:
            return
        if state is not None and state.complete:
            self._notify_complete(packet.sequence, state)

    def _incoming_rejection(self, packet: Packet) -> None:
        state = self._incoming.get(packet.sequence)
        peer = getattr(packet, 'peer', '')
        if state is None or (peer and peer != state.sender):
            return
        self._incoming.pop(packet.sequence, None)
        if not state.complete:
            self._discard(state)

    def _finalize(self, fid: int, state: _Incoming) -> None:
        try:
            state.stream.flush()
            state.stream.close()
            digest = _hash_file(state.temp_path)
            if digest != state.digest:
                raise FileTransferError('SHA-256 mismatch: received file is corrupted')
            final_path = self._unused_path(state.name)
            os.replace(state.temp_path, final_path)
            state.complete = True
            state.result = TransferResult(fid, 'receive', state.name,
                                          final_path, state.size, digest,
                                          sender=state.sender)
            self._emit(fid, 'receive', state.name, state.size, state.size, 'completed')
            if self.received_callback is not None:
                try:
                    self.received_callback(state.result)
                except Exception:
                    log.exception('received_callback failed')
        except (OSError, FileTransferError) as exc:
            log.warning('File integrity/finalization failed: %s', exc)
            self._send_control(MsgType.FILE_COMPLETE, fid, peer=state.sender,
                               direct=state.direct, status='ERROR')
            self._discard(state)
            self._incoming.pop(fid, None)
            return
        self._notify_complete(fid, state)

    def _notify_complete(self, fid: int, state: _Incoming) -> None:
        self._send_control(MsgType.FILE_COMPLETE, fid, peer=state.sender,
                           direct=state.direct, status='OK', sha256=state.digest)

    def _unused_path(self, name: str) -> Path:
        path = self.download_dir / name
        n = 1
        while path.exists():
            stem, suffix = Path(name).stem, Path(name).suffix
            path = self.download_dir / f'{stem} ({n}){suffix}'
            n += 1
        return path

    @staticmethod
    def _discard(state: _Incoming) -> None:
        try:
            state.stream.close()
        except OSError:
            pass
        try:
            state.temp_path.unlink(missing_ok=True)
        except OSError:
            pass

    def _run_sender(self, handle: TransferHandle) -> None:
        started = time.monotonic()
        try:
            result = self._send_impl(handle, started)
            handle._result = result
        except BaseException as exc:
            handle._error = exc
            if isinstance(exc, FileTransferError) or handle._cancelled.is_set():
                try:
                    self._send_control(MsgType.FILE_REJECT, handle.transfer_id,
                                       peer=handle.recipient, reason=str(exc)[:140])
                except Exception:
                    pass
            self._emit(handle.transfer_id, 'send', handle.path.name,
                       0, handle.path.stat().st_size if handle.path.exists() else 0,
                       'failed')
        finally:
            handle._done.set()
            with self._lock:
                self._outgoing.pop(handle.transfer_id, None)

    def _check_cancel(self, handle: TransferHandle) -> None:
        if self._stop.is_set() or handle._cancelled.is_set():
            raise FileTransferError('transfer cancelled')

    def _wait_if_paused(self, handle: TransferHandle) -> bool:
        was_paused = False
        while handle._paused.is_set():
            self._check_cancel(handle)
            was_paused = True
            time.sleep(0.05)
        self._check_cancel(handle)
        return was_paused

    def _send_impl(self, handle: TransferHandle, started: float) -> TransferResult:
        path, fid = handle.path, handle.transfer_id
        size = path.stat().st_size
        chunks = math.ceil(size / FILE_CHUNK_SIZE)
        digest = _hash_file(path)
        offer = {'recipient': handle.recipient, 'name': path.name,
                 'size': size, 'total_chunks': chunks, 'sha256': digest}
        if self._route(handle.recipient) is not None:
            offer['sender'] = self.udp.username  # no server to stamp the sender
        self._emit(fid, 'send', path.name, 0, size, 'offering')
        # Sender retries OFFER (receiver repeats ACCEPT on duplicate OFFER).
        early: list[Packet] = []
        accepted = False
        receiver_window = DEFAULT_WINDOW_SIZE
        for attempt in range(self.offer_retries):
            self._wait_if_paused(handle)
            self._send_control(MsgType.FILE_OFFER, fid, peer=handle.recipient, **offer)
            until = time.monotonic() + 0.7
            while time.monotonic() < until:
                self._check_cancel(handle)
                try:
                    packet = handle._events.get(timeout=min(0.1, max(0.001, until-time.monotonic())))
                except queue.Empty:
                    continue
                if packet.msg_type == MsgType.FILE_REJECT:
                    body = self._body(packet) or {}
                    raise FileTransferError(str(body.get('reason', 'file rejected')))
                if packet.msg_type == MsgType.FILE_ACCEPT:
                    accepted = True
                    receiver_window = max(1, packet.window_size or DEFAULT_WINDOW_SIZE)
                    break
                early.append(packet)
            if accepted:
                break
        if not accepted:
            raise FileTransferError('FILE_ACCEPT not received; recipient unavailable')
        self._emit(fid, 'send', path.name, 0, size, 'sending')
        cc = CubicCongestionController()
        # In-flight: index -> (last_send_time, attempts, first_send_time or None)
        inflight: dict[int, tuple[float, int, Optional[float]]] = {}
        acked: set[int] = set()
        next_idx = 0
        total_retries = 0
        next_send_time = 0.0
        ack_bytes = 0
        last_check = 0.0
        check_attempts = 0
        last_progress = 0.0

        def process(packet: Packet) -> Optional[bool]:
            nonlocal ack_bytes, receiver_window, last_progress
            if packet.msg_type == MsgType.FILE_REJECT:
                body = self._body(packet) or {}
                raise FileTransferError(str(body.get('reason', 'file rejected')))
            if packet.msg_type == MsgType.FILE_COMPLETE:
                body = self._body(packet) or {}
                if body.get('status') == 'ERROR':
                    raise FileTransferError('receiver failed SHA-256 verification')
                if body.get('status') == 'OK' and body.get('sha256') == digest:
                    return True
            if packet.msg_type == MsgType.FILE_ACK:
                idx = packet.acknowledgement
                if idx in inflight and idx not in acked:
                    sent_at, tries, first_sent = inflight.pop(idx)
                    acked.add(idx)
                    receiver_window = max(1, packet.window_size or receiver_window)
                    ack_bytes += min(FILE_CHUNK_SIZE, size - idx * FILE_CHUNK_SIZE)
                    sample = (time.monotonic()-first_sent) if first_sent is not None else None
                    cc.on_ack(sample if sample and sample > 0 else None)
                    now = time.monotonic()
                    if now - last_progress > 0.05 or len(acked) == chunks:
                        self._emit(fid, 'send', path.name, ack_bytes, size, 'sending')
                        last_progress = now
            return None

        with path.open('rb') as stream:
            while True:
                if self._wait_if_paused(handle):
                    now = time.monotonic()
                    # Don't misdiagnose a deliberate local pause as packet loss.
                    inflight = {i:(now,t,None) for i,(_,t,_) in inflight.items()}
                    next_send_time = now
                    last_check = now
                for packet in early:
                    if process(packet):
                        return self._finish(handle, size, digest, total_retries, started)
                early.clear()
                # Drain incoming ACKs to clear in-flight slots before sending.
                for _ in range(256):
                    try:
                        packet = handle._events.get_nowait()
                    except queue.Empty:
                        break
                    if process(packet):
                        return self._finish(handle, size, digest, total_retries, started)

                now = time.monotonic()
                window = min(cc.window, receiver_window)
                # Packet-paced new data; never exceed both congestion and flow windows.
                if next_idx < chunks and len(inflight) < window and now >= next_send_time:
                    stream.seek(next_idx * FILE_CHUNK_SIZE)
                    data = stream.read(FILE_CHUNK_SIZE)
                    if len(data) != min(FILE_CHUNK_SIZE, size - next_idx * FILE_CHUNK_SIZE):
                        raise FileTransferError('source file changed during transfer')
                    self._tx(Packet(MsgType.FILE_DATA, sequence=next_idx,
                                    acknowledgement=fid,
                                    payload=_CHUNK_PREFIX.pack(next_idx, chunks) + data),
                             self._route(handle.recipient))
                    inflight[next_idx] = (time.monotonic(), 0, time.monotonic())
                    next_idx += 1
                    next_send_time = time.monotonic() + cc.pacing_interval
                    continue

                # Selective retransmission: only expired unacknowledged chunks.
                # Use per-chunk RTO: one lost ACK must not exponentially
                # increase the global timeout of all other chunks.
                expired = [i for i,(last,tries,_) in inflight.items()
                           if now-last >= min(2.0, cc.rto * (2 ** min(tries, 4)))]
                if expired:
                    cc.on_loss()
                    for i in expired:
                        _, tries, _ = inflight[i]
                        if tries >= self.max_retries:
                            raise FileTransferError(f'chunk {i} exceeded retry limit')
                        stream.seek(i * FILE_CHUNK_SIZE)
                        data = stream.read(min(FILE_CHUNK_SIZE, size-i*FILE_CHUNK_SIZE))
                        self._tx(Packet(MsgType.FILE_DATA, sequence=i,
                                        acknowledgement=fid,
                                        payload=_CHUNK_PREFIX.pack(i, chunks) + data),
                                 self._route(handle.recipient))
                        inflight[i] = (time.monotonic(), tries+1, None)
                        total_retries += 1
                        # Avoid a large retransmission burst.
                        if len(expired) > 1:
                            time.sleep(min(cc.pacing_interval, 0.01))
                    next_send_time = time.monotonic() + cc.pacing_interval
                    continue
                if len(acked) == chunks:
                    if now - last_check >= 0.65:
                        if check_attempts >= self.completion_retries:
                            raise FileTransferError('receiver completion confirmation timed out')
                        self._send_control(MsgType.FILE_COMPLETE, fid,
                                           peer=handle.recipient, status='CHECK')
                        check_attempts += 1
                        last_check = now
                self._check_cancel(handle)
                try:
                    packet = handle._events.get(timeout=0.01)
                except queue.Empty:
                    continue
                if process(packet):
                    return self._finish(handle, size, digest, total_retries, started)

    def _finish(self, handle, size, digest, retries, started) -> TransferResult:
        self._emit(handle.transfer_id, 'send', handle.path.name, size, size, 'completed')
        return TransferResult(handle.transfer_id, 'send', handle.path.name,
                              handle.path, size, digest, retries,
                              time.monotonic()-started)


def _hash_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024*1024), b''):
            digest.update(chunk)
    return digest.hexdigest()
