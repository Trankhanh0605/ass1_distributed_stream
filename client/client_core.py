"""Member 5 application controller: TCP auth/roster + UDP chat/file orchestration.

The GUI receives events using drain_events(); worker threads never manipulate Tk.
All networking remains in the existing raw-socket workers.
"""
from __future__ import annotations

import queue
import threading
import time
from pathlib import Path
from typing import Callable, Optional

from client.tcp_control_client import TCPControlClient
from client.udp_stream_client import UDPStreamClient
from client.reliable_file_transfer import ReliableFileTransfer, TransferHandle, TransferProgress, TransferResult
from common.constants import DEFAULT_HOST, DEFAULT_TCP_PORT, DEFAULT_UDP_PORT
from common.crypto import derive_key
from common.protocol import MsgType


class ClientCore:
    """Thread-safe controller for the presentation/CLI layers.

    login() is blocking and should run on a background thread for Tkinter.
    Events are dictionaries with a ``type`` key, drained on the Tk main thread.
    """

    def __init__(self, server_host: str = DEFAULT_HOST, tcp_port: int = DEFAULT_TCP_PORT,
                 udp_port: int = DEFAULT_UDP_PORT, room_password: str = "",
                 download_dir: str = "downloads") -> None:
        self.server_host = server_host
        self.tcp_port = int(tcp_port)
        self.udp_port = int(udp_port)
        self.room_password = room_password
        self.download_dir = Path(download_dir)
        self.username: Optional[str] = None
        self._tcp: Optional[TCPControlClient] = None
        self._udp: Optional[UDPStreamClient] = None
        self._files: Optional[ReliableFileTransfer] = None
        self._connected = False
        # True after the server is lost: chat and files go directly to peers.
        self._p2p = False
        self._name: Optional[str] = None            # login name, set before login completes
        self._server_ip: Optional[str] = None
        self._peer_table: dict[str, tuple[str, int]] = {}
        self._users: list[str] = []
        self._events: queue.Queue[dict] = queue.Queue()
        self._lock = threading.RLock()
        self._transfer_callbacks: dict[int, Callable[[TransferProgress], None]] = {}
        self._handles: dict[int, TransferHandle] = {}

    @property
    def is_connected(self) -> bool:
        with self._lock:
            return self._connected

    @property
    def is_p2p(self) -> bool:
        """True while the server is lost and peers talk to each other directly."""
        with self._lock:
            return self._connected and self._p2p

    def configure(self, *, server_host: Optional[str] = None,
                  tcp_port: Optional[int] = None, udp_port: Optional[int] = None,
                  room_password: Optional[str] = None) -> None:
        if self.is_connected:
            raise RuntimeError("Disconnect before changing server settings")
        if server_host is not None:
            if not server_host.strip():
                raise ValueError("Server IP is required")
            self.server_host = server_host.strip()
        if tcp_port is not None:
            self.tcp_port = int(tcp_port)
        if udp_port is not None:
            self.udp_port = int(udp_port)
        if room_password is not None:
            self.room_password = room_password
        for port in (self.tcp_port, self.udp_port):
            if not 1 <= port <= 65535:
                raise ValueError("TCP/UDP ports must be 1-65535")

    def login(self, username: str) -> None:
        """Bind UDP first (to know its port), then authenticate via TCP."""
        username = username.strip()
        if not username:
            raise ValueError("Username cannot be blank")
        with self._lock:
            if self._connected or self._tcp is not None:
                raise RuntimeError("A session is already active")
            # Reserve the session while another login thread is starting.
            self._tcp = TCPControlClient(server_host=self.server_host, server_port=self.tcp_port,
                                        key=derive_key(self.room_password) if self.room_password else None,
                                        on_user_list_update=self._on_roster,
                                        on_disconnect=self._on_connection_lost)
            tcp = self._tcp
            self._name = username
            self._p2p = False
            self._peer_table = {}
        udp = None
        files = None
        try:
            udp = UDPStreamClient(
                (self.server_host, self.udp_port), token="pending-auth",
                bind_address=("0.0.0.0", 0), on_message=self._on_chat,
                key=tcp.key,
            )
            udp.username = username
            self._server_ip = udp.server_address[0]
            tcp.connect()
            token = tcp.authenticate(username, udp.local_address[1])
            udp.token = token
            udp.start()
            files = ReliableFileTransfer(
                udp, download_dir=self.download_dir,
                progress_callback=self._on_progress,
                received_callback=self._on_file_received,
                max_file_size=100 * 1024 * 1024,  # modest demo limit to bound disk use
            ).start()
            with self._lock:
                self._udp = udp
                self._files = files
                self.username = username
                self._connected = True
                # The roster usually arrives before this point: apply what we have.
                udp.set_peers(self._peer_table)
            self._emit("roster", users=self.get_online_users())
            self._emit("status", connected=True, text=f"Connected as {username}")
        except Exception as exc:
            if files is not None:
                files.stop()
            if udp is not None:
                udp.stop()
            tcp.disconnect()
            with self._lock:
                if self._tcp is tcp:
                    self._tcp = None
                self.username = None
                self._name = None
                self._peer_table = {}
                self._users = []
                self._connected = False
            self._emit("error", text=f"Login failed: {exc}")
            raise

    def _emit(self, event_type: str, **data) -> None:
        self._events.put({"type": event_type, **data})

    def _on_roster(self, users: list[dict]) -> None:
        online = [item for item in users
                  if isinstance(item, dict) and isinstance(item.get("username"), str)
                  and item.get("status", "online") == "online"]
        names = sorted({item["username"] for item in online})
        table: dict[str, tuple[str, int]] = {}
        for item in online:
            endpoint = self._peer_endpoint(item.get("ip"), item.get("udp_port"))
            if endpoint is not None and item["username"] != self._name:
                table[item["username"]] = endpoint
        with self._lock:
            self._users = names
            self._peer_table = table
            if self._udp is not None:
                self._udp.set_peers(table)
        self._emit("roster", users=names)

    def _peer_endpoint(self, ip, port) -> Optional[tuple[str, int]]:
        """Return a usable (ip, port) for a roster entry, or None if it has none.

        A client that runs on the server's own machine registers as 127.0.0.1.
        Other machines cannot reach that address, so they use the server's IP.
        """
        if not isinstance(ip, str) or not ip:
            return None
        if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535:
            return None
        server_ip = self._server_ip or ""
        if ip.startswith("127.") and server_ip and not server_ip.startswith("127."):
            ip = server_ip
        return ip, port

    def _on_chat(self, packet: dict) -> None:
        private = int(packet["msg_type"]) == int(MsgType.CHAT_UNICAST)
        if packet.get("history"):
            # Replayed from the server's saved history after login.
            ts = packet.get("ts")
            stamp = time.strftime("%d/%m %H:%M", time.localtime(ts))
            self._emit("chat", sender=packet["sender"],
                       recipient=packet.get("recipient"),
                       text=f"[{stamp}] {packet['message']}", private=private,
                       outgoing=(packet["sender"] == self._name),
                       history=True, ts=ts)
            return
        self._emit("chat", sender=packet["sender"],
                   recipient=packet.get("recipient"), text=packet["message"],
                   private=private, outgoing=False)

    def _on_connection_lost(self, reason: str) -> None:
        udp = None
        with self._lock:
            candidate = self._udp
            if (self._connected and not self._p2p and candidate is not None
                    and candidate.key is not None and candidate.peer_names()):
                udp = candidate
        if udp is not None:
            try:
                udp.enter_p2p()
            except RuntimeError:
                udp = None
        if udp is not None:
            with self._lock:
                self._p2p = True
            self._emit("status", connected=True, p2p=True,
                       text=f"Server offline ({reason}): peer-to-peer mode with "
                            f"{len(udp.peer_names())} peer(s)")
            return
        with self._lock:
            self._connected = False
            self._users = []
        self._emit("roster", users=[])
        self._emit("status", connected=False, text=f"Disconnected: {reason}")
        # A worker losing TCP should not leave the UDP file socket active.
        threading.Thread(target=self.disconnect, name="client-cleanup", daemon=True).start()

    def _on_progress(self, progress: TransferProgress) -> None:
        self._emit("transfer", transfer_id=progress.transfer_id,
                   direction=progress.direction, filename=progress.filename,
                   completed_bytes=progress.completed_bytes, total_bytes=progress.total_bytes,
                   fraction=progress.fraction, status=progress.status)
        with self._lock:
            callback = self._transfer_callbacks.get(progress.transfer_id)
        if callback is not None:
            try:
                callback(progress)  # caller's callback runs in worker, not Tk main thread
            except Exception:
                pass

    def _on_file_received(self, result: TransferResult) -> None:
        self._emit("file_received", path=str(result.path), filename=result.filename,
                   bytes=result.size, sha256=result.sha256, sender=result.sender)

    def get_online_users(self) -> list[str]:
        with self._lock:
            return list(self._users)

    def drain_events(self, limit: int = 100) -> list[dict]:
        events = []
        for _ in range(max(0, limit)):
            try:
                events.append(self._events.get_nowait())
            except queue.Empty:
                break
        return events

    def send_chat(self, message: str, recipient: Optional[str] = None) -> int:
        text = message.strip()
        if not text:
            raise ValueError("Cannot send an empty message")
        with self._lock:
            if not self._connected or self._udp is None:
                raise ConnectionError("Not connected")
            udp = self._udp
            sender = self.username
        sequence = udp.send_unicast(recipient, text) if recipient else udp.send_broadcast(text)
        # The UDP server does not echo the sender's own chat messages.
        self._emit("chat", sender=sender, recipient=recipient, text=text,
                   private=bool(recipient), outgoing=True)
        return sequence

    def send_file(self, filepath: str, recipient: str,
                  progress_callback: Optional[Callable[[TransferProgress], None]] = None) -> TransferHandle:
        if not recipient:
            raise ValueError("Select a recipient from the online users list")
        with self._lock:
            if not self._connected or self._files is None:
                raise ConnectionError("Not connected")
            engine = self._files
        handle = engine.send_file(filepath, recipient, blocking=False)
        with self._lock:
            self._handles[handle.transfer_id] = handle
            if progress_callback is not None:
                self._transfer_callbacks[handle.transfer_id] = progress_callback
        self._emit("file_started", filename=Path(filepath).name,
                   recipient=recipient, transfer_id=handle.transfer_id)
        threading.Thread(target=self._watch_transfer, args=(handle,), daemon=True).start()
        return handle

    def _watch_transfer(self, handle: TransferHandle) -> None:
        try:
            result = handle.wait()
            self._emit("file_sent", filename=result.filename, recipient=handle.recipient,
                       bytes=result.size, sha256=result.sha256)
        except Exception as exc:
            self._emit("error", text=f"File transfer {handle.path.name}: {exc}")
        finally:
            with self._lock:
                self._handles.pop(handle.transfer_id, None)
                self._transfer_callbacks.pop(handle.transfer_id, None)

    def cancel_transfer(self, transfer_id: int) -> None:
        with self._lock:
            handle = self._handles.get(transfer_id)
        if handle is not None:
            handle.cancel()

    def disconnect(self) -> None:
        with self._lock:
            files, udp, tcp = self._files, self._udp, self._tcp
            self._files = None
            self._udp = None
            self._tcp = None
            self._connected = False
            self._p2p = False
            self._name = None
            self._peer_table = {}
            self.username = None
            self._users = []
            self._transfer_callbacks.clear()
        if files:
            files.stop()
        if udp:
            udp.stop()
        if tcp:
            tcp.disconnect()
        self._emit("roster", users=[])
        self._emit("status", connected=False, text="Disconnected")

    close = disconnect
