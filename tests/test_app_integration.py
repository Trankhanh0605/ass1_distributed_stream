"""Smoke test of the real application path for file transfer.

Unlike tests/test_file_transfer.py (in-memory session registry, hand-built
server), this starts the actual ``run_server.py`` entry point in a separate
process, logs clients in through the real TCP control handshake, and sends
files over UDP through the relay that ``server_main`` wires in. If the relay
is ever dropped from ``server_main.py`` again, this test fails.
"""

from __future__ import annotations

import hashlib
import itertools
import os
import queue
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

from client.reliable_file_transfer import ReliableFileTransfer
from client.tcp_control_client import TCPControlClient
from client.udp_stream_client import UDPStreamClient
from common.crypto import derive_key

ROOT = Path(__file__).resolve().parent.parent
PASSWORD = 'integration-smoke-room'
STARTUP_TIMEOUT = 20.0


class ServerProcess:
    """``python run_server.py`` on ephemeral localhost ports."""

    def __init__(self):
        env = dict(os.environ, ST_PROTO_PASSWORD=PASSWORD, PYTHONUNBUFFERED='1')
        self.proc = subprocess.Popen(
            [sys.executable, str(ROOT / 'run_server.py'), '--host', '127.0.0.1',
             '--tcp-port', '0', '--udp-port', '0'],
            cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, encoding='utf-8', errors='replace')
        self.output: list[str] = []
        self._lines: queue.Queue[str] = queue.Queue()
        # Keep draining output so server logging can never fill the pipe.
        threading.Thread(target=self._pump, daemon=True).start()
        self.tcp_address, self.udp_address, self.relay_enabled = self._wait_ready()

    def _pump(self):
        for line in self.proc.stdout:
            self.output.append(line)
            self._lines.put(line)

    def _wait_ready(self):
        tcp = udp = None
        relay = False
        deadline = time.monotonic() + STARTUP_TIMEOUT
        while time.monotonic() < deadline:
            if self.proc.poll() is not None and self._lines.empty():
                break
            try:
                line = self._lines.get(timeout=0.1)
            except queue.Empty:
                continue
            if match := re.search(r'TCP ([\d.]+):(\d+)', line):
                tcp = (match[1], int(match[2]))
            if match := re.search(r'UDP ([\d.]+):(\d+)', line):
                udp = (match[1], int(match[2]))
            relay = relay or 'file relay enabled' in line
            if 'Awaiting client connections' in line and tcp and udp:
                return tcp, udp, relay
        self.stop()
        raise RuntimeError('server did not start:\n' + ''.join(self.output))

    def stop(self) -> int:
        if self.proc.poll() is None:
            if os.name == 'posix':
                self.proc.send_signal(signal.SIGINT)  # exercise graceful shutdown
            else:
                self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        return self.proc.returncode


class LoggedInClient:
    """The client stack Member 5's client_core/GUI must assemble."""

    def __init__(self, server: ServerProcess, username: str, download_dir: Path, key: bytes):
        self.received = []
        self.udp = None
        self.tcp = None
        self.engine = None
        try:
            # Bind UDP first: the login request must carry the real UDP port.
            # UDPStreamClient requires a token up front, so use a placeholder
            # and replace it with the issued session token after login.
            self.udp = UDPStreamClient(server.udp_address, 'pending-login',
                                       bind_address=('127.0.0.1', 0), key=key)
            self.tcp = TCPControlClient(*server.tcp_address, key=key).connect()
            self.udp.token = self.tcp.authenticate(username, self.udp.local_address[1])
            self.udp.start()
            self.engine = ReliableFileTransfer(
                self.udp, download_dir, received_callback=self.received.append).start()
        except BaseException:
            self.close()
            raise

    def close(self):
        if self.engine is not None:
            self.engine.stop()
        if self.udp is not None:
            self.udp.stop()
        if self.tcp is not None:
            self.tcp.disconnect()


class RealServerFileTransferSmokeTest(unittest.TestCase):
    user_ids = itertools.count(1)

    @classmethod
    def setUpClass(cls):
        cls.server = ServerProcess()
        cls.key = derive_key(PASSWORD)

    @classmethod
    def tearDownClass(cls):
        code = cls.server.stop()
        if os.name == 'posix' and code != 0:
            raise AssertionError(f'server exited with {code}:\n' + ''.join(cls.server.output))

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        # Unique names per test: the previous test's logout may still be in flight.
        suffix = str(next(self.user_ids))
        self.alice = LoggedInClient(self.server, 'alice-' + suffix, self.root / 'alice', self.key)
        self.addCleanup(self.alice.close)
        self.bob = LoggedInClient(self.server, 'bob-' + suffix, self.root / 'bob', self.key)
        self.addCleanup(self.bob.close)

    def send(self, sender, receiver, name, blob):
        source = self.root / name
        source.write_bytes(blob)
        result = sender.engine.send_file(source, receiver.tcp.username, timeout=30)
        self.assertEqual(result.sha256, hashlib.sha256(blob).hexdigest())
        deadline = time.monotonic() + 2
        while not receiver.received and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertTrue(receiver.received, 'receiver never reported the file')
        saved = receiver.received[-1].path
        self.assertEqual(saved.read_bytes(), blob)
        return saved

    def test_server_announces_file_relay(self):
        self.assertTrue(self.server.relay_enabled, ''.join(self.server.output))

    def test_file_transfer_through_real_server(self):
        self.send(self.alice, self.bob, 'báo-cáo.bin', os.urandom(48 * 1024 + 123))
        self.send(self.bob, self.alice, 'reply.txt', b'got it')

    def test_zero_byte_file_through_real_server(self):
        saved = self.send(self.alice, self.bob, 'empty.txt', b'')
        self.assertEqual(saved.stat().st_size, 0)


if __name__ == '__main__':
    unittest.main()
