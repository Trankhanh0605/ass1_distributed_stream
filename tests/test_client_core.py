"""Member 5 live TCP/UDP integration and headless client orchestration tests."""
from __future__ import annotations

import tempfile
import time
import unittest
from pathlib import Path

from client.client_core import ClientCore
from examples.member5_dev_server import DemoServer


def until(predicate, seconds=5.0):
    limit = time.monotonic() + seconds
    while time.monotonic() < limit:
        if predicate():
            return True
        time.sleep(0.035)
    return bool(predicate())


class ClientCoreIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.server = DemoServer(tcp_port=0, udp_port=0, room_password="course-demo").start()
        self.clients = []

    def tearDown(self):
        for client in reversed(self.clients):
            client.disconnect()
        self.server.stop()
        self.tmp.cleanup()

    def client(self, username, password="course-demo"):
        obj = ClientCore("127.0.0.1", self.server.tcp_port, self.server.udp_port,
                         room_password=password,
                         download_dir=str(Path(self.tmp.name) / username))
        self.clients.append(obj)
        obj.login(username)
        return obj

    def test_login_roster_broadcast_private_and_disconnect(self):
        alice = self.client("Alice")
        bob = self.client("Bob")
        self.assertTrue(until(lambda: "Bob" in alice.get_online_users()))
        self.assertTrue(until(lambda: "Alice" in bob.get_online_users()))
        alice.send_chat("Hello everyone")
        self.assertTrue(until(lambda: any(
            e["type"] == "chat" and e["text"] == "Hello everyone"
            for e in bob.drain_events())))
        bob.send_chat("Private to Alice", "Alice")
        self.assertTrue(until(lambda: any(
            e["type"] == "chat" and e["private"] and e["text"] == "Private to Alice"
            for e in alice.drain_events())))
        bob.disconnect()
        self.assertTrue(until(lambda: "Bob" not in alice.get_online_users()))

    def test_file_transfer_real_udp_and_aes(self):
        alice = self.client("Alice")
        bob = self.client("Bob")
        self.assertTrue(until(lambda: "Bob" in alice.get_online_users()))
        payload = bytes(range(256)) * 12
        test_path = Path(self.tmp.name) / "report.pdf"
        test_path.write_bytes(payload)
        handle = alice.send_file(str(test_path), "Bob")
        outgoing = handle.wait(timeout=14.0)
        self.assertEqual(outgoing.size, len(payload))
        target = Path(self.tmp.name) / "Bob" / "report.pdf"
        self.assertTrue(until(target.exists))
        self.assertEqual(target.read_bytes(), payload)
        received_events = [e for e in bob.drain_events()
                           if e["type"] == "file_received"]
        self.assertTrue(received_events)
        self.assertEqual(received_events[0]["sender"], "Alice")

    def test_wrong_password_is_rejected(self):
        wrong = ClientCore("127.0.0.1", self.server.tcp_port, self.server.udp_port,
                           room_password="incorrect")
        self.clients.append(wrong)
        with self.assertRaises(Exception):
            wrong.login("Imposter")
        self.assertFalse(wrong.is_connected)

    def test_requires_login_and_valid_recipient(self):
        core = ClientCore()
        with self.assertRaises(ConnectionError):
            core.send_chat("hi")
        with self.assertRaises(ValueError):
            core.send_file(__file__, "")
        with self.assertRaises(ValueError):
            core.login("   ")


if __name__ == "__main__":
    unittest.main()
