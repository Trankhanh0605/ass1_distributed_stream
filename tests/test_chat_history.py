"""Chat history persistence: file format, privacy, and replay after a server restart."""
from __future__ import annotations

import json
import os
import stat
import tempfile
import time
import unittest
from pathlib import Path

from client.client_core import ClientCore
from examples.member5_dev_server import DemoServer
from server.chat_history import ChatHistory


def until(predicate, seconds=5.0):
    limit = time.monotonic() + seconds
    while time.monotonic() < limit:
        if predicate():
            return True
        time.sleep(0.035)
    return bool(predicate())


class ChatHistoryUnitTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = str(Path(self.tmp.name) / "history.jsonl")

    def tearDown(self):
        self.tmp.cleanup()

    def test_messages_survive_reopen(self):
        first = ChatHistory(self.path)
        first.append("broadcast", "alice", "hello all")
        first.append("unicast", "alice", "psst", "bob")
        first.close()
        second = ChatHistory(self.path)
        self.assertEqual(len(second), 2)
        self.assertEqual([e["message"] for e in second.recent_for("alice")],
                         ["hello all", "psst"])
        second.close()

    def test_private_messages_only_visible_to_the_two_people(self):
        history = ChatHistory(None)
        history.append("broadcast", "alice", "public")
        history.append("unicast", "alice", "secret", "bob")
        self.assertEqual([e["message"] for e in history.recent_for("bob")], ["public", "secret"])
        self.assertEqual([e["message"] for e in history.recent_for("alice")], ["public", "secret"])
        self.assertEqual([e["message"] for e in history.recent_for("carol")], ["public"])

    def test_limit_returns_newest_messages_oldest_first(self):
        history = ChatHistory(None)
        for i in range(10):
            history.append("broadcast", "alice", f"m{i}")
        self.assertEqual([e["message"] for e in history.recent_for("bob", 3)],
                         ["m7", "m8", "m9"])
        self.assertEqual(history.recent_for("bob", 0), [])

    def test_bounded_and_file_compacted_on_load(self):
        history = ChatHistory(self.path, max_messages=5)
        for i in range(12):
            history.append("broadcast", "alice", f"m{i}")
        history.close()
        reopened = ChatHistory(self.path, max_messages=5)
        self.assertEqual([e["message"] for e in reopened.recent_for("x", 99)],
                         ["m7", "m8", "m9", "m10", "m11"])
        reopened.close()
        with open(self.path, encoding="utf-8") as handle:
            self.assertEqual(len(handle.read().splitlines()), 5)

    def test_damaged_lines_are_skipped(self):
        good = {"ts": 1.0, "kind": "broadcast", "sender": "a", "recipient": None, "message": "ok"}
        with open(self.path, "w", encoding="utf-8") as handle:
            handle.write(json.dumps(good) + "\n")
            handle.write("{not json\n")
            handle.write(json.dumps({"kind": "broadcast"}) + "\n")
            handle.write(json.dumps({**good, "kind": "unicast"}) + "\n")  # missing recipient
        history = ChatHistory(self.path)
        self.assertEqual([e["message"] for e in history.recent_for("z")], ["ok"])
        history.close()

    @unittest.skipIf(os.name == "nt", "POSIX permissions only")
    def test_file_is_private_to_the_owner(self):
        history = ChatHistory(self.path)
        history.append("broadcast", "alice", "x")
        history.close()
        self.assertEqual(stat.S_IMODE(os.stat(self.path).st_mode), 0o600)

    def test_rejects_invalid_entries(self):
        history = ChatHistory(None)
        with self.assertRaises(ValueError):
            history.append("broadcast", "", "no sender")
        with self.assertRaises(ValueError):
            history.append("unicast", "alice", "no recipient")
        with self.assertRaises(ValueError):
            history.append("shout", "alice", "bad kind")
        with self.assertRaises(ValueError):
            ChatHistory(None, max_messages=0)

    def test_history_never_contains_secrets(self):
        history = ChatHistory(self.path)
        history.append("broadcast", "alice", "hi")
        history.close()
        text = Path(self.path).read_text(encoding="utf-8")
        self.assertNotIn("token", text)
        self.assertNotIn("password", text)


class HistoryReplayTests(unittest.TestCase):
    PASSWORD = "history-demo"

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = str(Path(self.tmp.name) / "chat.jsonl")
        self.clients = []
        self.servers = []

    def tearDown(self):
        for client in reversed(self.clients):
            client.disconnect()
        for server in self.servers:
            server.stop()
        self.tmp.cleanup()

    def start_server(self):
        server = DemoServer(tcp_port=0, udp_port=0, room_password=self.PASSWORD,
                            history_file=self.path).start()
        self.servers.append(server)
        return server

    def login(self, server, name):
        core = ClientCore("127.0.0.1", server.tcp_port, server.udp_port,
                          room_password=self.PASSWORD,
                          download_dir=str(Path(self.tmp.name) / name))
        self.clients.append(core)
        core.login(name)
        return core

    @staticmethod
    def collect(core, bucket):
        bucket.extend(core.drain_events())
        return bucket

    def test_history_returns_after_server_restart(self):
        server = self.start_server()
        alice = self.login(server, "Alice")
        bob = self.login(server, "Bob")
        self.assertTrue(until(lambda: "Bob" in alice.get_online_users()))
        alice.send_chat("Hello everyone")
        alice.send_chat("Only for Bob", "Bob")
        bob_events = []
        self.assertTrue(until(lambda: sum(
            e["type"] == "chat" for e in self.collect(bob, bob_events)) >= 2))
        alice.disconnect()
        bob.disconnect()
        server.stop()

        server2 = self.start_server()
        carol = self.login(server2, "Carol")
        bob2 = self.login(server2, "Bob")
        carol_events, bob_events2 = [], []
        self.assertTrue(until(lambda: any(
            e["type"] == "chat" and e.get("history") and "Hello everyone" in e["text"]
            for e in self.collect(carol, carol_events))))
        self.assertTrue(until(lambda: sum(
            1 for e in self.collect(bob2, bob_events2)
            if e["type"] == "chat" and e.get("history")) >= 2))
        # Carol must not receive the private message; Bob receives both.
        time.sleep(0.3)
        self.collect(carol, carol_events)
        self.assertFalse(any("Only for Bob" in e.get("text", "")
                             for e in carol_events if e["type"] == "chat"))
        private = [e for e in bob_events2
                   if e["type"] == "chat" and e.get("history") and e["private"]]
        self.assertEqual(len(private), 1)
        self.assertIn("Only for Bob", private[0]["text"])
        self.assertFalse(private[0]["outgoing"])  # Bob was the recipient

    def test_own_replayed_messages_are_marked_outgoing(self):
        server = self.start_server()
        alice = self.login(server, "Alice")
        alice.send_chat("my own words")
        self.assertTrue(until(lambda: os.path.exists(self.path)
                              and "my own words" in Path(self.path).read_text(encoding="utf-8")))
        alice.disconnect()
        server.stop()
        server2 = self.start_server()
        alice2 = self.login(server2, "Alice")
        events = []
        self.assertTrue(until(lambda: any(
            e["type"] == "chat" and e.get("history")
            for e in self.collect(alice2, events))))
        replayed = [e for e in events if e["type"] == "chat" and e.get("history")]
        self.assertTrue(replayed[0]["outgoing"])

    def test_history_is_off_when_no_file_is_given(self):
        server = DemoServer(tcp_port=0, udp_port=0, room_password=self.PASSWORD).start()
        self.servers.append(server)
        alice = self.login(server, "Alice")
        bob = self.login(server, "Bob")
        self.assertTrue(until(lambda: "Bob" in alice.get_online_users()))
        alice.send_chat("not stored")
        self.assertTrue(until(lambda: any(
            e["type"] == "chat" for e in bob.drain_events())))
        self.assertFalse(os.path.exists(self.path))


if __name__ == "__main__":
    unittest.main()
