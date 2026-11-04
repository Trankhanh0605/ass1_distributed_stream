import json
import queue
import socket
import sys
import threading
import unittest
from pathlib import Path

# Ensure project root is in sys.path when executed directly
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from client.udp_stream_client import UDPStreamClient
from common.protocol import MsgType, Packet, pack_packet
from server.udp_streaming_server import (
    InMemorySessionRegistry,
    Session,
    UDPStreamingServer,
)


class UDPStreamingIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.sessions = InMemorySessionRegistry()
        self.server = UDPStreamingServer(host="127.0.0.1", port=0,
                                         sessions=self.sessions)
        self.server.start()
        self.clients = {}
        for name in ("alice", "bob", "carol"):
            token = "token-" + name
            client = UDPStreamClient(self.server.address, token,
                                     bind_address=("127.0.0.1", 0)).start()
            self.clients[name] = client
            self.sessions.add(Session(name, token, client.local_address))

    def tearDown(self):
        for client in self.clients.values():
            client.stop()
        self.server.stop()

    def test_broadcast_unicast_and_sequence(self):
        alice, bob, carol = (self.clients[name] for name in
                             ("alice", "bob", "carol"))
        first = alice.send_broadcast("Hello everyone")
        for client in (bob, carol):
            event = client.message_queue.get(timeout=2)
            self.assertEqual((event["sender"], event["message"], event["sequence"]),
                             ("alice", "Hello everyone", first))
            self.assertEqual(event["msg_type"], MsgType.CHAT_BROADCAST)
        second = alice.send_unicast("bob", "Private message")
        event = bob.message_queue.get(timeout=2)
        self.assertEqual((event["sender"], event["recipient"], event["message"],
                          event["sequence"], event["msg_type"]),
                         ("alice", "bob", "Private message", second,
                          MsgType.CHAT_UNICAST))
        self.assertEqual(second, (first + 1) & 0xffffffff)
        with self.assertRaises(queue.Empty):
            carol.message_queue.get(timeout=0.2)
        with self.assertRaises(queue.Empty):
            alice.message_queue.get(timeout=0.2)

    def test_malformed_and_unauthorized_datagrams_do_not_stop_server(self):
        alice, bob = self.clients["alice"], self.clients["bob"]
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as rogue:
            rogue.sendto(b"short", self.server.address)
            rogue.sendto(pack_packet(Packet(MsgType.CHAT_BROADCAST,
                                           payload=b"not-json")), self.server.address)
            # Possessing a token alone does not permit spoofing a session address.
            data = json.dumps({"token": "token-alice", "message": "forged"}).encode()
            rogue.sendto(pack_packet(Packet(MsgType.CHAT_BROADCAST, payload=data)),
                         self.server.address)
        alice.send_broadcast("still alive")
        event = bob.message_queue.get(timeout=2)
        self.assertEqual(event["message"], "still alive")
        with self.assertRaises(queue.Empty):
            bob.message_queue.get(timeout=0.2)


class FileIsolationTests(unittest.TestCase):
    def test_file_relay_uses_server_endpoint_and_rejects_chat(self):
        sessions = InMemorySessionRegistry()
        receiver_address = None

        def relay(packet, session, address):
            self.assertEqual(session.username, "alice")
            server.send_packet(packet, receiver_address)

        server = UDPStreamingServer(host="127.0.0.1", port=0,
                                    sessions=sessions, file_handler=relay)
        server.start()
        alice = UDPStreamClient(server.address, "a", ("127.0.0.1", 0)).start()
        bob = UDPStreamClient(server.address, "b", ("127.0.0.1", 0)).start()
        try:
            sessions.add(Session("alice", "a", alice.local_address))
            sessions.add(Session("bob", "b", bob.local_address))
            receiver_address = bob.local_address
            packet = Packet(MsgType.FILE_DATA, sequence=42, payload=b"chunk data")
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as rogue:
                rogue.sendto(pack_packet(packet), bob.local_address)
                with self.assertRaises(queue.Empty):
                    bob.file_queue.get(timeout=0.2)
            alice.send_packet(packet)
            self.assertEqual(bob.file_queue.get(timeout=2), packet)
            with self.assertRaises(ValueError):
                server.send_packet(Packet(MsgType.CHAT_BROADCAST), bob.local_address)
        finally:
            alice.stop()
            bob.stop()
            server.stop()

    def test_blocked_file_handler_does_not_block_chat(self):
        entered, release = threading.Event(), threading.Event()

        def slow_handler(packet, session, address):
            entered.set()
            release.wait(3)

        sessions = InMemorySessionRegistry()
        server = UDPStreamingServer(host="127.0.0.1", port=0,
                                    sessions=sessions, file_handler=slow_handler)
        server.start()
        alice = UDPStreamClient(server.address, "a", ("127.0.0.1", 0)).start()
        bob = UDPStreamClient(server.address, "b", ("127.0.0.1", 0)).start()
        try:
            sessions.add(Session("alice", "a", alice.local_address))
            sessions.add(Session("bob", "b", bob.local_address))
            alice.send_packet(Packet(MsgType.FILE_DATA, payload=b"file chunk"))
            self.assertTrue(entered.wait(2), "file handler did not start")
            alice.send_broadcast("chat during transfer")
            self.assertEqual(bob.message_queue.get(timeout=1)["message"],
                             "chat during transfer")
        finally:
            release.set()
            alice.stop()
            bob.stop()
            server.stop()


class ClientRobustnessTests(unittest.TestCase):
    def test_file_callback_and_missing_sequence_do_not_block_chat(self):
        entered, release = threading.Event(), threading.Event()

        def slow_file_callback(packet):
            entered.set()
            release.wait(3)

        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as server:
            server.bind(("127.0.0.1", 0))
            client = UDPStreamClient(server.getsockname(), "test-token",
                                     bind_address=("127.0.0.1", 0),
                                     on_file_packet=slow_file_callback).start()
            try:
                server.sendto(pack_packet(Packet(MsgType.FILE_DATA, payload=b"chunk")),
                              client.local_address)
                self.assertTrue(entered.wait(2), "file callback did not start")
                payload = json.dumps({"sender": "alice", "message": "later"}).encode()
                server.sendto(pack_packet(Packet(MsgType.CHAT_BROADCAST,
                                                 sequence=10, payload=payload)),
                              client.local_address)
                self.assertEqual(client.message_queue.get(timeout=1)["sequence"], 10)
            finally:
                release.set()
                client.stop()

    def test_bad_server_datagrams_do_not_stop_client(self):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as server:
            server.bind(("127.0.0.1", 0))
            client = UDPStreamClient(server.getsockname(), "test-token",
                                     bind_address=("127.0.0.1", 0)).start()
            try:
                server.sendto(b"bad packet", client.local_address)
                server.sendto(pack_packet(Packet(MsgType.CHAT_BROADCAST,
                                                 payload=b"not-json")), client.local_address)
                payload = json.dumps({"sender": "alice", "message": "valid"}).encode()
                server.sendto(pack_packet(Packet(MsgType.CHAT_BROADCAST,
                                                 sequence=10, payload=payload)),
                              client.local_address)
                event = client.message_queue.get(timeout=2)
                self.assertEqual((event["message"], event["sequence"]), ("valid", 10))
            finally:
                client.stop()


if __name__ == "__main__":
    unittest.main()
