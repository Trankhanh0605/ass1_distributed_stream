"""Peer-to-peer fallback: clients keep talking after the server is lost."""
from __future__ import annotations

import json
import queue
import socket
import tempfile
import time
import unittest
from pathlib import Path

from client.client_core import ClientCore
from client.reliable_file_transfer import ReliableFileTransfer, TransferHandle
from client.udp_stream_client import PeerPacket, UDPStreamClient
from common.crypto import derive_key, seal_packet
from common.protocol import MsgType, Packet, pack_packet
from examples.member5_dev_server import DemoServer

PASSWORD = "p2p-demo"


def until(predicate, seconds=6.0):
    limit = time.monotonic() + seconds
    while time.monotonic() < limit:
        if predicate():
            return True
        time.sleep(0.035)
    return bool(predicate())


class Inbox:
    """Accumulates drained events so several assertions can inspect them."""

    def __init__(self, core):
        self.core = core
        self.events = []

    def chats(self):
        self.events.extend(self.core.drain_events())
        return [e for e in self.events if e["type"] == "chat"]

    def has_chat(self, text):
        return any(e["text"] == text for e in self.chats())


class ServerLostTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.server = DemoServer(tcp_port=0, udp_port=0, room_password=PASSWORD).start()
        self.clients = []

    def tearDown(self):
        for client in reversed(self.clients):
            client.disconnect()
        self.server.stop()
        self.tmp.cleanup()

    def login(self, name, password=PASSWORD):
        core = ClientCore("127.0.0.1", self.server.tcp_port, self.server.udp_port,
                          room_password=password,
                          download_dir=str(Path(self.tmp.name) / name))
        self.clients.append(core)
        core.login(name)
        return core

    def three_clients(self):
        alice, bob, carol = self.login("Alice"), self.login("Bob"), self.login("Carol")
        for core in (alice, bob, carol):
            self.assertTrue(until(lambda c=core: len(c.get_online_users()) == 3))
        return alice, bob, carol

    def stop_server_and_wait(self, *cores):
        self.server.stop()
        for core in cores:
            self.assertTrue(until(lambda c=core: c.is_p2p), "client did not enter P2P mode")

    def test_roster_carries_each_clients_udp_endpoint(self):
        alice, bob, _ = self.three_clients()
        self.assertEqual(alice._peer_table["Bob"][1], bob._udp.local_address[1])
        self.assertNotIn("Alice", alice._peer_table)

    def test_chat_still_works_after_server_stops(self):
        alice, bob, carol = self.three_clients()
        inboxes = {n: Inbox(c) for n, c in (("alice", alice), ("bob", bob), ("carol", carol))}
        self.stop_server_and_wait(alice, bob, carol)
        self.assertTrue(alice.is_connected)

        alice.send_chat("anyone there?")
        self.assertTrue(until(lambda: inboxes["bob"].has_chat("anyone there?")))
        self.assertTrue(until(lambda: inboxes["carol"].has_chat("anyone there?")))

        bob.send_chat("just for you", "Alice")
        self.assertTrue(until(lambda: inboxes["alice"].has_chat("just for you")))
        time.sleep(0.3)
        self.assertFalse(inboxes["carol"].has_chat("just for you"))
        private = [e for e in inboxes["alice"].chats() if e["text"] == "just for you"][0]
        self.assertEqual(private["sender"], "Bob")
        self.assertTrue(private["private"])

    def test_file_transfer_works_after_server_stops(self):
        alice, bob, carol = self.three_clients()
        self.stop_server_and_wait(alice, bob, carol)
        payload = bytes(range(256)) * 40            # 10 KiB, several chunks
        source = Path(self.tmp.name) / "report.bin"
        source.write_bytes(payload)
        result = alice.send_file(str(source), "Bob").wait(timeout=20.0)
        self.assertEqual(result.size, len(payload))
        target = Path(self.tmp.name) / "Bob" / "report.bin"
        self.assertTrue(until(target.exists))
        self.assertEqual(target.read_bytes(), payload)
        received = [e for e in bob.drain_events() if e["type"] == "file_received"]
        self.assertTrue(received)
        self.assertEqual(received[0]["sender"], "Alice")

        # And the other direction.
        back = Path(self.tmp.name) / "notes.txt"
        back.write_bytes(b"reply " * 500)
        bob.send_file(str(back), "Alice").wait(timeout=20.0)
        self.assertTrue(until((Path(self.tmp.name) / "Alice" / "notes.txt").exists))
        self.assertEqual((Path(self.tmp.name) / "Alice" / "notes.txt").read_bytes(), b"reply " * 500)

    def test_unicast_to_unknown_peer_is_an_error_in_p2p_mode(self):
        alice, bob, _ = self.three_clients()
        self.stop_server_and_wait(alice, bob)
        with self.assertRaises(ConnectionError):
            alice.send_chat("hello?", "Nobody")

    def test_status_event_explains_p2p_mode(self):
        alice, bob, _ = self.three_clients()
        self.stop_server_and_wait(alice, bob)
        statuses = [e for e in alice.drain_events() if e["type"] == "status" and e.get("p2p")]
        self.assertTrue(statuses)
        self.assertTrue(statuses[-1]["connected"])
        self.assertIn("peer-to-peer", statuses[-1]["text"])

    def test_disconnect_after_p2p_resets_the_session(self):
        alice, bob, _ = self.three_clients()
        self.stop_server_and_wait(alice, bob)
        alice.disconnect()
        self.assertFalse(alice.is_connected)
        self.assertFalse(alice.is_p2p)
        with self.assertRaises(ConnectionError):
            alice.send_chat("gone")


class NoKeyTests(unittest.TestCase):
    def test_without_a_room_password_the_client_disconnects_as_before(self):
        server = DemoServer(tcp_port=0, udp_port=0, room_password="").start()
        tmp = tempfile.TemporaryDirectory()
        clients = []
        try:
            for name in ("Alice", "Bob"):
                core = ClientCore("127.0.0.1", server.tcp_port, server.udp_port,
                                  room_password="", download_dir=tmp.name)
                clients.append(core)
                core.login(name)
            self.assertTrue(until(lambda: len(clients[0].get_online_users()) == 2))
            server.stop()
            self.assertTrue(until(lambda: not clients[0].is_connected))
            self.assertFalse(clients[0].is_p2p)
        finally:
            for core in clients:
                core.disconnect()
            server.stop()
            tmp.cleanup()


class DirectChannelTests(unittest.TestCase):
    """UDPStreamClient used on its own, without any server."""

    def setUp(self):
        self.key = derive_key(PASSWORD)
        dead = ("127.0.0.1", 9)  # nothing listens here; only needs to differ from peers
        self.alice = UDPStreamClient(dead, "tok-a", bind_address=("127.0.0.1", 0), key=self.key)
        self.bob = UDPStreamClient(dead, "tok-b", bind_address=("127.0.0.1", 0), key=self.key)
        self.alice.username, self.bob.username = "alice", "bob"
        self.alice.set_peers({"bob": self.bob.local_address})
        self.bob.set_peers({"alice": self.alice.local_address})
        self.alice.start()
        self.bob.start()
        self.alice.enter_p2p()
        self.bob.enter_p2p()

    def tearDown(self):
        self.alice.stop()
        self.bob.stop()

    def test_direct_chat_is_attributed_to_the_roster_name(self):
        self.alice.send_unicast("bob", "hi bob")
        event = self.bob.message_queue.get(timeout=2)
        self.assertEqual((event["sender"], event["message"]), ("alice", "hi bob"))
        self.assertNotIn("history", event)

    def test_a_peer_cannot_speak_as_someone_else(self):
        forged = json.dumps({"sender": "carol", "message": "I am carol"}).encode()
        packet = seal_packet(self.key, Packet(MsgType.CHAT_BROADCAST, payload=forged))
        self.alice._socket.sendto(pack_packet(packet), self.bob.local_address)
        with self.assertRaises(queue.Empty):
            self.bob.message_queue.get(timeout=0.4)

    def test_private_message_for_someone_else_is_dropped(self):
        body = json.dumps({"sender": "alice", "recipient": "carol",
                           "message": "not for bob"}).encode()
        packet = seal_packet(self.key, Packet(MsgType.CHAT_UNICAST, payload=body))
        self.alice._socket.sendto(pack_packet(packet), self.bob.local_address)
        with self.assertRaises(queue.Empty):
            self.bob.message_queue.get(timeout=0.4)

    def test_unknown_sender_address_is_ignored(self):
        rogue = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            body = json.dumps({"sender": "alice", "message": "spoof"}).encode()
            packet = seal_packet(self.key, Packet(MsgType.CHAT_BROADCAST, payload=body))
            rogue.sendto(pack_packet(packet), self.bob.local_address)
        finally:
            rogue.close()
        with self.assertRaises(queue.Empty):
            self.bob.message_queue.get(timeout=0.4)

    def test_wrong_key_from_a_known_peer_is_dropped(self):
        body = json.dumps({"sender": "alice", "message": "wrong key"}).encode()
        packet = seal_packet(derive_key("other"), Packet(MsgType.CHAT_BROADCAST, payload=body))
        self.alice._socket.sendto(pack_packet(packet), self.bob.local_address)
        with self.assertRaises(queue.Empty):
            self.bob.message_queue.get(timeout=0.4)

    def test_history_flag_from_a_peer_is_ignored(self):
        body = json.dumps({"sender": "alice", "message": "pretend old", "history": True,
                           "ts": 1.0}).encode()
        packet = seal_packet(self.key, Packet(MsgType.CHAT_BROADCAST, payload=body))
        self.alice._socket.sendto(pack_packet(packet), self.bob.local_address)
        event = self.bob.message_queue.get(timeout=2)
        self.assertNotIn("history", event)

    def test_direct_file_packet_is_tagged_with_its_peer(self):
        self.alice.send_packet(Packet(MsgType.FILE_DATA, sequence=1, acknowledgement=7,
                                      payload=b"chunk"), peer="bob")
        packet = self.bob.file_queue.get(timeout=2)
        self.assertIsInstance(packet, PeerPacket)
        self.assertEqual(packet.peer, "alice")

    def test_direct_send_needs_a_key_and_a_known_peer(self):
        with self.assertRaises(ConnectionError):
            self.alice.send_packet(Packet(MsgType.FILE_DATA, payload=b"x"), peer="nobody")
        keyless = UDPStreamClient(("127.0.0.1", 9), "t", bind_address=("127.0.0.1", 0))
        try:
            keyless.set_peers({"bob": self.bob.local_address})
            with self.assertRaises(ConnectionError):
                keyless.send_packet(Packet(MsgType.FILE_DATA, payload=b"x"), peer="bob")
            with self.assertRaises(RuntimeError):
                keyless.enter_p2p()
        finally:
            keyless.stop()


class _RecordingUdp:
    """Stand-in for UDPStreamClient that records packets and their destination."""

    def __init__(self, p2p_mode):
        self.p2p_mode = p2p_mode
        self.token = "SECRET-SESSION-TOKEN"
        self.username = "alice"
        self.file_queue = queue.Queue()
        self.sent = []

    def send_packet(self, packet, peer=None):
        self.sent.append((packet, peer))


class FileEngineRoutingTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()

    def engine(self, p2p_mode):
        udp = _RecordingUdp(p2p_mode)
        return udp, ReliableFileTransfer(udp, download_dir=self.tmp.name)

    def test_direct_control_message_never_contains_the_session_token(self):
        udp, engine = self.engine(True)
        engine._send_control(MsgType.FILE_ACCEPT, 5, peer="bob")
        packet, peer = udp.sent[0]
        self.assertEqual(peer, "bob")
        self.assertNotIn(b"SECRET", packet.payload)
        self.assertNotIn("token", json.loads(packet.payload))

    def test_server_mode_still_sends_the_token_to_the_server(self):
        udp, engine = self.engine(False)
        engine._send_control(MsgType.FILE_ACCEPT, 5, peer="bob")
        packet, peer = udp.sent[0]
        self.assertIsNone(peer)
        self.assertEqual(json.loads(packet.payload)["token"], "SECRET-SESSION-TOKEN")

    def test_packet_from_the_wrong_peer_cannot_steer_a_transfer(self):
        _, engine = self.engine(True)
        handle = TransferHandle(engine, 9, Path(self.tmp.name) / "f", "bob")
        engine._outgoing[9] = handle
        ack = Packet(MsgType.FILE_ACK, sequence=9, acknowledgement=0)
        engine._forward_outgoing(PeerPacket(ack.msg_type, 9, 0, 0, b"{}", "mallory"))
        self.assertTrue(handle._events.empty())
        engine._forward_outgoing(PeerPacket(ack.msg_type, 9, 0, 0, b"{}", "bob"))
        self.assertFalse(handle._events.empty())

    def test_direct_offer_must_name_its_true_sender(self):
        udp, engine = self.engine(True)
        digest = "0" * 64
        offer = json.dumps({"sender": "carol", "name": "a.txt", "size": 0,
                            "total_chunks": 0, "sha256": digest}).encode()
        engine._receive_offer(PeerPacket(MsgType.FILE_OFFER, 3, 0, 0, offer, "mallory"))
        self.assertEqual(udp.sent, [])
        self.assertNotIn(3, engine._incoming)

    def test_foreign_peer_cannot_inject_file_data(self):
        udp, engine = self.engine(True)
        from client.reliable_file_transfer import _Incoming
        fid = 11
        state = _Incoming("bob", "a.bin", 4, 1, "0" * 64,
                          Path(self.tmp.name) / "a.part", open(Path(self.tmp.name) / "a.part", "xb+"),
                          set(), direct=True)
        engine._incoming[fid] = state
        data = (0).to_bytes(4, "big") + (1).to_bytes(4, "big") + b"evil"
        engine._receive_data(PeerPacket(MsgType.FILE_DATA, 0, fid, 0, data, "mallory"))
        self.assertEqual(state.received, set())
        self.assertEqual(udp.sent, [])
        state.stream.close()


class PeerEndpointTests(unittest.TestCase):
    def test_loopback_peers_resolve_to_the_server_address_for_remote_clients(self):
        core = ClientCore("192.168.1.20")
        core._server_ip = "192.168.1.20"
        self.assertEqual(core._peer_endpoint("127.0.0.1", 5555), ("192.168.1.20", 5555))
        self.assertEqual(core._peer_endpoint("192.168.1.30", 5556), ("192.168.1.30", 5556))

    def test_loopback_is_kept_when_everything_runs_on_one_machine(self):
        core = ClientCore("127.0.0.1")
        core._server_ip = "127.0.0.1"
        self.assertEqual(core._peer_endpoint("127.0.0.1", 5555), ("127.0.0.1", 5555))

    def test_roster_entries_without_a_port_are_not_peers(self):
        core = ClientCore("127.0.0.1")
        core._server_ip = "127.0.0.1"
        self.assertIsNone(core._peer_endpoint("127.0.0.1", None))
        self.assertIsNone(core._peer_endpoint("127.0.0.1", 0))
        self.assertIsNone(core._peer_endpoint("127.0.0.1", True))
        self.assertIsNone(core._peer_endpoint(None, 5555))


if __name__ == "__main__":
    unittest.main()
