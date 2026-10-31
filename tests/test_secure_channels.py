"""End-to-end tests with AES-256-GCM enabled on the TCP control and UDP streaming channels."""
import queue
import socket
import struct
import sys
import time
import unittest
import zlib
from pathlib import Path
from unittest import mock

# Ensure project root is in sys.path when executed directly
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from client.tcp_control_client import TCPControlClient
from client.udp_stream_client import UDPStreamClient
from common.crypto import derive_key
from common.protocol import MsgType, Packet, pack_packet, send_tcp_packet, unpack_packet
from server.session_manager import SessionManager
from server.tcp_control_server import TCPControlServer
from server.udp_streaming_server import InMemorySessionRegistry, Session, UDPStreamingServer


def wire_spy(sink, real):
    """Wrap a send/pack function so every packet it handles is also recorded as wire bytes."""
    def spy(*args, **kwargs):
        packet = args[-1] if real is send_tcp_packet else args[0]
        sink.append(pack_packet(packet))
        return real(*args, **kwargs)
    return spy


class EncryptedTCPTests(unittest.TestCase):
    def setUp(self):
        self.key = derive_key("room-password")
        self.sessions = SessionManager()
        self.server = TCPControlServer(host="127.0.0.1", port=0,
                                       session_manager=self.sessions, key=self.key)
        self.server.start()
        self.addCleanup(self.server.stop)
        self.host, self.port = self.server.address

    def _client(self, key, **kwargs):
        client = TCPControlClient(self.host, self.port, key=key, **kwargs)
        client.connect()
        self.addCleanup(client.disconnect)
        return client

    def test_login_and_roster_work_with_matching_key(self):
        alice = self._client(self.key)
        token = alice.authenticate("Alice", udp_port=50101)
        self.assertEqual(len(token), 32)
        users = alice.user_list_queue.get(timeout=2)
        self.assertEqual([u["username"] for u in users], ["Alice"])

    def test_nothing_readable_crosses_the_wire(self):
        sent = []
        with mock.patch("client.tcp_control_client.send_tcp_packet",
                        side_effect=wire_spy(sent, send_tcp_packet)), \
             mock.patch("server.tcp_control_server.send_tcp_packet",
                        side_effect=wire_spy(sent, send_tcp_packet)):
            alice = self._client(self.key)
            alice.authenticate("Alice", udp_port=50102)
            alice.user_list_queue.get(timeout=2)
        traffic = b"".join(sent)
        self.assertGreaterEqual(len(sent), 3)  # AUTH_REQ, AUTH_RESP, USER_LIST_UPDATE at least
        for secret in (b"Alice", b"udp_port", b"token", b"status", b"username", b"online"):
            self.assertNotIn(secret, traffic, secret)

    def test_plaintext_traffic_is_visible_without_a_key(self):
        # Control experiment: proves the previous test would notice a leak.
        sent = []
        plain_server = TCPControlServer(host="127.0.0.1", port=0, session_manager=SessionManager())
        plain_server.start()
        self.addCleanup(plain_server.stop)
        with mock.patch("client.tcp_control_client.send_tcp_packet",
                        side_effect=wire_spy(sent, send_tcp_packet)):
            client = TCPControlClient(*plain_server.address)
            client.connect()
            self.addCleanup(client.disconnect)
            client.authenticate("Alice", udp_port=50103)
        self.assertIn(b"Alice", b"".join(sent))

    def test_wrong_room_password_cannot_log_in(self):
        intruder = self._client(derive_key("another-password"))
        with self.assertRaises(ValueError) as ctx:
            intruder.authenticate("Mallory", udp_port=50104)
        self.assertIn("wrong room password", str(ctx.exception))
        self.assertIsNone(self.sessions.get_by_username("Mallory"))

    def test_plaintext_client_cannot_log_in_to_encrypted_server(self):
        client = self._client(None)
        with self.assertRaises(ValueError):
            client.authenticate("Plain", udp_port=50105)
        self.assertIsNone(self.sessions.get_by_username("Plain"))

    def test_encrypted_client_cannot_log_in_to_plaintext_server(self):
        plain_server = TCPControlServer(host="127.0.0.1", port=0, session_manager=SessionManager())
        plain_server.start()
        self.addCleanup(plain_server.stop)
        client = TCPControlClient(*plain_server.address, key=self.key)
        client.connect()
        self.addCleanup(client.disconnect)
        with self.assertRaises(ValueError):
            client.authenticate("Alice", udp_port=50106)

    def test_server_survives_garbage_and_still_serves_real_clients(self):
        with socket.create_connection((self.host, self.port), timeout=2) as raw:
            # Valid header and CRC32, but the payload is not an encrypted blob.
            raw.sendall(pack_packet(Packet(MsgType.AUTH_REQ, payload=b"x" * 60)))
            raw.settimeout(2)
            self.assertEqual(raw.recv(100), b"")  # server just closes the connection
        alice = self._client(self.key)
        self.assertTrue(alice.authenticate("Alice", udp_port=50107))

    def test_duplicate_username_is_still_reported_over_the_encrypted_channel(self):
        self._client(self.key).authenticate("Alice", udp_port=50108)
        second = self._client(self.key)
        with self.assertRaises(ValueError) as ctx:
            second.authenticate("Alice", udp_port=50109)
        self.assertIn("already in use", str(ctx.exception))

    def test_roster_reaches_other_clients_while_heartbeats_flow(self):
        alice = self._client(self.key, heartbeat_interval=0.05, heartbeat_timeout=5)
        alice.authenticate("Alice", udp_port=50110)
        bob = self._client(self.key, heartbeat_interval=0.05, heartbeat_timeout=5)
        bob.authenticate("Bob", udp_port=50111)
        deadline = time.monotonic() + 3
        names = set()
        while time.monotonic() < deadline and names != {"Alice", "Bob"}:
            try:
                names = {u["username"] for u in alice.user_list_queue.get(timeout=0.2)}
            except queue.Empty:
                pass
        self.assertEqual(names, {"Alice", "Bob"})
        time.sleep(0.5)  # many heartbeats interleaved with roster pushes must not corrupt the stream
        self.assertIsNotNone(self.sessions.get_by_username("Alice"))
        self.assertIsNotNone(self.sessions.get_by_username("Bob"))


class EncryptedUDPTests(unittest.TestCase):
    def setUp(self):
        self.key = derive_key("room-password")
        self.sessions = InMemorySessionRegistry()
        self.file_packets = queue.Queue()
        self.server = UDPStreamingServer(
            host="127.0.0.1", port=0, sessions=self.sessions, key=self.key,
            file_handler=lambda packet, session, address: self.file_packets.put((packet, session)))
        self.server.start()
        self.addCleanup(self.server.stop)
        self.clients = {}
        for name in ("alice", "bob", "carol"):
            self._add_client(name, self.key)

    def _add_client(self, name, key):
        token = "token-" + name
        client = UDPStreamClient(self.server.address, token,
                                 bind_address=("127.0.0.1", 0), key=key).start()
        self.addCleanup(client.stop)
        self.clients[name] = client
        self.sessions.add(Session(name, token, client.local_address))
        return client

    def test_broadcast_and_unicast_are_delivered(self):
        alice, bob, carol = (self.clients[n] for n in ("alice", "bob", "carol"))
        alice.send_broadcast("Hello everyone")
        for client in (bob, carol):
            event = client.message_queue.get(timeout=2)
            self.assertEqual((event["sender"], event["message"]), ("alice", "Hello everyone"))
        alice.send_unicast("bob", "Private")
        self.assertEqual(bob.message_queue.get(timeout=2)["message"], "Private")
        with self.assertRaises(queue.Empty):
            carol.message_queue.get(timeout=0.3)

    def test_chat_is_not_readable_on_the_wire(self):
        sent = []
        with mock.patch("client.udp_stream_client.pack_packet", side_effect=wire_spy(sent, pack_packet)), \
             mock.patch("server.udp_streaming_server.pack_packet", side_effect=wire_spy(sent, pack_packet)):
            self.clients["alice"].send_broadcast("top secret plan")
            self.clients["bob"].message_queue.get(timeout=2)
        traffic = b"".join(sent)
        # alice->server, then one server packing that is sent to both bob and carol.
        self.assertGreaterEqual(len(sent), 2)
        for secret in (b"top secret", b"token-alice", b"message", b"sender"):
            self.assertNotIn(secret, traffic, secret)

    def test_sender_name_still_comes_from_the_session_not_the_client(self):
        self.clients["alice"].send_broadcast("hi")
        self.assertEqual(self.clients["bob"].message_queue.get(timeout=2)["sender"], "alice")

    def test_client_with_wrong_key_neither_sends_nor_receives(self):
        mallory = self._add_client("mallory", derive_key("another-password"))
        mallory.send_broadcast("I should be dropped")
        for name in ("alice", "bob", "carol"):
            with self.assertRaises(queue.Empty):
                self.clients[name].message_queue.get(timeout=0.3)
        self.clients["alice"].send_broadcast("nobody outside can read this")
        self.assertEqual(self.clients["bob"].message_queue.get(timeout=2)["sender"], "alice")
        with self.assertRaises(queue.Empty):
            mallory.message_queue.get(timeout=0.3)

    def test_plaintext_client_is_dropped_by_encrypted_server(self):
        plain = self._add_client("plain", None)
        plain.send_broadcast("unencrypted")
        with self.assertRaises(queue.Empty):
            self.clients["alice"].message_queue.get(timeout=0.3)

    def test_forged_plaintext_datagram_is_dropped_and_server_keeps_working(self):
        body = b'{"token":"token-alice","message":"forged"}'
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as rogue:
            rogue.sendto(pack_packet(Packet(MsgType.CHAT_BROADCAST, payload=body)), self.server.address)
            rogue.sendto(b"\x00" * 64, self.server.address)
        with self.assertRaises(queue.Empty):
            self.clients["bob"].message_queue.get(timeout=0.3)
        self.clients["alice"].send_broadcast("still alive")
        self.assertEqual(self.clients["bob"].message_queue.get(timeout=2)["message"], "still alive")

    def test_tampered_sequence_is_rejected(self):
        # Replay alice's real ciphertext with a different sequence number from her own address.
        captured = []
        with mock.patch("client.udp_stream_client.pack_packet", side_effect=wire_spy(captured, pack_packet)):
            self.clients["alice"].send_broadcast("original")
        self.clients["bob"].message_queue.get(timeout=2)
        genuine = bytearray(captured[0])
        genuine[7] ^= 0x01  # flip a bit in the sequence field (header bytes 4-7)
        # Fix the CRC32 so only the AEAD tag can catch the change.
        genuine[16:20] = b"\0\0\0\0"
        genuine[16:20] = struct.pack("!I", zlib.crc32(bytes(genuine)) & 0xFFFFFFFF)
        unpack_packet(bytes(genuine))  # control: the integrity check passes, so GCM must reject it
        self.clients["alice"]._socket.sendto(bytes(genuine), self.server.address)
        with self.assertRaises(queue.Empty):
            self.clients["bob"].message_queue.get(timeout=0.3)

    def test_file_packets_reach_the_handler_decrypted(self):
        self.clients["alice"].send_packet(Packet(MsgType.FILE_DATA, sequence=3, payload=b"chunk-bytes"))
        packet, session = self.file_packets.get(timeout=2)
        self.assertEqual((packet.msg_type, packet.sequence, packet.payload),
                         (MsgType.FILE_DATA, 3, b"chunk-bytes"))
        self.assertEqual(session.username, "alice")

    def test_server_relay_of_file_packets_is_encrypted_and_decrypted_by_the_client(self):
        sent = []
        bob = self.clients["bob"]
        with mock.patch("server.udp_streaming_server.pack_packet", side_effect=wire_spy(sent, pack_packet)):
            self.assertTrue(self.server.send_packet(
                Packet(MsgType.FILE_DATA, payload=b"relayed-secret-chunk"), bob.local_address))
            received = bob.file_queue.get(timeout=2)
        self.assertEqual(received.payload, b"relayed-secret-chunk")
        self.assertNotIn(b"relayed-secret-chunk", b"".join(sent))


if __name__ == "__main__":
    unittest.main()
