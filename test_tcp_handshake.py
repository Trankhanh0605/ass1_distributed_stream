"""Unit and integration tests for TCP connection handshake and authentication."""

import queue
import sys
import time
import unittest
from pathlib import Path

# Ensure project root is in sys.path when executed directly
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from client.tcp_control_client import TCPControlClient
from server.session_manager import SessionManager
from server.tcp_control_server import TCPControlServer


class TCPHandshakeTests(unittest.TestCase):
    def setUp(self):
        self.session_manager = SessionManager()
        # Bind to port 0 to let OS select an available ephemeral port
        self.server = TCPControlServer(host="127.0.0.1", port=0, session_manager=self.session_manager)
        self.server.start()
        self.server_host, self.server_port = self.server.address

    def tearDown(self):
        self.server.stop()

    def test_successful_handshake_and_authentication(self):
        client = TCPControlClient(self.server_host, self.server_port)
        try:
            client.connect()
            token = client.authenticate("Alice", udp_port=50001)
            self.assertIsNotNone(token)
            self.assertEqual(len(token), 32)  # UUID4 hex string length

            # Verify registered session in SessionManager
            session = self.session_manager.get_by_username("Alice")
            self.assertIsNotNone(session)
            self.assertEqual(session.token, token)
            self.assertEqual(session.udp_address, ("127.0.0.1", 50001))
        finally:
            client.disconnect()

    def test_duplicate_username_is_rejected(self):
        alice = TCPControlClient(self.server_host, self.server_port).connect()
        alice.authenticate("Alice", udp_port=50001)

        imposter = TCPControlClient(self.server_host, self.server_port).connect()
        try:
            with self.assertRaises(ValueError) as ctx:
                imposter.authenticate("Alice", udp_port=50002)
            self.assertIn("already in use", str(ctx.exception))
        finally:
            imposter.disconnect()
            alice.disconnect()

    def test_user_list_update_broadcast(self):
        updates_received = queue.Queue()

        alice = TCPControlClient(
            self.server_host,
            self.server_port,
            on_user_list_update=lambda users: updates_received.put(users),
        ).connect()
        alice.authenticate("Alice", udp_port=50001)

        bob = TCPControlClient(self.server_host, self.server_port).connect()
        bob.authenticate("Bob", udp_port=50002)

        # Alice should receive a roster update that now includes Bob
        try:
            # We wait up to 2 seconds for Alice to get the broadcast with Bob
            roster = None
            start = time.time()
            while time.time() - start < 2.0:
                try:
                    users = updates_received.get(timeout=0.5)
                    usernames = [u["username"] for u in users]
                    if "Bob" in usernames and "Alice" in usernames:
                        roster = usernames
                        break
                except queue.Empty:
                    pass

            self.assertIsNotNone(roster, "Alice never received roster with both Alice and Bob")
            self.assertIn("Alice", roster)
            self.assertIn("Bob", roster)
        finally:
            bob.disconnect()
            alice.disconnect()


if __name__ == "__main__":
    unittest.main()
