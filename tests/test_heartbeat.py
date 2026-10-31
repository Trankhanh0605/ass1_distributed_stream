"""Heartbeat monitor tests, including eviction by a real TCP control server."""
import sys
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

# Ensure project root is in sys.path when executed directly
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from client.heartbeat import HeartbeatMonitor
from client.tcp_control_client import TCPControlClient
from server.session_manager import SessionManager
from server.tcp_control_server import TCPControlServer


class HeartbeatMonitorTests(unittest.TestCase):
    def test_sends_periodically_and_stops(self):
        sent = []
        monitor = HeartbeatMonitor(lambda: sent.append(1), lambda: None,
                                   interval=0.05, timeout=5).start()
        time.sleep(0.4)
        monitor.stop()
        count = len(sent)
        self.assertGreaterEqual(count, 4)
        time.sleep(0.2)
        self.assertEqual(len(sent), count)

    def test_silence_triggers_on_timeout_exactly_once(self):
        fired = threading.Event()
        calls = []
        monitor = HeartbeatMonitor(lambda: None, lambda: (calls.append(1), fired.set()),
                                   interval=0.05, timeout=0.2).start()
        self.assertTrue(fired.wait(2))
        time.sleep(0.3)
        monitor.stop()
        self.assertEqual(len(calls), 1)

    def test_notify_alive_prevents_timeout(self):
        calls = []
        monitor = HeartbeatMonitor(lambda: None, lambda: calls.append(1),
                                   interval=0.05, timeout=0.2).start()
        for _ in range(16):
            monitor.notify_alive()
            time.sleep(0.05)
        monitor.stop()
        self.assertEqual(calls, [])

    def test_send_failure_triggers_on_timeout(self):
        fired = threading.Event()

        def broken_send():
            raise BrokenPipeError("peer is gone")

        monitor = HeartbeatMonitor(broken_send, fired.set, interval=0.05, timeout=5).start()
        self.assertTrue(fired.wait(2))
        monitor.stop()

    def test_failing_callback_does_not_kill_the_process(self):
        done = threading.Event()

        def bad_callback():
            done.set()
            raise RuntimeError("boom")

        with self.assertLogs("client.heartbeat", level="ERROR"):
            monitor = HeartbeatMonitor(lambda: None, bad_callback,
                                       interval=0.05, timeout=0.1).start()
            self.assertTrue(done.wait(2))
            monitor.stop()

    def test_stop_from_inside_on_timeout_does_not_deadlock(self):
        finished = threading.Event()
        holder = {}

        def on_timeout():
            holder["monitor"].stop()
            finished.set()

        holder["monitor"] = HeartbeatMonitor(lambda: None, on_timeout,
                                             interval=0.05, timeout=0.1).start()
        self.assertTrue(finished.wait(2))

    def test_stop_is_idempotent_and_start_runs_once(self):
        sent = []
        monitor = HeartbeatMonitor(lambda: sent.append(1), lambda: None, interval=0.05, timeout=5)
        self.assertIs(monitor.start(), monitor)
        monitor.start()
        monitor.stop()
        monitor.stop()

    def test_invalid_settings_are_rejected(self):
        for interval, timeout in ((5, 3), (0, 3), (-1, 3), (3, 3)):
            with self.assertRaises(ValueError, msg=(interval, timeout)):
                HeartbeatMonitor(lambda: None, lambda: None, interval=interval, timeout=timeout)


class ServerEvictionTests(unittest.TestCase):
    """The real server drops silent clients; the heartbeat keeps a client online."""

    def setUp(self):
        patcher = mock.patch("server.tcp_control_server.HEARTBEAT_TIMEOUT", 0.6)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.sessions = SessionManager()
        self.server = TCPControlServer(host="127.0.0.1", port=0, session_manager=self.sessions)
        self.server.start()
        self.addCleanup(self.server.stop)
        self.host, self.port = self.server.address

    def _wait_until(self, condition, limit=3.0):
        deadline = time.monotonic() + limit
        while time.monotonic() < deadline:
            if condition():
                return True
            time.sleep(0.05)
        return False

    def test_client_without_heartbeat_is_evicted_and_notified(self):
        lost = threading.Event()
        reasons = []
        # interval 50 s means no heartbeat is ever sent during this test.
        client = TCPControlClient(self.host, self.port, heartbeat_interval=50,
                                  heartbeat_timeout=100,
                                  on_disconnect=lambda reason: (reasons.append(reason), lost.set()))
        client.connect()
        self.addCleanup(client.disconnect)
        client.authenticate("Silent", udp_port=50011)
        self.assertIsNotNone(self.sessions.get_by_username("Silent"))
        self.assertTrue(self._wait_until(lambda: self.sessions.get_by_username("Silent") is None))
        self.assertTrue(lost.wait(2), "client was not told the connection dropped")
        self.assertEqual(len(reasons), 1)

    def test_heartbeating_client_stays_online(self):
        lost = []
        client = TCPControlClient(self.host, self.port, heartbeat_interval=0.1,
                                  heartbeat_timeout=5, on_disconnect=lost.append)
        client.connect()
        self.addCleanup(client.disconnect)
        client.authenticate("Alive", udp_port=50012)
        time.sleep(1.5)  # more than twice the patched 0.6 s server timeout
        self.assertIsNotNone(self.sessions.get_by_username("Alive"))
        self.assertEqual(lost, [])

    def test_client_detects_server_shutdown(self):
        lost = threading.Event()
        client = TCPControlClient(self.host, self.port, heartbeat_interval=0.1,
                                  heartbeat_timeout=5, on_disconnect=lambda reason: lost.set())
        client.connect()
        self.addCleanup(client.disconnect)
        client.authenticate("Watcher", udp_port=50013)
        self.server.stop()
        self.assertTrue(lost.wait(3), "client did not notice the server went away")

    def test_deliberate_disconnect_does_not_report_a_loss(self):
        lost = []
        client = TCPControlClient(self.host, self.port, heartbeat_interval=0.1,
                                  heartbeat_timeout=5, on_disconnect=lost.append)
        client.connect()
        client.authenticate("Leaver", udp_port=50014)
        client.disconnect()
        time.sleep(0.4)
        self.assertEqual(lost, [])
        self.assertTrue(self._wait_until(lambda: self.sessions.get_by_username("Leaver") is None))


if __name__ == "__main__":
    unittest.main()
