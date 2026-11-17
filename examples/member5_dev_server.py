"""Standalone server for Member 5 integration/demo, without editing Member 1 code.

Use until the team integrates server/server_main.py. It combines the existing
TCP control service, UDP chat router and Member 3's file relay.
"""
from __future__ import annotations

import argparse
import threading

from common.constants import DEFAULT_TCP_PORT, DEFAULT_UDP_PORT
from common.crypto import derive_key
from server.chat_history import ChatHistory
from server.file_relay import ReliableFileRelay
from server.session_manager import SessionManager
from server.tcp_control_server import TCPControlServer
from server.udp_streaming_server import UDPStreamingServer


class DemoServer:
    def __init__(self, host="127.0.0.1", tcp_port=DEFAULT_TCP_PORT,
                 udp_port=DEFAULT_UDP_PORT, room_password="", history_file=None):
        key = derive_key(room_password) if room_password else None
        self.sessions = SessionManager()
        # history_file=None keeps chat history off; a path persists it across restarts.
        self.history = ChatHistory(history_file) if history_file else None
        self.tcp = TCPControlServer(
            host, tcp_port, self.sessions, key=key,
            on_login=(lambda session: self.udp.send_history(session)) if self.history else None)
        self.relay = ReliableFileRelay(self.sessions)
        self.udp = UDPStreamingServer(host, udp_port, self.sessions,
                                      file_handler=self.relay, key=key,
                                      history=self.history)
        self.relay.bind(self.udp)

    def start(self):
        self.tcp.start()
        self.udp.start()
        return self

    def stop(self):
        self.udp.stop()
        self.tcp.stop()
        if self.history is not None:
            self.history.close()

    @property
    def tcp_port(self):
        return self.tcp.address[1]

    @property
    def udp_port(self):
        return self.udp.address[1]


def main():
    parser = argparse.ArgumentParser(description="Temporary integration server for GUI demo")
    parser.add_argument("--host", default="127.0.0.1", help="use 0.0.0.0 for LAN")
    parser.add_argument("--tcp-port", type=int, default=DEFAULT_TCP_PORT)
    parser.add_argument("--udp-port", type=int, default=DEFAULT_UDP_PORT)
    parser.add_argument("--room-password", default="",
                        help="all clients must enter the same password")
    parser.add_argument("--history-file", default="chat_history.jsonl",
                        help="chat history file kept across restarts (empty string disables)")
    args = parser.parse_args()
    app = DemoServer(args.host, args.tcp_port, args.udp_port, args.room_password,
                     history_file=args.history_file or None).start()
    print(f"Demo server ready, TCP {app.tcp_port}, UDP {app.udp_port}", flush=True)
    print("Ctrl+C to stop. This demo does not replace server/server_main.py.", flush=True)
    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        pass
    finally:
        app.stop()


if __name__ == "__main__":
    main()
