#!/usr/bin/env python3
"""Member 5 app entry point: Tkinter GUI or text-only CLI."""
from __future__ import annotations

import argparse
import getpass
import os
import shlex
import sys
import threading
import time

from client.client_core import ClientCore
from common.constants import DEFAULT_HOST, DEFAULT_TCP_PORT, DEFAULT_UDP_PORT


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="ST-Proto collaboration client")
    parser.add_argument("--server", default=DEFAULT_HOST, help="server IPv4 address/hostname")
    parser.add_argument("--tcp-port", type=int, default=DEFAULT_TCP_PORT)
    parser.add_argument("--udp-port", type=int, default=DEFAULT_UDP_PORT)
    parser.add_argument("--username", default="")
    parser.add_argument("--download-dir", default="downloads")
    parser.add_argument("--cli", action="store_true", help="terminal instead of Tkinter")
    parser.add_argument("--gui", action="store_true", help="Tkinter UI (default)")
    parser.add_argument("--room-password", default=None,
                        help="room password (prefer ST_ROOM_PASSWORD env for privacy)")
    return parser.parse_args(argv)


def run_cli(core: ClientCore, username: str) -> int:
    core.login(username or input("Username: ").strip())
    stop = threading.Event()

    def event_printer():
        while not stop.wait(0.12):
            for event in core.drain_events():
                kind = event["type"]
                if kind == "chat":
                    target = "private" if event["private"] else "global"
                    print(f"\n[{target}] {event['sender']}: {event['text']}", flush=True)
                elif kind == "roster":
                    print(f"\n[online] {', '.join(event['users'])}", flush=True)
                elif kind in ("file_received", "file_sent", "error", "status"):
                    print(f"\n[{kind}] {event.get('text', event.get('path', event.get('filename', '')))}", flush=True)

    threading.Thread(target=event_printer, daemon=True).start()
    print("/users  /to USER MESSAGE  /file USER PATH  /quit   (plain text sends global chat)")
    try:
        while core.is_connected:
            try:
                line = input("> ").strip()
            except EOFError:
                break
            if not line:
                continue
            if line == "/quit":
                break
            try:
                if line == "/users":
                    print("Online:", ", ".join(core.get_online_users()))
                elif line.startswith("/to "):
                    _, user, text = line.split(maxsplit=2)
                    core.send_chat(text, user)
                elif line.startswith("/file "):
                    parts = shlex.split(line)
                    if len(parts) != 3:
                        print("Usage: /file USER 'path with spaces'")
                    else:
                        handle = core.send_file(parts[2], parts[1])
                        print(f"Started transfer #{handle.transfer_id}")
                else:
                    core.send_chat(line)
            except (ValueError, ConnectionError, RuntimeError) as exc:
                print(f"Error: {exc}")
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        core.disconnect()
    return 0


def main(argv=None) -> int:
    args = parse_args(argv)
    password = args.room_password
    if password is None:
        password = os.environ.get("ST_ROOM_PASSWORD", "")
    if args.cli and password == "" and sys.stdin.isatty():
        print("Note: blank room password disables encryption if server is likewise unencrypted.")
    core = ClientCore(args.server, args.tcp_port, args.udp_port,
                      room_password=password, download_dir=args.download_dir)
    if args.cli:
        try:
            return run_cli(core, args.username)
        except (OSError, RuntimeError, ValueError) as exc:
            print(f"Connection failed: {exc}", file=sys.stderr)
            return 1
    from gui.app_gui import CollaborationApp
    app = CollaborationApp(core, prefill_username=args.username)
    app.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
