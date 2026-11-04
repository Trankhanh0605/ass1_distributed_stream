from __future__ import annotations
import sys
import signal
import threading
import os
from server.udp_streaming_server import UDPStreamingServer
from server.tcp_control_server import TCPControlServer
from server.session_manager import SessionManager
from server.file_relay import ReliableFileRelay
from common.crypto import derive_key
from common.constants import (
  DEFAULT_BIND_HOST, 
  DEFAULT_TCP_PORT, 
  DEFAULT_UDP_PORT
)
import argparse
import logging

logger=logging.getLogger("server")

def parse_args(argv: list[str]|  None=None) ->argparse.Namespace: 
  parser = argparse.ArgumentParser(
        description="ST-Proto Collaborative Distributed Streaming Server"
  )
  parser.add_argument(
    "--host", 
    default=DEFAULT_BIND_HOST, 
    help=f"IP address to bind listening sockets (default: {DEFAULT_BIND_HOST})",
  )
  parser.add_argument(
    "--tcp-port", 
    type=int,
    default=DEFAULT_TCP_PORT, 
    help=f"TCP Control port (default: {DEFAULT_TCP_PORT})",
  )
  parser.add_argument(
    "--udp-port", 
    type=int, 
    default=DEFAULT_UDP_PORT, 
    help=f"UDP Streaming port (default: {DEFAULT_UDP_PORT})",
  )
  parser.add_argument(
    "--password",
    default=os.environ.get("ST_PROTO_PASSWORD"),
    help=(
      "shared room password used to derive the AES-256-GCM key "
      "(can also be set with ST_PROTO_PASSWORD)"
    ),
  )

  args = parser.parse_args(argv)
  if not args.password:
    parser.error("a shared room password is required via --password or ST_PROTO_PASSWORD")
  return args

def main (argv: list[str] | None=None)-> int: 
  logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
  )
  
  args = parse_args(argv)
  key = derive_key(args.password)
  
  # 1. Initialize shared state
  session_manager = SessionManager()

  # 2. Instantiate transport servers sharing the session manager
  tcp_server=TCPControlServer(
    host=args.host, 
    port=args.tcp_port, 
    session_manager=session_manager,
    key=key,
  )

  # Reliable file relay (Member 3): routes FILE_* packets between the
  # authenticated sessions registered by the TCP control server.
  file_relay = ReliableFileRelay(session_manager)

  udp_server=UDPStreamingServer(
    host=args.host, 
    port=args.udp_port,
    sessions=session_manager,
    file_handler=file_relay,
    key=key,
  )
  file_relay.bind(udp_server)

  stop_event = threading.Event()

  def handle_signal(sig, frame): 
    logger.info("Shutdown signal received (%s), terminating server...", sig)
    stop_event.set()

  signal.signal(signal.SIGINT, handle_signal)
  signal.signal(signal.SIGTERM, handle_signal)

  exit_code=0
  try: 
    # 3. Start server
    tcp_server.start()
    udp_server.start()

    tcp_ip, tcp_port=tcp_server.address
    udp_ip, udp_port=udp_server.address

    print(f"[SERVER] Control Server running on TCP {tcp_ip}:{tcp_port}")
    print(f"[SERVER] Streaming Server running on UDP {udp_ip}:{udp_port}")
    print("[SERVER] Reliable file relay enabled on the UDP streaming port")
    print("[SERVER] Awaiting client connections... (Press Ctrl+C to stop)", flush=True)

    # 4. Wait until interuption signal
    stop_event.wait()

  except Exception as exc: 
    logger.exception("Server encountered fatal error: %s", exc)
    exit_code=1

  finally:
    logger.info("Stopping servers...")
    try:
      tcp_server.stop()
    except Exception:
      pass
    try:
      udp_server.stop()
    except Exception:
      pass
    logger.info("All server sockets closed cleanly.")

  return exit_code

if __name__ == "__main__":
    sys.exit(main())
