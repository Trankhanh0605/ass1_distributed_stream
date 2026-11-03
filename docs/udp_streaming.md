# UDP streaming integration

The UDP chat worker can be tested independently while the TCP, GUI, security,
and reliable-file components are under development:

```sh
python -m unittest tests.test_udp_protocol tests.test_udp_streaming -v
```

The tests create a UDP server and three clients on loopback, exercising global
and private chat, malformed datagrams, endpoint checks, sequence numbers, and
chat while a file handler is blocked. The rest of the application is currently
placeholder code; `run_server.py` and `run_client.py` are not yet an integrated
application.

## Server and session integration

`UDPStreamingServer(host, port, sessions, file_handler=None)` binds its UDP
socket at construction; call `start()` and `stop()` for its lifetime. The TCP
session manager must provide thread-safe `get_by_token(token)`,
`get_by_username(username)`, and `list_sessions()` methods. Each returned
session has `username`, `token`, and `udp_address` (an IPv4 address and port).
Register the client's actual network-reachable source IP and bound UDP port
when the TCP layer authenticates it; revoke the entry on disconnect. A socket
bound to `0.0.0.0` reports that wildcard locally, which is not the remote
source IP. The `Session` and `InMemorySessionRegistry` classes are test adapters,
not a replacement for authentication.

Chat packets contain a token; the server checks it and the registered source
endpoint, then forwards a sender identity derived from the session. Broadcasts
are delivered to other online sessions; unicasts only to the named recipient.
Unknown recipients and invalid datagrams are silently dropped. Sequences wrap
at 32 bits and are forwarded unchanged; receivers record the last observed
sequence per sender for diagnostics without waiting for missing packets.
Delivery, ordering, and duplicate suppression are not guaranteed by UDP.

## Client and GUI integration

Construct `UDPStreamClient(server_address, token, bind_address)` before login
so the TCP control layer can register its `local_address` port. Start its
receiver with `start()`, and call `stop()` on disconnect. Use
`send_broadcast(message)` or `send_unicast(username, message)`. Poll
`message_queue` from the GUI thread (for example with Tkinter `after()`);
its events contain `sender`, `recipient`, `message`, `sequence`, and
`msg_type`. `last_sequence` records the most recently observed value per
sender; it is not an ordering filter.

Optional `on_message` and `on_file_packet` callbacks run on separate daemon
workers, not the GUI or UDP receiver thread. Their bounded notification queues
may drop callbacks when full, while the public `message_queue` and `file_queue`
retain received items. Consume those public queues even when using callbacks;
they are unbounded and need regular draining. GUI changes must be scheduled
on the GUI thread.

## File and security integration

File message types (`0x20`–`0x25`, including `FILE_DATA` `0x23`) are distinct
from chat (`0x10` and `0x11`). The client sends a prebuilt `Packet`
with `send_packet` and hands received file packets to `file_queue` and the
optional callback. On the server, `file_handler(packet, session, address)`
runs on a separate worker with a bounded queue; full queues drop packets, so
the reliable file engine must detect loss and retransmit. The handler must
implement file routing, authorization, acknowledgements and reassembly. Use
`UDPStreamingServer.send_packet(packet, destination)` to relay file packets
from the server socket after authorizing the destination.

The packet header uses network byte order and CRC32 over the entire datagram
with its checksum field zeroed to detect accidental corruption.

For payload privacy and anti-tampering, **Member 4's AES-256-GCM encryption** is
fully integrated at the socket boundary:
- Pass `key` (derived via `common.crypto.derive_key(password)`) to `UDPStreamingServer`
  and `UDPStreamClient`.
- Chat payloads and file packets sent over the wire are encrypted and authenticated
  with AAD covering `msg_type`, `sequence`, `acknowledgement`, and `window_size`.
- `send_packet()`, `file_queue`, and callbacks operate on plaintext `Packet` instances;
  sealing and opening happen transparently at `sendto` and `recvfrom`.
- Datagrams with mismatched keys or altered payloads raise `CryptoError` (a subclass
  of `ValueError`) and are dropped safely without halting receiver threads.
