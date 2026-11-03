# Member 3: Reliable UDP File Transfer / Congestion Control

This module implements the **assignment's Step 6** over the group's 20-byte UDP packet protocol. It reuses existing `UDPStreamClient`, `UDPStreamingServer`, `Packet`, `MsgType`, and optional `AES-256-GCM` boundaries. It does not require TCP, HTTP, Flask, or WebSockets for file bytes.

## Files and ownership

| File | Responsibility |
|---|---|
| `client/reliable_file_transfer.py` | Selective Repeat sender/receiver, chunking, retries, receive-file assembly, SHA-256, progress, in-run pause/cancel/resume |
| `common/congestion_control.py` | CUBIC-inspired congestion window (slow start, cubic-shaped growth, 0.8x decrease), adaptive RTT/RTO, RTT/cwnd pacing |
| `server/file_relay.py` | Minimal integration adapter for Member 1/2's UDP server: authorized sender-to-recipient file packet routing |
| `tests/test_file_transfer.py` | Real UDP tests with deliberately dropped DATA/ACK packets, both encrypted and unencrypted, chat isolation, rejection, duplicates, cancellation and pause/resume |
| `tests/test_congestion.py` | Congestion controller unit tests |
| `examples/member3_demo.py` | Self-contained file-send demo on localhost |

## Try it immediately

From project root (Python 3.10+):

```bash
pip install -r requirements.txt
python -m unittest tests.test_congestion tests.test_file_transfer -v
python -m examples.member3_demo --loss 0.10 --secure --output ./demo_downloads
# Or send a real file
python -m examples.member3_demo --file ./example.pdf --loss 0.05 --secure --output ./demo_downloads
```

The demo starts **one actual UDP relay and two actual UDP clients** on localhost, automatically registers sessions, transfers the file, and verifies SHA-256. It is an isolated verification tool; it does **not** replace the unfinished shared login/GUI app.

## Integrate into the team's real server

Set up the relay before starting the UDP server. Use the **same real session registry** that Member 1 populates after TCP authentication; do not copy the demo's in-memory registry into the production login flow.

```python
from server.file_relay import ReliableFileRelay
from server.udp_streaming_server import UDPStreamingServer

relay = ReliableFileRelay(sessions)   # sessions from TCP login/session manager
udp_server = UDPStreamingServer(host="0.0.0.0", port=8001,
                                sessions=sessions, file_handler=relay,
                                key=shared_key)  # if AES is enabled
relay.bind(udp_server)
udp_server.start()
# On shutdown: udp_server.stop()
```

If a different file handler is already installed, delegate all `FILE_*` packets to `relay(packet, session, address)`.

## Integrate into each client / GUI

```python
from client.reliable_file_transfer import ReliableFileTransfer
from client.udp_stream_client import UDPStreamClient

udp = UDPStreamClient((server_ip, 8001), token,
                      bind_address=("0.0.0.0", 0), key=shared_key).start()

# TCP login must register this client's actual (IP, udp.local_address[1])
# on the server; otherwise server endpoint authorization will drop packets.

def on_progress(p):
    # Callback comes from a background thread: NEVER update Tkinter directly.
    gui_queue.put(("file_progress", p.direction, p.fraction, p.filename, p.status))

def on_received(result):
    gui_queue.put(("file_received", str(result.path)))

engine = ReliableFileTransfer(udp, download_dir="downloads",
                              progress_callback=on_progress,
                              received_callback=on_received).start()

# Blocking (from a worker thread, not GUI thread):
# result = engine.send_file("/path/to/file.pdf", "bob")

# Async for a GUI Send File button:
handle = engine.send_file("/path/to/file.pdf", "bob", blocking=False)
# Later: handle.wait(timeout=120), handle.pause(), handle.resume(), handle.cancel()

# On shutdown: engine.stop(); udp.stop()
```

**Important:** `ReliableFileTransfer` consumes `udp.file_queue` and automatically replies to file packets. Only one consumer should drain this queue, or ACK/data can be lost to the wrong consumer. Chat continues in `udp.message_queue`, independently.

## Protocol over existing ST-Proto header

- `FILE_OFFER` (0x20): header `sequence = transfer_id`; JSON `{token,transfer_id,recipient,name,size,total_chunks,sha256}`. `transfer_id` is a nonzero random `uint32`; server keeps globally unique active mappings.
- `FILE_ACCEPT` (0x21) / `FILE_REJECT` (0x22): JSON control messages containing the client session token; receiver sends them to server, which forwards sanitized reply to sender.
- `FILE_DATA` (0x23): header `sequence = chunk_index`, `acknowledgement = transfer_id`; payload **8-byte big-endian** `(chunk_index, total_chunks)` + at most 1,024 raw file bytes. Exactly follows the file chunk payload specification in `docs/protocol.md`.
- `FILE_ACK` (0x24): header `sequence = transfer_id`, `acknowledgement = chunk_index`, `window_size = receiver window`; payload JSON with token and transfer ID. Sender ACKs **individual** chunks, not a cumulative ACK.
- `FILE_COMPLETE` (0x25): receiver sends `{status:"OK",sha256}` only after successful reassembly and SHA-256 verification, or `{status:"ERROR"}` on failure. Sender retries `{status:"CHECK"}` until receiving confirmation.

### Reliability/flow control

1. Sender hashes file, offers name/length/count/digest; receiver accepts and opens a temporary `.part` file.
2. Sender sends at most `min(floor(cwnd), advertised_receive_window)` outstanding chunks, with pacing interval `max(0.1ms,min(50ms,SRTT/cwnd))` (1ms before RTT sample).
3. Receiver writes chunks to correct byte offset and selectively ACKs each chunk. Duplicates are ACKed but not written twice.
4. Sender retransmits **only unacknowledged** chunks whose **per-chunk** RTO expired; supports missing DATA and missing ACK, with capped backoff. CUBIC-style controller reduces `cwnd` on a loss episode.
5. Receiver verifies assembled SHA-256 and atomically renames the `.part` file. Name collisions produce `name (1).ext` instead of overwriting.
6. Sender completes **only on receiver's integrity-confirmed FILE_COMPLETE**.

Pause/resume works for an ongoing process and sender `TransferHandle`, not across program restarts. Cancel sends a REJECT to the receiver, which deletes incomplete temp data. Automatic cross-restart resume, disk quota accounting, rate-fairness across multiple transfers, and full production congestion control (RFC 9438/BBR) are not implemented.

## Integration and security boundaries

- The server trusts registered UDP endpoints from the TCP login layer and verifies session tokens on JSON controls and ACKs. A binary FILE_DATA datagram has no separate token field; its mapping relies on the UDP endpoint and active transfer ID.
- To protect payload contents and header AAD, configure the same `key` on **both** `UDPStreamClient` and `UDPStreamingServer`. That encryption uses Member 4's existing `common.crypto` functions. Shared-room keys are **not per-client authentication** or end-to-end encryption.
- The server's `FILE_*` worker is queue-isolated from chat; the file receiver runs in its own thread. This avoids a file reassembly task blocking chat dispatch, though not all real network queueing delay.
- No UDP hole punching: requires server-reachable UDP endpoints matching the TCP session registration.
- `UDPStreamingServer(file_handler=...)` must actually be created in `server_main.py`, which is still a placeholder in the original ZIP. Similarly, Member 5 must wire the GUI/file progress callbacks.

## Explain to instructor

- **Why UDP can lose data:** no built-in delivery/ordering ACK.
- **Why Selective Repeat:** retransmit only missing chunks, unlike Go-Back-N.
- **Why two windows:** receiver flow control keeps buffers bounded; congestion control limits in-flight network load.
- **How integrity is guaranteed:** CRC32 catches accidental packet corruption, AES-GCM optionally authenticates packets; end-to-end SHA-256 validates final output.
- **How HoL is mitigated:** chat has independent packet type/queue and does not wait for file chunks to arrive in order.
