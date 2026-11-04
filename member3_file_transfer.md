# Member 3: Reliable UDP File Transfer / Congestion Control

This module implements the **assignment's Step 6** over the group's 20-byte UDP packet protocol. It reuses existing `UDPStreamClient`, `UDPStreamingServer`, `Packet`, `MsgType`, and optional `AES-256-GCM` boundaries. It does not require TCP, HTTP, Flask, or WebSockets for file bytes.

## Files and ownership

| File | Responsibility |
|---|---|
| `client/reliable_file_transfer.py` | Selective Repeat sender/receiver, chunking, retries, receive-file assembly, SHA-256, progress, in-run pause/cancel/resume |
| `common/congestion_control.py` | CUBIC-inspired congestion window (slow start, cubic-shaped growth, 0.8x decrease), adaptive RTT/RTO, RTT/cwnd pacing |
| `server/file_relay.py` | Minimal integration adapter for Member 1/2's UDP server: authorized sender-to-recipient file packet routing |
| `tests/test_file_transfer.py` | Real UDP tests with deliberately dropped DATA/ACK packets, both encrypted and unencrypted, chat isolation, rejection, duplicates, cancellation and pause/resume; fault injection (lost `FILE_COMPLETE OK`, duplicate ACKs, ACKs for unsent chunks, forged digest); constructor validation |
| `tests/test_app_integration.py` | Smoke test of the real app path: starts `run_server.py` as a process, logs in via TCP, transfers files over UDP through the relay wired in `server_main.py` |
| `tests/test_congestion.py` | Congestion controller unit tests |
| `examples/member3_demo.py` | Self-contained file-send demo on localhost |

## Try it immediately

From project root (Python 3.10+):

```bash
pip install -r requirements.txt
python -m unittest tests.test_congestion tests.test_file_transfer tests.test_app_integration -v
python -m examples.member3_demo --loss 0.10 --secure --output ./demo_downloads
# Or send a real file
python -m examples.member3_demo --file ./example.pdf --loss 0.05 --secure --output ./demo_downloads
```

The demo starts **one actual UDP relay and two actual UDP clients** on localhost, automatically registers sessions, transfers the file, and verifies SHA-256. It is an isolated verification tool. The real server path is covered by `tests/test_app_integration.py`.

## Server integration (done in `server/server_main.py`)

`python run_server.py --password ...` now creates the relay with the **same `SessionManager`** that the TCP control server fills at login, passes it to `UDPStreamingServer(file_handler=...)` and binds it, so no extra setup is needed:

```python
file_relay = ReliableFileRelay(session_manager)
udp_server = UDPStreamingServer(host=args.host, port=args.udp_port,
                                sessions=session_manager,
                                file_handler=file_relay, key=key)
file_relay.bind(udp_server)
```

At startup the server prints `[SERVER] Reliable file relay enabled on the UDP streaming port`.

If a different file handler is already installed, delegate all `FILE_*` packets to `relay(packet, session, address)`.

## Integrate into each client / GUI

```python
from client.reliable_file_transfer import ReliableFileTransfer
from client.udp_stream_client import UDPStreamClient

from client.tcp_control_client import TCPControlClient

# 1. Bind UDP first: login must send the real UDP port. UDPStreamClient needs
#    a token in its constructor, so start with a placeholder...
udp = UDPStreamClient((server_ip, 8001), "pending-login",
                      bind_address=("0.0.0.0", 0), key=shared_key)
tcp = TCPControlClient(server_ip, 8000, key=shared_key).connect()
# 2. ...then replace it with the token issued by the server, before start().
udp.token = tcp.authenticate(username, udp.local_address[1])
udp.start()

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

### Edge cases and fault handling

- **Zero-byte files:** the offer carries `size=0, total_chunks=0`. The receiver creates an empty file, verifies the SHA-256 of empty content and confirms with `FILE_COMPLETE OK` at once. No `FILE_DATA` is sent; the relay only rejects `FILE_DATA` for such a transfer.
- **Lost `FILE_COMPLETE OK`:** the sender keeps sending `CHECK` (up to `completion_retries`); the receiver answers each `CHECK` again without saving the file twice.
- **Duplicate ACK / ACK for a chunk never sent:** ignored, because only an index that is currently in flight is accepted. They do not advance progress or free window slots.
- **`OK` with the wrong digest:** not accepted as completion.
- **Configuration:** `max_retries`, `offer_retries` and `completion_retries` must be integers `>= 1`, `recv_window` in `[1, 65535]`, `max_file_size >= 0`; otherwise the constructor raises `ValueError`.

Pause/resume works for an ongoing process and sender `TransferHandle`, not across program restarts. Cancel sends a REJECT to the receiver, which deletes incomplete temp data. Automatic cross-restart resume, disk quota accounting, rate-fairness across multiple transfers, and full production congestion control (RFC 9438/BBR) are not implemented.

## Integration and security boundaries

- The server trusts registered UDP endpoints from the TCP login layer and verifies session tokens on JSON controls and ACKs. A binary FILE_DATA datagram has no separate token field; its mapping relies on the UDP endpoint and active transfer ID.
- To protect payload contents and header AAD, configure the same `key` on **both** `UDPStreamClient` and `UDPStreamingServer`. That encryption uses Member 4's existing `common.crypto` functions. Shared-room keys are **not per-client authentication** or end-to-end encryption.
- The server's `FILE_*` worker is queue-isolated from chat; the file receiver runs in its own thread. This avoids a file reassembly task blocking chat dispatch, though not all real network queueing delay.
- No UDP hole punching: requires server-reachable UDP endpoints matching the TCP session registration.
- Server side is wired into `server_main.py` and covered by `tests/test_app_integration.py`. Client side: `client/client_core.py`, `run_client.py` and the GUI are still empty on `main` (Member 5). The login order and the code in "Integrate into each client / GUI" above are exactly what the smoke test runs, so Member 5 can copy it.

## Explain to instructor

- **Why UDP can lose data:** no built-in delivery/ordering ACK.
- **Why Selective Repeat:** retransmit only missing chunks, unlike Go-Back-N.
- **Why two windows:** receiver flow control keeps buffers bounded; congestion control limits in-flight network load.
- **How integrity is guaranteed:** CRC32 catches accidental packet corruption, AES-GCM optionally authenticates packets; end-to-end SHA-256 validates final output.
- **How HoL is mitigated:** chat has independent packet type/queue and does not wait for file chunks to arrive in order.
