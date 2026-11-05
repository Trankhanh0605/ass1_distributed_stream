# Testing & Quality Assurance Plan

This document outlines the phased testing strategy across the 6-day sprint. As per the **Day 1 Milestone Checkpoint (Rubric Steps 1 & 2)**, the immediate verification focus is on protocol serialization and basic client-server handshake.

---

## 1. Day 1 Milestone Verification Checklist (8:00 PM Checkpoint)

Before proceeding to Day 2 (Concurrency, Multi-User Auth, and Chat Streaming), verify the following 4 core criteria:

1. **Start TCP Server**:
   - Run the TCP control server listening on host `0.0.0.0` and port `8000`.
   - Verify server starts without errors and reports readiness to accept connections.
2. **Connect Client**:
   - Connect client socket over loopback (`127.0.0.1`) or local network interface.
   - Verify TCP 3-way handshake succeeds and server spawns client connection worker.
3. **Receive Handshake Acknowledgment**:
   - Client sends handshake / `AUTH_REQ` packet (`MsgType=0x01`).
   - Server validates request and returns an acknowledgment / `AUTH_RESP` packet (`MsgType=0x02`, `status="OK"`).
4. **Verify 20-Byte Header & CRC32 Integrity**:
   - Confirm packed header size is strictly 20 bytes with `Magic Number = 0x5354` and `Version = 1`.
   - Confirm receiver calculates CRC32 matches transmitted checksum and decodes payload without data corruption.

---

## 2. Day 2 Milestone Verification Checklist (Concurrency, Multi-User Auth & Streaming)

Verify the 4 core criteria for Rubric Steps 3, 4, & 5:

1. **Multi-Client Concurrent Authentication (TCP)**:
   - Connect multiple clients concurrently (e.g., Alice, Bob, Carol).
   - Verify unique token provisioning and rejection of duplicate usernames.
2. **Active User Roster Broadcast (`USER_LIST_UPDATE`)**:
   - Verify that when a new peer authenticates, all connected clients receive an updated online roster over TCP.
3. **Time-Sensitive UDP Chat Streaming (Broadcast & Unicast)**:
   - Verify that broadcast chat messages (`0x10`) reach all active peers with incrementing sequence numbers.
   - Verify that private messages (`0x11`) reach only the intended recipient without leaking to other clients.
4. **Head-of-Line (HoL) Blocking Prevention & Error Isolation**:
   - Verify that a slow or blocked file handler thread does not stall real-time chat message reception.
   - Verify that malformed datagrams or unauthenticated spoofed packets are dropped without crashing the server.

---

## 3. Day 3 Milestone Verification Checklist (Reliable File Transfer & Congestion Control)

Verify the 5 core criteria for Rubric Steps 5 & 6:

1. **Arbitrary File Chunking & Reassembly**:
   - Verify slicing files of arbitrary size into 1024-byte slices with 8-byte chunk headers (`chunk_index`, `total_chunks`).
   - Verify exact reassembly into identical byte output.
2. **Sliding-Window Flow Control & Selective Repeat**:
   - Verify receiver buffers out-of-order chunks and emits Selective Repeat ACKs (`FILE_ACK 0x24`) with cumulative sequence and SACK bitmasks.
   - Verify sender retransmits *only* dropped or timed-out chunks without Go-Back-N penalties.
3. **CUBIC Congestion Control & Rate Pacing**:
   - Verify congestion window ($cwnd$) growth during slow start and CUBIC concave/convex scaling during congestion avoidance.
   - Verify multiplicative window reduction ($\beta = 0.2$) and pacing rate adjustment upon packet loss detection.
4. **Zero-Byte File Integrity Guarantee**:
   - Sender computes SHA-256 digest at `FILE_OFFER` (`0x20`).
   - Receiver re-computes SHA-256 after full reassembly and verifies exact match before saving to disk.
5. **No Head-of-Line Blocking Between Files and Chat**:
   - Verify that streaming a heavy file transfer over UDP does not delay or block real-time chat messages.

---

## 4. Day 4 Milestone Verification Checklist (Security Layer & Resilience)

Verify the 4 core criteria for Rubric Steps 7 & 8:

1. **AES-256-GCM Cryptographic Protection**:
   - Verify PBKDF2-HMAC-SHA256 key derivation (`100,000` iterations) deterministically derives 256-bit symmetric keys from room passwords.
   - Verify that all TCP control payloads and UDP streaming/file datagrams are encrypted with fresh random 12-byte nonces.
2. **Associated Authenticated Data (AAD) Anti-Tampering**:
   - Verify that header fields (`msg_type`, `sequence`, `acknowledgement`, `window_size`) are authenticated as AAD.
   - Any tampering with header bytes in transit raises `CryptoError` and drops the packet.
3. **Heartbeat Keepalive & Resilience**:
   - Verify `HeartbeatMonitor` emits keepalive pings (`0x03`) every 3.0s (`HEARTBEAT_INTERVAL`).
   - Verify server echoes heartbeats and resets client inactivity timers.
4. **Silence Eviction & Broken Connection Recovery**:
   - Verify server evicts dead clients after 10.0s of silence (`HEARTBEAT_TIMEOUT`), cleans up sockets, and broadcasts updated roster.
   - Verify client triggers `on_disconnect()` cleanly when server becomes unreachable.

---

## 5. Day 5 Milestone Verification Checklist (GUI & Client Core Orchestration)

Verify the core criteria for Rubric Step 9:

1. **Thread-Safe Tkinter GUI Integration**:
   - GUI never performs blocking socket I/O on the main thread; network operations run on dedicated daemon threads.
   - Periodic queue polling via `root.after(50, ...)` safely schedules GUI widget updates.
2. **Active User Roster UI**:
   - Dynamic online roster tree shows connected peers, updating immediately upon user join/leave.
3. **Global & Private Chat Notebooks**:
   - Broadcast messages display in the Global Chat tab.
   - Double-clicking a user opens an isolated private DM tab without leaking to global chat.
4. **Interactive File Transfer Progress**:
   - File picker dialog selects files; real-time `ttk.Progressbar` displays transfer completion percentage and throughput.

---

## 6. Day 6 Milestone Verification Checklist (Load Testing & Deliverables)

Verify the core criteria for Rubric Step 10:

1. **High Concurrency Load Simulation**:
   - Run `tests/simulate_clients.py` with 15–20 concurrent simulated clients.
   - Verify all clients authenticate, exchange concurrent chat messages, and transfer files without deadlocks or server crashes.
2. **Clean Project Structure & Zero High-Level Framework Compliance**:
   - Confirm 100% adherence to raw socket rules (`socket.AF_INET`, `SOCK_STREAM`, `SOCK_DGRAM`; no Flask, WebSockets, or high-level wrappers).

---

## 7. Complete Automated Test Suite (All 11 Modules)

The project includes 107 unit and integration tests across 11 modules:

### 7.1 Protocol Wire Format Tests
```bash
python3 -m unittest tests/test_protocol.py
```
*Validates*: 20-byte binary header pack/unpack, CRC32 verification, field bounds, and datagram limits.

### 7.2 TCP Handshake & Authentication Tests
```bash
python3 -m unittest tests/test_tcp_handshake.py
```
*Validates*: TCP connection establishment, `AUTH_REQ` / `AUTH_RESP` exchange, duplicate username rejection, and roster broadcast.

### 7.3 UDP Streaming Protocol Tests
```bash
python3 -m unittest tests/test_udp_protocol.py
```
*Validates*: UDP streaming datagram header serialization, sequence numbers, and max payload limits.

### 7.4 UDP Chat Streaming Integration Tests
```bash
python3 -m unittest tests/test_udp_streaming.py
```
*Validates*: Multi-client broadcast/unicast dispatch, sequence tracking, spoofed endpoint rejection, and file handler isolation.

### 7.5 AES-256-GCM & PBKDF2 Cryptographic Tests
```bash
python3 -m unittest tests/test_crypto.py
```
*Validates*: Key derivation, random 12B nonces, encryption/decryption round-trip, AAD header binding, and tampering rejection.

### 7.6 Heartbeat & Resilience Tests
```bash
python3 -m unittest tests/test_heartbeat.py
```
*Validates*: Background keepalive emission, silence timeout triggers, and graceful disconnect handlers.

### 7.7 End-to-End Secure Channels Tests
```bash
python3 -m unittest tests/test_secure_channels.py
```
*Validates*: Encrypted TCP authentication and roster updates, encrypted UDP chat/files, and silent dropping of wrong-key packets.

### 7.8 Reliable UDP File Transfer Tests
```bash
python3 -m unittest tests/test_file_transfer.py
```
*Validates*: Chunking, sliding window transmission, Selective Repeat ACKs under simulated loss, and SHA-256 verification.

### 7.9 CUBIC Congestion Control Tests
```bash
python3 -m unittest tests/test_congestion.py
```
*Validates*: CUBIC concave/convex window scaling, slow-start threshold backoff, and rate pacing calculations.

### 7.10 File and Chat Routing Isolation Tests
```bash
python3 -m unittest tests/test_file_chat_routing.py
```
*Validates*: Simultaneous file streaming and real-time chat routing, verifying chat messages arrive with sub-second latency.

### 7.11 Client Core Orchestration Tests
```bash
python3 -m unittest tests/test_client_core.py
```
*Validates*: Full client backend lifecycle, TCP/UDP worker coordination, event queue polling, and callback dispatch.

### 7.12 Concurrency Load Simulation Test
```bash
python3 tests/simulate_clients.py --clients 15
```
*Validates*: Concurrent stress testing with 15 active automated clients performing handshakes, chat, and file operations.

### 7.13 Full Regression Test Suite Execution
To run all 107 tests across the entire project in a single command:
```bash
python3 -m unittest discover tests
```

---

## 8. Milestone Delivery & Verification Summary

| Rubric Milestone | Core Capabilities | Test Verification | Status |
| :--- | :--- | :--- | :--- |
| **Milestone 1 & 2** | 20-byte binary header, raw TCP connection, CRC32 checksum | `tests/test_protocol.py`, `tests/test_tcp_handshake.py` | **Completed & Verified** |
| **Milestone 3 & 4** | Concurrent TCP authentication, token provisioning, user list broadcast | `tests/test_tcp_handshake.py` | **Completed & Verified** |
| **Milestone 5** | Low-latency UDP chat streaming (broadcast & unicast), HoL prevention | `tests/test_udp_streaming.py` | **Completed & Verified** |
| **Milestone 6** | Reliable UDP file transfer, sliding window, selective repeat, SHA-256 | `tests/test_file_transfer.py`, `tests/test_file_chat_routing.py` | **Completed & Verified** |
| **Milestone 7** | CUBIC congestion control ($cwnd$, $ssthresh$, pacing) | `tests/test_congestion.py` | **Completed & Verified** |
| **Milestone 8** | Network resilience, heartbeat keepalive (3s), timeout eviction (10s) | `tests/test_heartbeat.py` | **Completed & Verified** |
| **Milestone 9** | AES-256-GCM symmetric encryption, PBKDF2 key derivation, AAD | `tests/test_crypto.py`, `tests/test_secure_channels.py` | **Completed & Verified** |
| **Milestone 10** | Tkinter Desktop GUI, non-blocking queue polling, progress bars | `tests/test_client_core.py`, `gui/app_gui.py` | **Completed & Verified** |
| **Milestone 11** | 15-client concurrency load testing & stress validation | `tests/simulate_clients.py` | **Completed & Verified** |
