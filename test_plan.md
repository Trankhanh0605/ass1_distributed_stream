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

## 3. Day 4 Milestone Verification Checklist (Security & Resilience)

Verify the core criteria for Rubric Steps 7 & 8:

1. **AES-256-GCM Cryptographic Protection**:
   - Verify that key derivation produces consistent 256-bit symmetric keys from room passwords via PBKDF2 (`100,000` iterations).
   - Verify payload confidentiality and integrity: datagram payloads on both TCP and UDP channels are fully encrypted with AES-256-GCM.
   - Verify that packets encrypted with a mismatched key or modified in transit are rejected with `CryptoError` and dropped.
2. **Associated Authenticated Data (AAD) Protection**:
   - Verify that header fields (`msg_type`, `sequence`, `acknowledgement`, `window_size`) are authenticated as AAD.
   - Any tampering with header fields in transit causes decryption to fail.
3. **Heartbeat Keepalive Monitoring**:
   - Client sends periodic `HEARTBEAT` (`0x03`) pings every 3.0s (`HEARTBEAT_INTERVAL`).
   - Server updates the session's `last_seen` timestamp and echoes back `HEARTBEAT`.
4. **Network Resilience & Silence Eviction**:
   - If the server experiences client silence exceeding 10.0s (`HEARTBEAT_TIMEOUT`), the server evicts the dead session, cleans up socket descriptors, and broadcasts an updated roster.
   - If the client detects server silence exceeding 10.0s or encounters broken pipe / connection reset, it triggers `on_disconnect()` and cleans up resources without hanging.

---

## 4. Automated Test Commands

### 4.1 Protocol Wire Format Tests
```bash
python3 -m unittest tests/test_protocol.py
```
*Validates*:
- 20-byte binary header pack and unpack round-trip.
- Rejection of corrupt checksums, invalid magic bytes, and mismatched versions.
- Enforcing maximum UDP datagram bounds (`MAX_PAYLOAD_SIZE = 65487`).

### 4.2 TCP Handshake Integration Test
```bash
python3 -m unittest tests/test_tcp_handshake.py
```
*Validates*:
- Client connects to server on TCP port 8000.
- Client successfully sends `AUTH_REQ` and receives `AUTH_RESP` with valid token.
- Invalid requests or duplicate connections are rejected with proper status code.

### 4.3 UDP Protocol Wire Format Tests
```bash
python3 -m unittest tests/test_udp_protocol.py
```
*Validates*:
- Header packing, unpacking, and field bounds for streaming datagrams.
- CRC32 integrity check and rejection of invalid magic/version.

### 4.4 UDP Streaming Integration Tests
```bash
python3 -m unittest tests/test_udp_streaming.py
```
*Validates*:
- Multi-client broadcast and unicast message dispatch with sequence tracking.
- Rejection of unauthorized sender tokens and spoofed UDP endpoints.
- **Head-of-Line blocking prevention**: Verifies chat message queues remain responsive even when the file transfer worker queue is full or blocked.
- Fault tolerance against corrupted or malformed datagrams.

### 4.5 Cryptographic & AES-256-GCM Tests
```bash
python3 -m unittest tests/test_crypto.py
```
*Validates*:
- PBKDF2 key derivation from password and rejection of invalid passwords.
- Symmetric AES-256-GCM payload encryption and decryption round-trip.
- Random 12-byte nonce generation per encryption call.
- AAD binding and failure detection when header fields are tampered with.
- Rejection of truncated ciphertexts, modified tags, or wrong keys.

### 4.6 Heartbeat & Keepalive Resilience Tests
```bash
python3 -m unittest tests/test_heartbeat.py
```
*Validates*:
- Background thread periodic emission of keepalive signals.
- Timestamp updating on incoming traffic (`notify_alive`).
- Timely triggering of `on_timeout` callback when silence exceeds threshold.
- Thread-safe shutdown and cleanup.

### 4.7 End-to-End Secure Channels Integration Tests
```bash
python3 -m unittest tests/test_secure_channels.py
```
*Validates*:
- Encrypted TCP authentication handshake and encrypted user list broadcasts.
- Silent connection drop by server when unencrypted or wrong-key clients attempt to connect.
- Encrypted UDP chat broadcast and unicast delivery with verified confidentiality.
- Rejection and silent dropping of UDP datagrams carrying mismatched keys or modified payloads.

### 4.8 Reliable File Transfer & Congestion Control Tests
```bash
python3 -m unittest tests/test_congestion.py tests/test_file_transfer.py
```
*Validates*:
- Text, binary and zero-byte files (zero-byte sends no `FILE_DATA`), with and without AES-256-GCM.
- Selective repeat under dropped `FILE_DATA` and `FILE_ACK`; chat is not blocked by a file transfer.
- Fault injection: lost `FILE_COMPLETE OK` recovered by `CHECK`; duplicate ACKs and ACKs for unsent or out-of-range chunks ignored; `OK` with a wrong SHA-256 rejected.
- Receiver rejection, cancel, pause/resume, duplicate file names, spoofed endpoints.
- Constructor rejects invalid retry counts, window and size limits.

### 4.9 Real Application Smoke Test (File Transfer)
```bash
python3 -m unittest tests/test_app_integration.py
```
*Validates*:
- `run_server.py` starts as a real process with the file relay wired into `server_main.py`.
- Clients log in through the encrypted TCP handshake and exchange files over UDP in both directions, including a zero-byte file.
- The server shuts down cleanly on SIGINT (POSIX).

---

## 5. Phased Roadmap (Remaining Milestones)
- **Day 3**: Reliable UDP file transfer with sliding window, selective repeat ACKs, and SHA-256 integrity checks (`tests/test_file_transfer.py`, `tests/test_app_integration.py`). Done.
- **Day 5**: GUI queue polling & thread safety integration tests.
- **Day 6**: Stress and load testing with 15–20 concurrent simulated clients (`tests/simulate_clients.py`) and Technical Report PDF generation.
