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

## 3. Automated Test Commands

### 3.1 Protocol Wire Format Tests
```bash
python3 -m unittest tests/test_protocol.py
```
*Validates*:
- 20-byte binary header pack and unpack round-trip.
- Rejection of corrupt checksums, invalid magic bytes, and mismatched versions.
- Enforcing maximum UDP datagram bounds (`MAX_PAYLOAD_SIZE = 65487`).

### 3.2 TCP Handshake Integration Test
```bash
python3 -m unittest tests/test_tcp_handshake.py
```
*Validates*:
- Client connects to server on TCP port 8000.
- Client successfully sends `AUTH_REQ` and receives `AUTH_RESP` with valid token.
- Invalid requests or duplicate connections are rejected with proper status code.

---
### 3.3 UDP Protocol Wire Format Tests
```bash
python3 -m unittest tests/test_udp_protocol.py
```
*Validates*:
- Header packing, unpacking, and field bounds for streaming datagrams.
- CRC32 integrity check and rejection of invalid magic/version.

### 3.4 UDP Streaming Integration Tests
```bash
python3 -m unittest tests/test_udp_streaming.py
```
*Validates*:
- Multi-client broadcast and unicast message dispatch with sequence tracking.
- Rejection of unauthorized sender tokens and spoofed UDP endpoints.
- **Head-of-Line blocking prevention**: Verifies chat message queues remain responsive even when the file transfer worker queue is full or blocked.
- Fault tolerance against corrupted or malformed datagrams.

## 4. Phased Roadmap (Days 3 – 6)
- **Day 3**: Reliable UDP file transfer with artificial packet drops and SHA-256 integrity checks (`tests/test_file_transfer.py`).
- **Day 4**: AES encryption verification & heartbeat timeout disconnect recovery (`tests/test_crypto.py`).
- **Day 5**: GUI queue polling & thread safety integration tests.
- **Day 6**: Stress and load testing with 15–20 concurrent simulated clients (`tests/simulate_clients.py`).
