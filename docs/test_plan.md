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

## 2. Automated Test Commands

### 2.1 Protocol Wire Format Tests
```bash
python3 -m unittest tests/test_protocol.py
```
*Validates*:
- 20-byte binary header pack and unpack round-trip.
- Rejection of corrupt checksums, invalid magic bytes, and mismatched versions.
- Enforcing maximum UDP datagram bounds (`MAX_PAYLOAD_SIZE = 65487`).

### 2.2 TCP Handshake Integration Test
```bash
python3 -m unittest tests/test_tcp_handshake.py
```
*Validates*:
- Client connects to server on TCP port 8000.
- Client successfully sends `AUTH_REQ` and receives `AUTH_RESP` with valid token.
- Invalid requests or duplicate connections are rejected with proper status code.

---

## 3. Phased Roadmap (Days 2 – 6)

- **Day 2**: Multi-client concurrent authentication & UDP real-time chat streaming (`tests/test_udp_streaming.py`).
- **Day 3**: Reliable UDP file transfer with artificial packet drops and SHA-256 integrity checks (`tests/test_file_transfer.py`).
- **Day 4**: AES encryption verification & heartbeat timeout disconnect recovery (`tests/test_crypto.py`).
- **Day 5**: GUI queue polling & thread safety integration tests.
- **Day 6**: Stress and load testing with 15–20 concurrent simulated clients (`tests/simulate_clients.py`).
