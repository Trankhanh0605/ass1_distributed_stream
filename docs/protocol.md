# Custom Application-Layer Protocol Specification (ST-Proto)

## 1. Overview & Architectural Principles

The **ST-Proto** (Streaming Protocol) is an application-layer protocol designed to support real-time chat, state synchronization, and reliable chunked file transfers without high-level networking libraries. 

To satisfy the dual requirements of connection resilience and low-latency streaming without **Head-of-Line (HoL) blocking**:
- **TCP Control Channel (Default Port 8000)**: Used for connection establishment, user authentication (`AUTH_REQ` / `AUTH_RESP`), active peer discovery (`USER_LIST_UPDATE`), and heartbeat monitoring (`HEARTBEAT`).
- **UDP Streaming Channel (Default Port 8001)**: Used for time-sensitive broadcast/unicast chat messages and chunked reliable file transfers.

All UDP transmissions use a fixed **20-byte binary header** in Network Byte Order (Big-Endian `!`).

---

## 2. Binary Header Format (20 Bytes)

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       Magic Number (0x5354)   |  Ver (0x01)   |  Msg Type     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        Sequence Number                        |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                     Acknowledgment Number                     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|          Window Size          |          Payload Length       |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        CRC32 Checksum                         |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                     Variable Length Payload                   |
|                              ...                              |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

### 2.1 Header Fields Specification

`struct.Struct("!HBBIIHHI")`

| Byte Offset | Field Name | Type | Size | Default | Description |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `0 - 1` | **Magic Number** | `uint16` (`H`) | 2 B | `0x5354` (`"ST"`) | Identifies legitimate protocol datagrams; drops rogue packets. |
| `2` | **Version** | `uint8` (`B`) | 1 B | `0x01` | Protocol major version. Reject packets where `version != 1`. |
| `3` | **Msg Type** | `uint8` (`B`) | 1 B | `Enum` | Command / packet category (see Section 3). |
| `4 - 7` | **Sequence Number** | `uint32` (`I`) | 4 B | `0` | Monotonically increasing counter per sender. Wraps at $2^{32}-1$. |
| `8 - 11` | **Ack Number** | `uint32` (`I`) | 4 B | `0` | Cumulative or selective acknowledgement reference sequence. |
| `12 - 13` | **Window Size** | `uint16` (`H`) | 2 B | `0` | Flow control receiving window (number of chunks allowed in flight). |
| `14 - 15` | **Payload Length** | `uint16` (`H`) | 2 B | `0` | Length of payload in bytes ($0 \le N \le 65487$). |
| `16 - 19` | **CRC32 Checksum** | `uint32` (`I`) | 4 B | `0` | CRC32 digest over header and payload with checksum field zeroed. |

- **Header Size**: Exactly **20 bytes**.
- **Max Datagram Size**: `65,507` bytes (Maximum IPv4 UDP payload).
- **Max Payload Size**: `65,507 - 20 = 65,487` bytes.

---

## 3. Message Type Catalog (`MsgType`)

All message types are defined as 1-byte integers:

| Hex Value | Name | Layer / Transport | Description |
| :--- | :--- | :--- | :--- |
| `0x01` | `AUTH_REQ` | TCP Control | Client requests login authentication with username and bound UDP port. |
| `0x02` | `AUTH_RESP` | TCP Control | Server approves/denies authentication and issues session token. |
| `0x03` | `HEARTBEAT` | TCP / UDP | Periodic keepalive signal (every 3 seconds). Eviction at 10s timeout. |
| `0x04` | `USER_LIST_UPDATE` | TCP Control | Server pushes current list of active online users to all clients. |
| `0x10` | `CHAT_BROADCAST` | UDP Streaming | Public message delivered to all online peers. |
| `0x11` | `CHAT_UNICAST` | UDP Streaming | Private direct message routed to a specific user. |
| `0x20` | `FILE_OFFER` | UDP Reliable | Sender proposes file metadata (name, size, total chunks, SHA-256). |
| `0x21` | `FILE_ACCEPT` | UDP Reliable | Receiver accepts file transfer and allocates buffer. |
| `0x22` | `FILE_REJECT` | UDP Reliable | Receiver rejects file transfer. |
| `0x23` | `FILE_DATA` | UDP Reliable | Chunk payload containing chunk index and raw file bytes. |
| `0x24` | `FILE_ACK` | UDP Reliable | Selective ACK acknowledging received chunks. |
| `0x25` | `FILE_COMPLETE` | UDP Reliable | Final transfer completion and SHA-256 integrity verification. |
| `0xFF` | `DISCONNECT` | TCP Control | Graceful connection termination and session cleanup. |

---

## 4. Integrity Verification (CRC32 Checksum)

To protect against corruption across UDP links:
1. **At Sender (`pack_packet`)**:
   - The 20-byte header is packed with bytes `16..19` set to `0x00000000`.
   - Compute `checksum = zlib.crc32(header_with_zero_checksum + payload) & 0xFFFFFFFF`.
   - Insert `checksum` into bytes `16..19`.
2. **At Receiver (`unpack_packet`)**:
   - Extract `checksum` from bytes `16..19`.
   - Re-compute `calculated = zlib.crc32(datagram[:16] + b"\0\0\0\0" + datagram[20:]) & 0xFFFFFFFF`.
   - If `checksum != calculated`, drop datagram immediately with `ValueError("checksum mismatch")`.

---

## 5. Cryptographic Security Layer (AES-256-GCM & PBKDF2)

To satisfy **Rubric Step 8 (Security Layer)**, ST-Proto incorporates symmetric payload protection using **AES-256-GCM** (Authenticated Encryption with Associated Data).

### 5.1 Key Derivation
All peers and the server share a common room password. The 256-bit AES key is derived deterministically using **PBKDF2-HMAC-SHA256**:
- **Salt**: 16-byte application salt (`APP_SALT = hashlib.sha256(b"ST-Proto").digest()[:16]`).
- **Iterations**: `100,000` rounds.
- **Derived Key Length**: 32 bytes (`AES_KEY_SIZE = 32`).

### 5.2 Encrypted Payload Format
When encryption is enabled, `seal_packet()` replaces the plaintext payload with an authenticated ciphertext blob:
```
+--------------------+-----------------------------------------------+--------------------+
|   Nonce (12 B)     |          Ciphertext (Variable Length)         |   GCM Tag (16 B)   |
+--------------------+-----------------------------------------------+--------------------+
```
- **Nonce**: 12 cryptographically random bytes generated via `os.urandom(12)` per packet.
- **Tag**: 16-byte Poly1305 / GCM authentication tag verifying ciphertext and AAD integrity.
- **Total Overhead**: Exactly **28 bytes** added to the plaintext payload length.

### 5.3 Associated Authenticated Data (AAD) Protection
To prevent packet injection or tampering with unencrypted header fields, `_packet_aad()` binds 11 critical header bytes into the AES-GCM authentication calculation:
- `msg_type` (`uint8` - 1 B)
- `sequence` (`uint32` - 4 B)
- `acknowledgement` (`uint32` - 4 B)
- `window_size` (`uint16` - 2 B)
- Packed format: `struct.pack("!BIIH", ...)` (11 bytes total).

Any tampering with message types, sequence numbers, or window sizes in transit causes AES-GCM tag verification to fail, raising `CryptoError` and silently discarding the packet.

### 5.4 Order of Operations
- **Transmission Pipeline**:
  $$\text{Plaintext Payload} \xrightarrow[\text{bind AAD}]{\text{seal\_packet()}} \text{Encrypted Payload} \xrightarrow[\text{compute CRC32}]{\text{pack\_packet()}} \text{Wire Datagram}$$
- **Reception Pipeline**:
  $$\text{Wire Datagram} \xrightarrow[\text{verify CRC32}]{\text{unpack\_packet()}} \text{Encrypted Packet} \xrightarrow[\text{verify Tag + AAD}]{\text{open\_packet()}} \text{Plaintext Packet}$$

---

## 6. Payload Schemas

### 6.1 Chat Messages (`0x10`, `0x11`)
Payload is a UTF-8 encoded JSON object:
```json
{
  "token": "session-auth-token",
  "sender": "Alice",
  "recipient": "Bob",          // Only present in CHAT_UNICAST (0x11)
  "message": "Hello world!"
}
```

### 6.2 Authentication (`0x01`, `0x02`)
- **`AUTH_REQ` (`0x01`) Payload**:
  ```json
  {
    "username": "Alice",
    "udp_port": 54321
  }
  ```
- **`AUTH_RESP` (`0x02`) Payload**:
  ```json
  {
    "status": "OK",             // "OK" or "ERROR"
    "token": "uuid4-token",
    "message": "Authentication successful"
  }
  ```

### 6.3 Active Peer Roster (`0x04`)
- **`USER_LIST_UPDATE` (`0x04`) Payload**:
  ```json
  {
    "users": [
      {"username": "Alice", "ip": "192.168.1.10", "status": "online"},
      {"username": "Bob", "ip": "192.168.1.11", "status": "online"}
    ]
  }
  ```

### 6.4 File Transfer Chunking (`0x23` `FILE_DATA`)
Payload format defined for Member 3's reliable transfer engine:
```
+--------------------+--------------------+----------------------------+
| Chunk Index (4 B)  | Total Chunks (4 B) | Data Slice (up to 1024 B)  |
|      uint32        |      uint32        |            bytes           |
+--------------------+--------------------+----------------------------+
```

---

## 7. Connection State Machine

```mermaid
stateDiagram-v2
    [*] --> Disconnected

    Disconnected --> Connecting: TCP Connect
    Connecting --> Authenticating: Send AUTH_REQ (0x01)
    
    Authenticating --> Online: Recv AUTH_RESP (0x02) [status="OK"]
    Authenticating --> Disconnected: Recv AUTH_RESP [status="ERROR"] / Timeout

    state Online {
        [*] --> Idle
        Idle --> StreamingChat: Send/Recv CHAT (0x10 / 0x11)
        StreamingChat --> Idle
        
        Idle --> FileTransfer: FILE_OFFER (0x20) / FILE_DATA (0x23)
        FileTransfer --> Idle: FILE_COMPLETE (0x25)
        
        Idle --> Heartbeat: Periodic Ping (0x03)
        Heartbeat --> Idle: Server Ack / Reset Timer
    }

    Online --> Disconnected: DISCONNECT (0xFF) / Socket Error / Timeout (>10s)
