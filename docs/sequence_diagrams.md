# Protocol Sequence Diagrams

This document illustrates the message exchange lifecycles across the application-layer protocol. As per the **Day 1 Milestone (Rubric Step 2: Basic Client-Server Handshake & Step 3: Authentication)**, the initial connection and authentication sequence is specified below.

---

## 1. Day 1: Connection & Authentication Handshake (TCP Control Channel)

The connection handshake establishes the client's identity, binds their dynamic UDP streaming port, and provisions an authenticated session token.

```mermaid
sequenceDiagram
    autonumber
    actor User as User / GUI
    participant Client as Client Core<br/>(TCP Worker)
    participant Server as Server<br/>(TCP Control)
    participant SessionMgr as Session Manager<br/>(State Registry)
    participant OtherClients as Active Clients<br/>(Online Roster)

    User->>Client: Start client (username="Alice", server="127.0.0.1:8000")
    Note over Client: Client binds local UDP socket<br/>(e.g., 0.0.0.0:54321)

    Client->>Server: 1. TCP Connect (SYN / SYN-ACK / ACK)
    Note over Server: TCP Connection Accepted

    Client->>Server: 2. Send AUTH_REQ (MsgType=0x01)<br/>Payload: {"username": "Alice", "udp_port": 54321}
    
    Server->>SessionMgr: 3. Check username availability
    alt Username is available
        SessionMgr-->>Server: Approved, generate token (UUID4)
        Server->>SessionMgr: Register (Alice, IP=127.0.0.1, TCP=49152, UDP=54321, token)
        
        Server->>Client: 4. Send AUTH_RESP (MsgType=0x02)<br/>Payload: {"status": "OK", "token": "sess-token-123"}
        
        Client->>Client: 5. Store session token & activate UDP listener
        Client-->>User: 6. Handshake Success (Enter Main Chat UI)

        Server->>OtherClients: 7. Broadcast USER_LIST_UPDATE (MsgType=0x04)<br/>Payload: {"users": [{"username": "Alice", "status": "online"}, ...]}
        OtherClients-->>OtherClients: Update UI Active User List
    else Username is already taken / invalid
        SessionMgr-->>Server: Rejected (Duplicate username)
        Server->>Client: 4. Send AUTH_RESP (MsgType=0x02)<br/>Payload: {"status": "ERROR", "message": "Username taken"}
        Server->>Client: Close TCP connection
        Client-->>User: Show login error dialog
    end
```

### Handshake Sequence Steps Explanation

1. **TCP Connection**: Client initiates standard TCP stream connection to `SERVER_HOST:DEFAULT_TCP_PORT` (Port `8000`).
2. **Authentication Request (`AUTH_REQ` - `0x01`)**:
   - Client sends packet with its requested `username` and its locally bound `udp_port`.
   - Informs the server which UDP endpoint should receive streaming chat messages and file transfers.
3. **Session Verification**:
   - `SessionManager` verifies the username is alphanumeric, non-empty, and currently unused.
4. **Authentication Response (`AUTH_RESP` - `0x02`)**:
   - If approved: returns `status: "OK"` and a cryptographically random session `token`.
   - If rejected: returns `status: "ERROR"` with a reason string, followed by graceful TCP closure.
5. **Session Activation**:
   - Client stores `token` to authenticate subsequent UDP datagrams (`CHAT_BROADCAST`, `CHAT_UNICAST`, `FILE_OFFER`).
6. **Active Peer Discovery (`USER_LIST_UPDATE` - `0x04`)**:
   - Server pushes the updated online user roster to all active clients over their persistent TCP control channels.

---

## 2. Day 2: Time-Sensitive UDP Chat Streaming (Broadcast & Unicast)

UDP chat streaming bypasses the TCP connection to eliminate Head-of-Line (HoL) blocking. Datagrams are validated using the session token provisioned during handshake and routed immediately.

```mermaid
sequenceDiagram
    autonumber
    actor Alice as Alice (Client A)
    participant Server as UDP Streaming Server<br/>(Port 8001)
    participant SessionMgr as Session Manager
    actor Bob as Bob (Client B)
    actor Carol as Carol (Client C)

    %% Broadcast Scenario
    rect rgb(240, 248, 255)
    Note over Alice, Carol: 1. Broadcast Chat (CHAT_BROADCAST - 0x10)
    Alice->>Server: UDP Datagram: Packet(type=0x10, seq=1)<br/>Payload: {"token": "token-alice", "message": "Hello everyone!"}
    
    Server->>SessionMgr: Validate token & match source address (Alice IP:UDP_Port)
    SessionMgr-->>Server: Valid (Alice)
    
    Server->>Server: Repackage payload:<br/>{"sender": "Alice", "recipient": null, "message": "Hello everyone!"}
    
    par Forward to all active peers except sender
        Server->>Bob: UDP Datagram: Packet(type=0x10, seq=1, sender="Alice")
        Server->>Carol: UDP Datagram: Packet(type=0x10, seq=1, sender="Alice")
    end
    Note over Bob, Carol: Messages displayed immediately in Global Chat
    end

    %% Unicast Scenario
    rect rgb(255, 250, 240)
    Note over Alice, Bob: 2. Private Direct Message (CHAT_UNICAST - 0x11)
    Alice->>Server: UDP Datagram: Packet(type=0x11, seq=2)<br/>Payload: {"token": "token-alice", "recipient": "Bob", "message": "Hi Bob"}
    
    Server->>SessionMgr: Validate token & match source address (Alice IP:UDP_Port)
    SessionMgr-->>Server: Valid (Alice)
    
    Server->>SessionMgr: Lookup recipient UDP address ("Bob")
    SessionMgr-->>Server: Found: Bob (IP: 127.0.0.1, UDP: 54322)
    
    Server->>Server: Repackage payload:<br/>{"sender": "Alice", "recipient": "Bob", "message": "Hi Bob"}
    
    Server->>Bob: UDP Datagram: Packet(type=0x11, seq=2, sender="Alice", recipient="Bob")
    Note over Bob: Message routed to Alice's private DM tab
    Note over Carol: Carol receives nothing (isolated unicast)
    end
```

### Chat Streaming Steps Explanation
1. **Client Emission**:
   - The sender wraps the message into a JSON payload with its `token` and an incrementing 32-bit `sequence` number.
   - For unicast messages, `recipient` is specified; for broadcast, `recipient` is omitted.
2. **Server Validation & Spoof Prevention**:
   - The server inspects `body["token"]`.
   - The server verifies that the incoming datagram's source `(IP, port)` strictly matches `sender.udp_address` registered in `SessionManager`. Any spoofed or unauthenticated datagram is dropped.
3. **Payload Sanitization & Forwarding**:
   - The server replaces the secret `token` with `sender: "Alice"` so tokens are never leaked to peers.
   - For `CHAT_BROADCAST`: server iterates through active sessions and transmits to all registered UDP addresses except the sender.
   - For `CHAT_UNICAST`: server resolves only the destination client's UDP endpoint and forwards the datagram directly.

---

## 3. Day 3: Reliable UDP File Transfer & Selective Repeat (Milestone 6)

To transfer files of arbitrary size over lossy UDP without Head-of-Line blocking, the engine implements chunked slicing (1024 B), sliding-window flow control with CUBIC congestion adjustment, and Selective Repeat ACKs.

```mermaid
sequenceDiagram
    autonumber
    actor Alice as Alice (Sender)
    participant Relay as UDP Server / Relay<br/>(Port 8001)
    actor Bob as Bob (Receiver)

    %% 1. Handshake Phase
    rect rgb(245, 245, 255)
    Note over Alice, Bob: Phase 1: Transfer Offer & Negotiation
    Alice->>Relay: FILE_OFFER (0x20)<br/>Payload: {"file_id": "f1", "filename": "doc.pdf", "file_size": 20480, "total_chunks": 20, "sha256": "abc...", "recipient": "Bob"}
    Relay->>Bob: Forward FILE_OFFER (0x20)
    Note over Bob: Prompt user / Auto-accept & allocate buffer
    Bob->>Relay: FILE_ACCEPT (0x21)<br/>Payload: {"file_id": "f1", "status": "accepted"}
    Relay->>Alice: Forward FILE_ACCEPT (0x21)
    end

    %% 2. Sliding Window & Selective Repeat
    rect rgb(255, 250, 245)
    Note over Alice, Bob: Phase 2: Sliding-Window Chunk Streaming (CUBIC cwnd)
    par Transmit window of chunks
        Alice->>Relay: FILE_DATA (0x23) [Chunk 0, seq=100]
        Alice->>Relay: FILE_DATA (0x23) [Chunk 1, seq=101]
        Alice->>Relay: FILE_DATA (0x23) [Chunk 2, seq=102]
    end
    Relay->>Bob: Forward Chunk 0
    Note over Relay, Bob: Chunk 1 dropped by simulated network loss
    Relay->>Bob: Forward Chunk 2

    Note over Bob: Chunks 0 and 2 received out-of-order, buffer Chunk 2
    Bob->>Relay: FILE_ACK (0x24)<br/>ack=0 (cumulative), SACK bitmask indicates Chunk 2 received
    Relay->>Alice: Forward FILE_ACK (0x24)

    Note over Alice: RTO timer expires for Chunk 1<br/>CUBIC scales cwnd & retransmits only missing chunk
    Alice->>Relay: FILE_DATA (0x23) [Chunk 1, seq=103]
    Relay->>Bob: Forward Chunk 1
    Bob->>Relay: FILE_ACK (0x24) [ack=2 (cumulative)]
    Relay->>Alice: Forward FILE_ACK (0x24)
    end

    %% 3. Completion Phase
    rect rgb(240, 255, 240)
    Note over Alice, Bob: Phase 3: Integrity Check & Completion
    Alice->>Relay: FILE_DATA ... (remaining chunks until complete)
    Relay->>Bob: Forward remaining chunks
    Note over Bob: All 20 chunks received, reassemble file buffer
    Note over Bob: Compute SHA-256 and verify match with offer hash
    Bob->>Relay: FILE_COMPLETE (0x25)<br/>Payload: {"file_id": "f1", "sha256_verified": true}
    Relay->>Alice: Forward FILE_COMPLETE (0x25)
    Note over Alice, Bob: Progress bars reach 100%, file written to disk
    end
```

### Reliable File Transfer Steps Explanation
1. **Offer & Negotiation (`0x20` / `0x21`)**:
   - The sender extracts metadata and computes the SHA-256 digest of the entire file.
   - The receiver validates the offer and allocates an in-memory or temporary disk chunk buffer.
2. **Chunk Transmission (`0x23`)**:
   - Each data packet carries an 8-byte chunk descriptor: `chunk_index` (`uint32`) and `total_chunks` (`uint32`), followed by up to 1024 bytes of file slice.
   - Transmission rate is paced by the CUBIC congestion controller (`common/congestion_control.py`).
3. **Selective ACKs (`0x24`)**:
   - Receiver sends cumulative ACKs alongside selective acknowledgment bitmasks.
   - The sender retransmits *only* dropped chunks, avoiding Go-Back-N retransmission penalties.
4. **Integrity Verification (`0x25`)**:
   - The receiver guarantees 0-byte corruption by verifying the reassembled file's SHA-256 hash before saving.

---

## 4. Day 4: Heartbeat Keepalive & Dead Peer Eviction (Milestone 7)

To satisfy **Rubric Step 7 (Connection Resilience)**, clients run a background `HeartbeatMonitor` that emits periodic keepalive signals, allowing the server to detect dead sessions and allowing clients to detect server drops.

```mermaid
sequenceDiagram
    autonumber
    actor Alice as Alice (Client)
    participant Monitor as HeartbeatMonitor<br/>(Background Thread)
    participant Server as TCP Control Server
    participant SessionMgr as Session Manager
    actor Bob as Bob (Remaining Client)

    Note over Alice, Server: Normal Keepalive Exchange (Every 3.0s)
    loop Every HEARTBEAT_INTERVAL (3.0s)
        Monitor->>Server: Send HEARTBEAT (MsgType=0x03)
        Server->>SessionMgr: update_last_seen(alice_token)
        Server->>Alice: Echo HEARTBEAT (MsgType=0x03)
        Alice->>Monitor: notify_alive() [Reset silence timer]
    end

    Note over Alice, Bob: Abrupt Client Disconnect / Network Drop
    Alice-xServer: Network severed / Client process crashes
    Note over Server: Server socket timeout or silence exceeds HEARTBEAT_TIMEOUT (10.0s)
    Server->>Server: Detect dead client connection
    Server->>SessionMgr: remove("Alice")
    Server->>Server: Close Alice client socket
    Server->>Bob: Broadcast USER_LIST_UPDATE (MsgType=0x04)<br/>[Alice removed from roster]
    Note over Bob: UI dynamically removes Alice from active list
```

---

## 5. Day 4: AES-256-GCM Encrypted Datagram Lifecycle (Milestone 8)

To satisfy **Rubric Step 8 (Security Layer)**, all packet payloads on both TCP and UDP channels are authenticated and encrypted using AES-256-GCM.

```mermaid
sequenceDiagram
    autonumber
    actor Alice as Alice (Sender)
    participant Crypto as Crypto Engine (AES-256-GCM)
    participant Network as Wire (TCP / UDP)
    participant Server as Server (Receiver)
    participant ServerCrypto as Server Crypto Engine

    Note over Alice, Server: Initial Key Derivation
    Alice->>Crypto: derive_key(password="secret123")
    Crypto-->>Alice: 256-bit AES Key (via PBKDF2, 100k rounds)
    Server->>ServerCrypto: derive_key(password="secret123")
    ServerCrypto-->>Server: Same 256-bit AES Key

    Note over Alice, Network: Packet Sealing (seal_packet)
    Alice->>Crypto: seal_packet(key, Packet(type=0x10, seq=1, payload="Hello"))
    Crypto->>Crypto: Compute AAD = pack("!BIIH", type, seq, ack, window) [11 B]
    Crypto->>Crypto: Generate random 12 B nonce via os.urandom(12)
    Crypto->>Crypto: AES-GCM Encrypt(nonce, plaintext, aad) -> ciphertext + 16 B tag
    Crypto-->>Alice: Packet(payload = Nonce[12] + Ciphertext + Tag[16])
    Alice->>Network: pack_packet() -> 20 B Header (CRC32 over entire datagram)

    Note over Network, Server: Packet Opening (open_packet)
    Network->>Server: Raw datagram
    Server->>Server: unpack_packet() [Verify CRC32 integrity]
    Server->>ServerCrypto: open_packet(key, packet)
    ServerCrypto->>ServerCrypto: Extract AAD from packet header (type, seq, ack, window)
    ServerCrypto->>ServerCrypto: AES-GCM Decrypt(nonce, ciphertext, tag, aad)
    alt Valid Key & Authentic Header
        ServerCrypto-->>Server: Decrypted Packet(payload = "Hello")
        Server->>Server: Process message payload safely
    else Wrong Key or Header Tampered in Transit
        ServerCrypto-->>Server: InvalidTag -> Raise CryptoError
        Server->>Server: Drop packet silently (prevent crash / spoofing)
    end
```

---

## 6. Day 5: GUI Application & Client Core Event Dispatch (Milestone 9)

The graphical interface (`gui/app_gui.py`) integrates with `client/client_core.py` using non-blocking event queues, ensuring the UI remains fluid even during heavy file transfers.

```mermaid
sequenceDiagram
    autonumber
    actor User as User
    participant GUI as Tkinter UI (AppGUI)
    participant Core as ClientCore
    participant TCP as TCPControlClient
    participant UDP as UDPStreamClient
    participant Server as Server

    User->>GUI: Launch app & click "Login" (Alice, room_password)
    GUI->>Core: connect(server_host, tcp_port, udp_port, username, password)
    Core->>Core: derive_key(password)
    Core->>UDP: Bind local UDP socket (e.g., port 54321)
    Core->>TCP: Connect & authenticate(username="Alice", udp_port=54321, key)
    TCP->>Server: Encrypted AUTH_REQ
    Server-->>TCP: Encrypted AUTH_RESP (status="OK", token)
    Core->>UDP: Start streaming worker with session token & key

    loop Periodic GUI Queue Polling (every 50ms via root.after)
        GUI->>Core: poll_events()
        Core-->>GUI: Yield chat messages, roster updates, file progress
        GUI->>GUI: Update Chat Log, Active Users tree, or Progress Bar
    end

    User->>GUI: Click "Send File" (select report.pdf)
    GUI->>Core: send_file(recipient="Bob", filepath="report.pdf")
    Core->>Core: Spawn background FileSender thread
    Note over Core, UDP: File transfer streams in background via UDP
    Core-->>GUI: Emit progress events (e.g., 25%, 50%, 100%)
    GUI->>GUI: Update ttk.Progressbar smoothly without freezing UI
```

---

## 7. Milestone Delivery Summary

All protocol interaction lifecycles have been implemented, tested, and validated:
- **Milestone 2 & 3**: TCP Handshake & Session Authentication (`tests/test_tcp_handshake.py`).
- **Milestone 4 & 5**: Low-Latency UDP Chat Streaming & HoL Blocking Prevention (`tests/test_udp_streaming.py`).
- **Milestone 6**: Reliable UDP File Transfer & CUBIC Congestion Control (`tests/test_file_transfer.py`, `tests/test_congestion.py`, `tests/test_file_chat_routing.py`).
- **Milestone 7 & 8**: Heartbeat Keepalive & AES-256-GCM Cryptographic Security (`tests/test_heartbeat.py`, `tests/test_crypto.py`, `tests/test_secure_channels.py`).
- **Milestone 9 & 10**: Client Core Orchestration, Tkinter GUI, and 15-Client Concurrency Load Simulation (`tests/test_client_core.py`, `tests/simulate_clients.py`).
