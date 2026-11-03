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

## 2. Day 2: Milestone 5: Time-Sensitive UDP Chat Streaming (Instant broadcast & private unicast routing).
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

## 3. Day 4: Heartbeat Keepalive & Dead Peer Eviction (Rubric Step 7)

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

## 4. Day 4: AES-256-GCM Encrypted Datagram Lifecycle (Rubric Step 8)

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

## 5. Roadmap of Future Protocol Flows

The following sequences will be documented as their respective milestones are developed:
- **Day 3 / Milestone 6**: Reliable UDP File Transfer (File offer, sliding window, selective repeat ACKs, SHA-256 verification).
- **Day 5 / Milestone 9**: GUI Event Dispatch & Progress Bar Synchronization.
