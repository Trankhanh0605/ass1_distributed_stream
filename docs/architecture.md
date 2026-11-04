# System Architecture Specification

## 1. High-Level Architecture Overview

The system implements a distributed, real-time client-server collaboration application using a **dual-channel hybrid architecture (TCP + UDP)** without high-level networking libraries or frameworks.

```mermaid
graph TD
    subgraph Clients
        C1["Client 1 (Alice)<br/>Tkinter GUI / Core"]
        C2["Client 2 (Bob)<br/>Tkinter GUI / Core"]
    end

    subgraph Network Transport Channels
        TCP["TCP Control Channel<br/>Port 8000 (Default)<br/>Handshake, Auth, Roster, State"]
        UDP["UDP Streaming Channel<br/>Port 8001 (Default)<br/>Real-time Chat & Reliable File Transfer"]
    end

    subgraph Server Runtime Architecture
        Auth["Session & Auth Manager<br/>(Token generation & lifecycle)"]
        Tracker["Active Peer Tracker<br/>(Online roster registry)"]
        StreamRouter["UDP Streaming Router<br/>(Low-latency broadcast & unicast)"]
        FileEngine["Reliable UDP File Engine<br/>(Sliding window, ACK, S-Repeat)"]
        Crypto["AES Security Filter<br/>(Payload encryption/decryption)"]
    end

    C1 <-->|TCP Session & Heartbeat| TCP
    C2 <-->|TCP Session & Heartbeat| TCP
    C1 <-->|UDP Chat & File Chunks| UDP
    C2 <-->|UDP Chat & File Chunks| UDP

    TCP <--> Auth
    TCP <--> Tracker
    UDP <--> StreamRouter
    UDP <--> FileEngine
    FileEngine <--> Crypto
```

---

## 2. Dual-Channel Protocol Separation

The application strictly separates its network traffic across two transport protocols to eliminate **Head-of-Line (HoL) blocking**:

| Channel | Protocol | Default Port | Responsibility | Behavior & Guarantees |
| :--- | :--- | :--- | :--- | :--- |
| **Control Channel** | **TCP** | `8000` | • Connection handshake<br/>• User login / authentication<br/>• Session token issuance<br/>• Active peer roster broadcast<br/>• Graceful teardown (`DISCONNECT`) | Reliable, connection-oriented byte stream; ensures critical state synchronization never drops. |
| **Streaming Channel** | **UDP** | `8001` | • Instant broadcast chat<br/>• Direct private messages (unicast)<br/>• Chunked file transfers<br/>• Selective ACK retransmissions | Message-oriented, independent datagrams. Fast, zero-waiting delivery so large file transfers never delay time-sensitive chat messages. |

---

## 3. Network Ports & Host Configuration

| Parameter | Default Value | Description |
| :--- | :--- | :--- |
| `SERVER_HOST` | `0.0.0.0` (bind) / `127.0.0.1` (connect) | Supports both single-machine loopback and local area networks (LAN). |
| `DEFAULT_TCP_PORT` | `8000` | Port for TCP Control Server. |
| `DEFAULT_UDP_PORT` | `8001` | Port for UDP Streaming Server. |
| `CLIENT_UDP_PORT` | Dynamic (`0` / OS-assigned) | Client binds dynamically and communicates its bound port during TCP login. |

---

## 4. Source Code Structure & Team Ownership

The project source code is organized into modular layers where each member has clear file ownership:

```
distributed-collab-app/
├── common/                         # Shared definitions, protocol, crypto
│   ├── protocol.py                 # [Member 1] 20-byte packet header struct & pack/unpack
│   ├── constants.py                # [Member 1] Ports, buffer sizes, timeouts
│   ├── congestion_control.py       # [Member 3] CUBIC window calculation & rate pacing
│   └── crypto.py                   # [Member 4] AES encryption/decryption routines
│
├── server/                         # Server-side architecture
│   ├── server_main.py              # [Member 1] Entry point initializing TCP & UDP servers
│   ├── tcp_control_server.py       # [Member 1, 4] Multi-threaded TCP client acceptor & auth
│   ├── udp_streaming_server.py     # [Member 2] UDP datagram router (broadcast/unicast)
│   ├── session_manager.py          # [Member 1, 4] Active session tracker (tokens, IPs, ports)
│   └── file_relay.py               # [Member 3] UDP file chunk relay worker
│
├── client/                         # Client-side core logic
│   ├── client_core.py              # [Member 1, 5] Master client controller
│   ├── tcp_control_client.py       # [Member 1] TCP client connection, auth, roster receiver
│   ├── udp_stream_client.py        # [Member 2] UDP chat message emitter/receiver
│   ├── reliable_file_transfer.py   # [Member 3] Sliding window UDP file transfer engine
│   └── heartbeat.py                # [Member 4] Periodic heartbeat ping daemon
│
├── gui/                            # Presentation layer
│   └── app_gui.py                  # [Member 5] Tkinter GUI (Chat, User list, File progress)
│
├── tests/                          # Automated verification
│   ├── test_protocol.py            # [Member 1] Header pack/unpack tests
│   ├── test_tcp_handshake.py       # [Member 1] TCP handshake integration tests
│   ├── test_udp_protocol.py        # [Member 2] UDP protocol wire format tests
│   ├── test_udp_streaming.py       # [Member 2] Chat streaming & isolation tests
│   ├── test_file_transfer.py       # [Member 3] Lossy UDP transfer & fault-injection tests
│   ├── test_app_integration.py     # [Member 3] Real run_server.py file-transfer smoke test
│   ├── test_crypto.py              # [Member 4] AES-256-GCM & PBKDF2 encryption tests
│   ├── test_heartbeat.py           # [Member 4] Keepalive & timeout monitor tests
│   ├── test_secure_channels.py     # [Member 4] End-to-end encrypted channel tests
│   └── simulate_clients.py         # [Member 5] Multi-client load simulation
│
└── docs/                           # Protocol, Architecture, and Testing Docs
    ├── protocol.md                 # [Member 1] Binary wire specification & encryption
    ├── architecture.md             # [Member 1] System architecture & module map
    ├── sequence_diagrams.md        # [Member 1] Protocol sequence diagrams
    └── test_plan.md                # [Member 5] Milestone testing guide
```

---

## 5. Team Work Breakdown Matrix

| Team Member | Role | Core Deliverables | Rubric Milestones |
| :--- | :--- | :--- | :--- |
| **Member 1 (Lead)** | **Core Protocol & Server Orchestrator** | • `common/protocol.py`, `common/constants.py`<br/>• `server/tcp_control_server.py`<br/>• `server/session_manager.py`<br/>• `client/tcp_control_client.py` | **Steps 1, 2, 3** |
| **Member 2** | **UDP Streaming & Chat Engine** | • `server/udp_streaming_server.py`<br/>• `client/udp_stream_client.py`<br/>• Low-latency routing (HoL prevention) | **Steps 4, 5** |
| **Member 3** | **Reliable UDP File Transfer & Flow Control** | • `client/reliable_file_transfer.py`<br/>• `common/congestion_control.py`<br/>• Sliding-window selective repeat | **Steps 5, 6** |
| **Member 4** | **Security & Network Resilience** | • `common/crypto.py` (AES-256-GCM with PBKDF2 & AAD)<br/>• `client/heartbeat.py`<br/>• Encrypted TCP & UDP channels, timeout handling | **Steps 7, 8** |
| **Member 5** | **GUI Application, QA & Reporting** | • `gui/app_gui.py` (Tkinter interface)<br/>• `client/client_core.py` integration<br/>• `tests/simulate_clients.py`<br/>• Final Technical Report PDF | **Steps 9, 10 + Report** |
