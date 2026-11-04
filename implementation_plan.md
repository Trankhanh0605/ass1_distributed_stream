# Distributed Streaming-Based Client-Server Collaboration Application: Implementation Plan & Team Roadmap

## Goal Description
Build a distributed, real-time client-server collaboration application from scratch over a 6-day sprint (Oct 27 – Nov 1, 2026) for a 5-member team. The project requires a custom application-layer protocol using raw sockets (TCP for control/state and UDP for time-sensitive streaming and reliable file transfer), without high-level frameworks (Flask, Django, WebSockets are strictly prohibited). Key capabilities include authentication, active user discovery, broadcast/unicast time-sensitive messaging (eliminating Head-of-Line blocking), reliable UDP file chunking/reassembly with selective retransmission, payload encryption (AES), socket resilience, and an intuitive user interface.

```mermaid
graph TD
    subgraph Clients
        C1["Client A (GUI / CLI)"]
        C2["Client B (GUI / CLI)"]
    end

    subgraph Network Protocols
        TCP["TCP Control Channel<br/>(Auth, State, Signaling, Heartbeat)"]
        UDP["UDP Streaming Channel<br/>(Streaming Chat, Reliable Chunked File Transfer)"]
    end

    subgraph Server
        Auth["Auth & Session Manager"]
        Router["Message & Stream Router"]
        Tracker["Active Peer Tracker"]
        ReliableEngine["UDP Reliability Engine<br/>(Sliding Window, ACK, Retransmit)"]
        Crypto["Crypto & Security Filter (AES)"]
    end

    C1 <-->|TCP Handshake & Heartbeat| TCP
    C2 <-->|TCP Handshake & Heartbeat| TCP
    C1 <-->|UDP Stream & Files| UDP
    C2 <-->|UDP Stream & Files| UDP

    TCP <--> Auth
    TCP <--> Tracker
    UDP <--> Router
    UDP <--> ReliableEngine
    ReliableEngine <--> Crypto
```

---

## User Review Required

> [!IMPORTANT]
> **Strict 6-Day Timeline (Oct 27 – Nov 1, 2026)**
> The deadline is **Sunday, Nov 1, 2026 at 11:59 PM**. Because 10 rubric milestones and a technical report PDF must be delivered in 6 days, each team member has dedicated ownership to work in parallel. Daily integration checkpoints at 8:00 PM are mandatory to prevent last-minute merging conflicts.

> [!WARNING]
> **No High-Level Frameworks Rule**
> Using Flask, Django, FastAPI, Socket.IO, or WebSockets is strictly banned by the rubric (automatic failure for core networking). All network communication must use Python's raw `socket` library.

> [!NOTE]
> **UI Decision (Rubric Step 9 vs Design Requirements)**
> The rubric mentions "HTTP based UI with client-side JavaScript only" in Step 9, while Section 7 states "User Interface: Can be a clean Command Line Interface (CLI) or a Graphical User Interface (GUI)". 
> **Recommendation**: We provide a clean, responsive desktop GUI using Python's built-in `tkinter` (which has 0 external runtime dependencies and hooks directly into the raw socket client). Optionally, for teams strictly preferring browser-based UI, we provide an ultra-lightweight raw-socket local HTTP daemon that serves an `index.html` + vanilla JS without any prohibited HTTP frameworks. `tkinter` is recommended for maximum reliability and simplicity.

---

## Open Questions

1. **Evaluation Environment**: Will the instructor test on a single machine across multiple loopback terminals (e.g., `127.0.0.1` with different ports) or across multiple physical machines on the same LAN? *(The architecture designed here supports both seamlessly by binding to `0.0.0.0` or configurable IP/port).*
2. **GUI Preference**: Confirm if your team prefers standard **Desktop Tkinter GUI** (native window, zero setup, threads directly with socket client) or **Local Browser Web GUI** (vanilla HTML/JS served locally). Tkinter is strongly recommended to stay well clear of any web-framework confusion.

---

## Tech Stack Recommendation & Justification

| Layer | Recommended Choice | Justification & Compliance |
| :--- | :--- | :--- |
| **Language** | **Python 3.10+** | Expressive, rapid prototyping under tight deadlines; excellent standard library support for raw sockets (`socket`), concurrency (`threading`, `queue`), and binary packaging (`struct`). |
| **Transport Sockets** | Raw `socket.AF_INET, socket.SOCK_STREAM` (TCP) & `socket.SOCK_DGRAM` (UDP) | 100% compliant with assignment rule (raw sockets only; no Flask/WebSockets/twisted). |
| **Concurrency** | `threading` + thread-safe `queue.Queue` | Simpler to debug, reason about, and share across 5 members than `asyncio` for multi-threaded socket listeners and GUI event loops. |
| **Packet Serialization** | Binary headers via `struct.pack/unpack` + JSON/byte payloads | Fast, deterministic binary header (magic, type, seq, ack, flags, length, checksum) matching professional protocols (QUIC/RTP). |
| **Cryptography** | `cryptography` library (`Fernet` or `AES-GCM` via `hazmat`) | Industry standard; satisfies Step 8 without hand-rolling insecure crypto. Fallback to `hashlib` + `hmac` for integrity checks. |
| **Frontend GUI** | `tkinter` (Standard Library) / `customtkinter` | Built into Python (no tricky web servers or CORS), cleanly handles real-time updates via `root.after()` or queue polling. |

---

## Architecture & Custom Protocol Specification

### 1. Dual-Channel Architecture (TCP + UDP)
To satisfy both **time-sensitive streaming** (eliminating Head-of-Line blocking) and **connection resilience**:
- **TCP Control Channel**: Handles initial handshake, user authentication, active peer list updates, and periodic heartbeats/graceful teardown.
- **UDP Streaming Channel**: Handles real-time chat messages (instant delivery) and reliable chunked file transfers (sliding-window, selective repeat ACK, retransmissions).

### 2. Custom Binary Packet Header Format (20 Bytes)
All UDP packets share a uniform 20-byte binary header packed with `struct`:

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
|                     Encrypted Payload ...                     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

### Message Types (`Msg Type`)
- `0x01`: `AUTH_REQ` / `0x02`: `AUTH_RESP`
- `0x03`: `HEARTBEAT` / `0x04`: `USER_LIST_UPDATE`
- `0x10`: `CHAT_BROADCAST` (Global chat)
- `0x11`: `CHAT_UNICAST` (Private direct message)
- `0x20`: `FILE_OFFER` (Initiate file transfer with metadata: name, size, chunks, hash)
- `0x21`: `FILE_ACCEPT` / `0x22`: `FILE_REJECT`
- `0x23`: `FILE_DATA` (Chunk payload with chunk index)
- `0x24`: `FILE_ACK` (Selective ACK for received chunks)
- `0x25`: `FILE_COMPLETE` (Final verification SHA-256)
- `0xFF`: `DISCONNECT`

---

## Congestion Control: CUBIC vs. BBR in Application Layer

> [!IMPORTANT]
> **Why Congestion Control is Critical for this Project**
> Section 6 of the specification explicitly mandates: *"Congestion control: Support streaming specific with BBR / CUBIC streaming support"*, citing **Google QUIC** and **Steam GameNetworkingSockets**.
> While the 10-step rubric folds this into **Step 5 (Time-Sensitive Streaming)** and **Step 6 (Reliable File Transfer)**, having an explicit, modular Congestion Controller in our UDP engine is essential to eliminate network bufferbloat, avoid dropping packets, and secure maximum score on the Technical Report.

### Recommendation: CUBIC as Primary, with Pacing Inspired by BBR
Implementing kernel-level BBR from scratch can be excessively complex for a 6-day sprint. Instead, the industry-standard approach for application-layer UDP (such as QUIC and UDT) is:
1. **Primary Congestion Control: TCP CUBIC (Window-based)**
   - Maintain a dynamic congestion window: $cwnd$ (number of chunks allowed in flight).
   - In steady state, $W_{cubic}(t) = C(t - K)^3 + W_{max}$, where $K = \sqrt[3]{\frac{W_{max} \cdot \beta}{C}}$, $C \approx 0.4$, and $\beta = 0.2$.
   - **Slow Start**: When $cwnd < ssthresh$, double $cwnd$ every RTT (exponential growth).
   - **Congestion Avoidance**: Follow the CUBIC concave/convex curve as time $t$ progresses since the last congestion event.
   - **Fast Recovery on Loss**: Upon packet loss (selective NACK or timeout), set $W_{max} = cwnd$ and reduce $cwnd \leftarrow cwnd \times (1 - \beta) = 0.8 \times cwnd$.
2. **Rate Pacing (BBR-inspired)**
   - Instead of bursting an entire window of UDP packets simultaneously (which causes queue drops at local routers), the sender paces packets by introducing an inter-packet transmission delay:
     $$\Delta t = \frac{\text{Chunk Size}}{\text{Pacing Rate}} \approx \frac{\text{RTT}}{cwnd}$$
   - This prevents packet bursts, ensuring smooth real-time video/chat streaming while large file chunks transfer in the background.

```
+-------------------------------------------------------------+
|              UDP Stream / File Transfer Sender              |
+-------------------------------------------------------------+
                              |
        [Can we send? In-Flight Chunks < cwnd?]
                              |
            +-----------------+-----------------+
            | Yes                               | No (Wait for ACK)
            v                                   v
   [Apply Inter-Packet Delay dt]          [Wait on socket/timer]
            |
            v
   [Send UDP Datagram]
            |
            +------------< Incoming ACK/NACK >-------------+
            |                                              |
     [ACK Received]                                 [Packet Loss / Timeout]
            |                                              |
      RTT calculated                                $W_{max} = cwnd$
   CUBIC cwnd update:                              $cwnd = cwnd \times 0.8$
$W_{cubic}(t) = C(t-K)^3 + W_{max}$                $ssthresh = cwnd$
```

---

## 5-Member Team Work Breakdown

| Member | Primary Role | Core Ownership & Deliverables | Rubric Milestones |
| :--- | :--- | :--- | :--- |
| **Member 1 (Team Lead)** | **Core Protocol & Server Orchestrator** | Custom packet encoding/decoding (`protocol.py`), TCP control server, client connection tracking, state management, and Git repo coordination. | **Steps 1, 2, 3** |
| **Member 2** | **UDP Streaming & Messaging Engine** | UDP socket server/client worker, broadcast and unicast message routing, sequence tracking, and low-latency message streaming (HoL prevention). | **Steps 4, 5** |
| **Member 3** | **Reliable UDP File Transfer & Congestion Control** | File chunking, sliding window flow control, **CUBIC/BBR congestion control engine**, selective repeat retransmission, packet reassembly, and file integrity check (SHA-256). | **Steps 5, 6** |
| **Member 4** | **Security & Network Resilience** | AES payload encryption/decryption, key management, heartbeat daemon, timeout handling, broken pipe recovery, and graceful disconnection. | **Steps 7, 8** |
| **Member 5** | **Client Application, GUI & QA/Report** | Simple GUI (Tkinter), client network worker integration, file progress bar, active peer list UI, test scripts, and Technical Report PDF. | **Steps 9, 10 + Report** |

---

## Proposed Source Code Folder Structure

```
distributed-collab-app/
│
├── common/                         # Shared utilities, protocol definitions, security
│   ├── __init__.py
│   ├── protocol.py                 # [M1] Packet header struct, packet packing/unpacking, message types
│   ├── crypto.py                   # [M4] AES encryption/decryption, key derivation, checksums
│   ├── congestion_control.py       # [M3] CUBIC window calculation & BBR-inspired rate pacing
│   └── constants.py                # [M1] Ports, buffer sizes, timeouts, magic numbers
│
├── server/                         # Server-side components
│   ├── __init__.py
│   ├── server_main.py              # [M1] Server entry point
│   ├── tcp_control_server.py       # [M1, M4] TCP listener: Auth, active client registry, heartbeat monitor
│   ├── udp_streaming_server.py     # [M2] UDP listener: Message routing (broadcast/unicast)
│   ├── session_manager.py          # [M1, M4] Tracks user sessions, tokens, IP/ports, last-seen timestamps
│   └── file_relay.py               # [M3] UDP file chunk relaying or coordination
│
├── client/                         # Client backend logic
│   ├── __init__.py
│   ├── client_core.py              # [M1, M5] Main client controller interfacing with GUI
│   ├── tcp_control_client.py       # [M1] TCP client worker (login, peer discovery, heartbeat)
│   ├── udp_stream_client.py        # [M2] UDP streaming worker (send/receive chat messages)
│   ├── reliable_file_transfer.py   # [M3] File sender/receiver with sliding window & selective repeat
│   └── heartbeat.py                # [M4] Client-side periodic heartbeat emitter
│
├── gui/                            # Presentation Layer
│   ├── __init__.py
│   ├── app_gui.py                  # [M5] Main Tkinter window (Chat, Active Users, File Progress)
│   └── components/
│       ├── chat_box.py             # [M5] Message history and input field
│       ├── user_list.py            # [M5] Real-time online user roster
│       └── transfer_progress.py    # [M5] Progress bar for file upload/download
│
├── tests/                          # Simulation & automated verification
│   ├── __init__.py
│   ├── test_protocol.py            # [M1] Header serialization/deserialization tests
│   ├── test_crypto.py              # [M4] Encryption/decryption round-trip tests
│   ├── test_file_transfer.py       # [M3] Corrupt/dropped packet simulation test
│   └── simulate_clients.py         # [M5] Multi-client load simulation (10-20 clients)
│
├── docs/                           # Documentation & Final Report assets
│   ├── protocol_spec.md            # [M1] Formal packet and state machine specs
│   ├── sequence_diagrams.png       # [M5] Auth, chat, and file transfer flows
│   └── Technical_Explanation_Report.pdf # [All] Final PDF report
│
├── requirements.txt                # Dependencies (cryptography, etc.)
├── README.md                       # Setup, execution instructions, testing guide
└── run_server.py / run_client.py   # Root convenient execution scripts
```

---

## Detailed 6-Day Sprint Timeline (Oct 27 – Nov 1)

```mermaid
flowchart LR
    D1["Day 1 (Oct 27)<br/>Protocol & Handshake"] --> D2["Day 2 (Oct 28)<br/>Auth, Concurrency & Stream"]
    D2 --> D3["Day 3 (Oct 29)<br/>Reliable UDP File Transfer"]
    D3 --> D4["Day 4 (Oct 30)<br/>Security & Resilience"]
    D4 --> D5["Day 5 (Oct 31)<br/>GUI & Full Integration"]
    D5 --> D6["Day 6 (Nov 1)<br/>Testing, Packaging & Report"]
```

### Day 1: Tuesday, Oct 27 — Architecture, Protocol Design & Handshake
* **Goals**: Establish repo, freeze packet structures, complete basic client-server handshake (Rubric Steps 1 & 2).
* **Tasks by Member**:
  * **Member 1**: Create Git repository. Implement `common/constants.py` and `common/protocol.py` with `struct.pack/unpack` for the 20-byte header. Build basic TCP server in `server/tcp_control_server.py`.
  * **Member 2**: Implement skeleton `server/udp_streaming_server.py` and `client/udp_stream_client.py` for raw datagram echo.
  * **Member 3**: Define file chunking format in `protocol.py` (chunk index, total chunks, data slice size = 1024 bytes).
  * **Member 4**: Research & set up `common/crypto.py` with AES-GCM/Fernet skeleton; test symmetric key distribution plan.
  * **Member 5**: Create `run_client.py` CLI test harness; verify TCP socket connection and ACK reception with Member 1.
* **Milestone Checkpoint (8:00 PM)**: Step 1 (Protocol Spec) and Step 2 (TCP Handshake) functional and passing tests.

### Day 2: Wednesday, Oct 28 — Authentication, State & Time-Sensitive Streaming
* **Goals**: Multi-client login, user discovery, real-time broadcast and unicast chat (Rubric Steps 3, 4, 5).
* **Tasks by Member**:
  * **Member 1**: Build `server/session_manager.py`. Implement `AUTH_REQ` / `AUTH_RESP` handling over TCP; track `(username, ip, tcp_port, udp_port, status)`.
  * **Member 2**: Implement broadcast and private unicast chat routing in `server/udp_streaming_server.py`. Message packets are sent independently over UDP without blocking other traffic.
  * **Member 3**: Implement file sender chunk generator (reading binary file, slicing into numbered chunks).
  * **Member 4**: Integrate multi-threading in TCP server (`threading.Thread` per client or thread pool) to handle concurrent connect/disconnects smoothly.
  * **Member 5**: Implement background listening thread in `client/client_core.py` to continuously pull incoming chat messages and dispatch them to console/queues.
* **Milestone Checkpoint (8:00 PM)**: Step 3 (Auth & State), Step 4 (Concurrency), and Step 5 (Streaming Chat) working across at least 3 terminal clients.

### Day 3: Thursday, Oct 29 — Reliable UDP File Transfer Engine
* **Goals**: Transfer files of arbitrary size over UDP with packet loss resilience (Rubric Step 6).
* **Tasks by Member**:
  * **Member 3 (Lead)**: Implement `client/reliable_file_transfer.py`. Implement Sliding Window Protocol (Go-Back-N or Selective Repeat). Sender transmits window of $N$ packets, receiver sends `FILE_ACK` with received chunk IDs. On timeout, sender retransmits missing chunks.
  * **Member 2**: Ensure file data packets and chat message packets use distinct Message Types (`0x10` vs `0x23`), guaranteeing chat messages are delivered immediately without Head-of-Line blocking behind heavy file chunks.
  * **Member 1**: Implement file relay or direct peer-to-peer UDP punch-through for files.
  * **Member 4**: Add SHA-256 integrity check at the end of file reassembly to guarantee zero byte corruption.
  * **Member 5**: Build test script `tests/test_file_transfer.py` transferring `.txt`, `.png`, and `.pdf` files up to 50MB with simulated artificial packet drops.
* **Milestone Checkpoint (8:00 PM)**: Step 6 (Reliable File Transfer) fully verified over lossy loopback socket.

### Day 4: Friday, Oct 30 — Network Resilience, Error Handling & Security Layer
* **Goals**: Heartbeat monitoring, graceful disconnect, timeout recovery, and AES encryption (Rubric Steps 7 & 8).
* **Tasks by Member**:
  * **Member 4 (Lead)**: Implement AES encryption of packet payloads in `common/crypto.py`. Encrypt outgoing payload before packing; decrypt upon reception. Add `HEARTBEAT` daemon (every 3s). Server evicts unresponsive clients after 10s timeout.
  * **Member 1**: Wrap all socket `send()`/`recv()` in `try/except (socket.timeout, ConnectionResetError, BrokenPipeError)` with graceful cleanup.
  * **Member 2**: Ensure UDP receiving threads handle malformed or unexpected packets safely without crashing.
  * **Member 3**: Add cancellation and transfer resume capabilities if a file transfer is interrupted.
  * **Member 5**: Design simple UI layout in `gui/app_gui.py` (Tkinter frames: Left = Active Users, Center = Chat log + Input, Bottom = File transfer progress bar).
* **Milestone Checkpoint (8:00 PM)**: Step 7 (Resilience) & Step 8 (Security Layer) complete; Wireshark/tcpdump packet capture confirms encrypted payloads.

### Day 5: Saturday, Oct 31 — GUI Integration & End-to-End System Integration
* **Goals**: Complete intuitive GUI, wire all backend engines to UI, full system integration (Rubric Step 9).
* **Tasks by Member**:
  * **Member 5 (Lead)**: Finalize `gui/app_gui.py` using Tkinter:
    * Login dialog (Username, Server IP, Server Port).
    * Active users panel (dynamically updating with green/gray indicators).
    * Chat notebook/tabs (Global Chat + Private DM tabs).
    * "Send File" button with file picker (`filedialog.askopenfilename`) and real-time progress bar.
  * **Member 1 & 2**: Hook TCP user list updates and UDP incoming messages to GUI message queues.
  * **Member 3**: Hook file transfer bytes counter to the Tkinter `ttk.Progressbar`.
  * **Member 4**: Verify that UI actions trigger encrypted payloads seamlessly.
  * **All Members**: Integration testing session with all 5 members running clients concurrently.
* **Milestone Checkpoint (8:00 PM)**: Step 9 (GUI Integration) complete; zero crashes during normal usage.

### Day 6: Sunday, Nov 1 — Stress Testing, Code Quality & Technical Report PDF
* **Goals**: Local network simulation, code cleanup, README formatting, and PDF report delivery (Rubric Step 10 & Submission Guidelines).
* **Timeline for Final Day**:
  * **Morning (9:00 AM – 1:00 PM)**:
    * Run `tests/simulate_clients.py` with 15–20 concurrent simulated clients.
    * Code refactoring: formatting (PEP 8), comprehensive docstrings, removal of debug prints.
  * **Afternoon (1:00 PM – 6:00 PM)**:
    * Draft Technical Explanation Report (PDF):
      1. *System Architecture*: High-level diagram (TCP control + UDP streaming).
      2. *Protocol Specification*: Detailed header diagram, field tables, and state diagrams.
      3. *Sequence Diagrams*: Handshake, chat broadcast, and sliding-window file transfer.
      4. *Challenges & Solutions*: 1-page writeup on solving Head-of-Line blocking, handling packet loss over UDP, and socket race conditions.
  * **Evening (6:00 PM – 9:00 PM)**:
    * Finalize `README.md` with clear installation and step-by-step execution instructions.
    * Build final submission `.zip` archive.
  * **Buffer (9:00 PM – 11:59 PM)**:
    * Final sanity check on fresh machine or VM; submit ahead of deadline.

---

## Detailed Step-by-Step Run & Integration Guide (for README.md)

### 1. Prerequisites
- Python 3.10 or higher.
- `pip install -r requirements.txt` (only `cryptography` required for AES).

### 2. Starting the Server
Open a terminal and run:
```bash
python3 run_server.py --host 0.0.0.0 --tcp-port 8000 --udp-port 8001 --password room-secret
```
The password can also be supplied through the `ST_PROTO_PASSWORD` environment variable. The server derives
the shared AES-256-GCM key and enables encryption on both TCP and UDP channels.
*Expected Output*:
```
[SERVER] Control Server running on TCP 0.0.0.0:8000
[SERVER] Streaming Server running on UDP 0.0.0.0:8001
[SERVER] Awaiting client connections...
```

### 3. Starting the Clients
Open multiple separate terminal windows (for different users):

**Client 1 (Alice):**
```bash
python3 run_client.py --server 127.0.0.1 --tcp-port 8000 --udp-port 8001 --username Alice
```

**Client 2 (Bob):**
```bash
python3 run_client.py --server 127.0.0.1 --tcp-port 8000 --udp-port 8001 --username Bob
```

*GUI pops up*:
1. Both users appear in each other's "Online Users" list.
2. Typing a message in "Global Chat" broadcasts to all clients in real time via UDP.
3. Double-clicking "Bob" opens a private DM tab for unicast messaging.
4. Clicking "Send File" selects a file; a progress bar tracks the chunked transfer over UDP until completion.

---

## Verification Plan

### Automated Tests
```bash
# Run unit tests for protocol packaging
python3 -m unittest tests/test_protocol.py

# Run encryption round-trip verification
python3 -m unittest tests/test_crypto.py

# Run UDP reliable transfer test with simulated packet loss
python3 -m unittest tests/test_file_transfer.py

# Run 15-client concurrency load test
python3 tests/simulate_clients.py --clients 15
```

### Manual Verification Matrix
1. **Multi-client handshake**: Connect 5 clients simultaneously; verify all usernames appear in the active user list.
2. **Time-sensitive chat during file transfer**: Start a large 50MB file transfer; while transferring, send chat messages. Verify chat messages arrive with sub-second latency (no Head-of-Line blocking).
3. **Resilience / Force Quit**: Kill a client with `Ctrl+C` or kill its process. Verify the server detects disconnect within 10s, removes the user, and broadcasts an updated user list without crashing.
4. **Packet sniffing check**: Run Wireshark listening on loopback (`lo0` / `127.0.0.1`). Verify message payloads are encrypted and unreadable plaintext is not leaked.
