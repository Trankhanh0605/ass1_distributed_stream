## 👥 5-Member Team Division & Ownership

| Member | Role | Primary Files & Deliverables | Rubric Milestones |
| :--- | :--- | :--- | :--- |
| **Member 1 (Lead)** | **Core Protocol & Server Orchestrator** | `common/protocol.py`, `common/constants.py`, `server/tcp_control_server.py`, `server/session_manager.py` | Steps 1, 2, 3 |
| **Member 2** | **UDP Streaming Engine** | `server/udp_streaming_server.py`, `client/udp_stream_client.py`, broadcast/unicast routing | Steps 4, 5 |
| **Member 3** | **Reliable File Engine & Congestion Control** | `client/reliable_file_transfer.py`, `common/congestion_control.py` (CUBIC & Rate Pacing) | Steps 5, 6 |
| **Member 4** | **Security & Network Resilience** | `common/crypto.py` (AES-256-GCM), heartbeat monitoring, timeout handling | Steps 7, 8 |
| **Member 5** | **GUI, Client Integration & QA** | `gui/app_gui.py`, `client/client_core.py`, `tests/`, and Technical Report PDF | Steps 9, 10 + Report |

---

## 🏗️ Architecture & Packet Layout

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

---

## 🚀 Quickstart Guide

### 1. Prerequisites & Installation

Python 3.10+ (or Python 3.9+) is recommended.

```bash
# Clone or navigate to the project directory
cd ass1_distributed_stream

# Install dependencies (only cryptography for AES-256-GCM)
pip3 install -r requirements.txt
```

Recommended: Running this project in virtual environments.
```bash
python3 -m venv venv
source venv/bin/activate  # on macOS/Linux
venv\Scripts\activate  # on Windows
pip install -r requirements.txt
```

## UDP streaming development

The member 2 UDP chat workers and their integration interfaces can be exercised
independently of the unfinished application. See [UDP streaming integration](docs/udp_streaming.md)
for setup, tests, and current security and file-transfer boundaries.
