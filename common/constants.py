"""Centralized constants for the ST-Proto collaborative streaming application."""

# Network & Host Defaults
DEFAULT_HOST = "127.0.0.1"
DEFAULT_BIND_HOST = "0.0.0.0"
DEFAULT_TCP_PORT = 8000
DEFAULT_UDP_PORT = 8001
CLIENT_BIND_PORT = 0  # strictly for socket binding, never for network payloads.
CLIENT_UDP_PORT = CLIENT_BIND_PORT  # Alias for backward compatibility

# Wire Protocol & Header Format (20-byte binary header)
MAGIC_NUMBER = 0x5354  # "ST"
PROTOCOL_VERSION = 1
HEADER_FORMAT = "!HBBIIHHI"
HEADER_SIZE = 20
MAX_DATAGRAM_SIZE = 65507  # Max safe IPv4 UDP payload (65535 - 20 IP - 8 UDP)
MAX_PAYLOAD_SIZE = MAX_DATAGRAM_SIZE - HEADER_SIZE  # 65487 bytes

# Socket Buffer Sizes
TCP_BUFFER_SIZE = 4096       # 4 KB
UDP_BUFFER_SIZE = 65535      # 64 KB

# Timeouts & Keepalive (Seconds)
HEARTBEAT_INTERVAL = 3.0     # Periodic ping interval
HEARTBEAT_TIMEOUT = 10.0     # Inactive client eviction timeout
SOCKET_TIMEOUT = 0.2         # Non-blocking socket loop timeout
CONNECTION_TIMEOUT = 5.0     # TCP handshake timeout
INITIAL_RTO = 1.0            # Initial retransmission timeout
MIN_RTO = 0.2
MAX_RTO = 60.0

# Reliable File Transfer & Flow Control
FILE_CHUNK_SIZE = 1024       # 1 KB per chunk
DEFAULT_WINDOW_SIZE = 16     # Receive window (chunks in flight)

# Congestion Control (CUBIC & Pacing)
CUBIC_C = 0.4                # CUBIC scaling parameter
CUBIC_BETA = 0.2             # Multiplicative decrease factor
INITIAL_CWND = 2             # Initial congestion window (chunks)
INITIAL_SSTHRESH = 64        # Slow-start threshold
MIN_CWND = 1
MAX_CWND = 128

# Worker & Event Queue Capacities
FILE_QUEUE_SIZE = 256
MESSAGE_QUEUE_SIZE = 1024

# Security / AES Cryptography
AES_KEY_SIZE = 32            # 256-bit key
AES_NONCE_SIZE = 12          # 96-bit nonce for AES-GCM
SALT_SIZE = 16
PBKDF2_ITERATIONS = 100_000

# Application Status Codes
STATUS_OK = "OK"
STATUS_ERROR = "ERROR"