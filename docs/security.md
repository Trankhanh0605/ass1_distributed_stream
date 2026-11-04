# Security and Resilience Notes (Steps 7 and 8)

This document describes how payload encryption and connection liveness work, and lists the
limitations that were accepted on purpose for the current scope.

## 1. Payload encryption (`common/crypto.py`)

- **Cipher:** AES-256-GCM. Every encrypted payload is `nonce (12 B) | ciphertext | tag (16 B)`, so each
  packet grows by 28 bytes. A fresh random nonce is used for every packet.
- **Key:** derived from a shared room password with PBKDF2-HMAC-SHA256 (100,000 iterations) and a
  fixed application salt. All peers that know the password derive the same key; no key exchange is needed.
- **Authenticated header fields:** `msg_type`, `sequence`, `acknowledgement` and `window_size` are passed to
  GCM as additional authenticated data (AAD, 11 bytes). Changing any of them makes decryption fail, even if
  the attacker recomputes the CRC32. `payload_length` and CRC32 are not in the AAD because `pack_packet`
  computes them after encryption.
- **Where it is applied:** at the socket boundary. `seal_packet` runs just before `pack_packet`, and
  `open_packet` runs just after `unpack_packet`, on both the TCP control channel and the UDP streaming
  channel. Handlers, queues and the GUI only ever see plaintext packets.
- **Server configuration:** `run_server.py` requires a shared room password through `--password` or the
  `ST_PROTO_PASSWORD` environment variable. It derives one key and passes it to both the TCP and UDP servers,
  so the default server entry point cannot silently run without encryption. Clients must derive and use the same
  key. A key on one side only means no login. A packet that fails decryption raises `CryptoError`, a `ValueError`,
  so the existing receive loops drop it like any other malformed packet.
- **Size limit:** because of the 28-byte overhead, `seal_packet` rejects a payload larger than
  `MAX_PAYLOAD_SIZE - 28` (65459 bytes) with a `CryptoError`. File transfer sends 1024-byte chunks and chat
  messages are short, so this limit is not reached in normal use.

## 2. Heartbeat and failure handling (`client/heartbeat.py`)

- The client sends a `HEARTBEAT` over TCP every 3 seconds (`HEARTBEAT_INTERVAL`). The server echoes it.
- The server closes a TCP connection that stays silent for 10 seconds (`HEARTBEAT_TIMEOUT`) and removes its
  session. The client declares the server lost after 10 seconds without any packet and reports it once
  through `on_disconnect`.
- Writes to one TCP socket from several threads (heartbeat, roster broadcast) go through a per-socket lock so
  packets cannot interleave.
- A failing socket or a garbage packet only drops that client or that datagram; it does not stop the server.

## 3. Known limitations (accepted for the current scope)

| Limitation | Why it is accepted | Possible improvement |
|---|---|---|
| **Shared password, one key for everyone.** Anyone who knows the password can read all traffic, and the server can read private messages (channel encryption, not end-to-end). | The assignment uses one room per server with a shared password. | Per-user keys or end-to-end encryption. |
| **Fixed application salt.** The same password yields the same AES key on every server, so the design is **not multi-room safe**: two rooms or deployments that reuse a password share a key, and precomputed password-to-key tables work against all of them. | One room per server; a room-specific salt needs either a room name configured on both sides or a server-generated salt sent in the handshake, which changes the TCP handshake owned by the protocol maintainer. | Derive the salt from a room name, or have the server generate a random salt and send it during the handshake. `derive_key(password, salt)` already accepts a salt. |
| **No forward secrecy.** The key is long-lived, so a leaked password exposes any previously captured traffic. | No key exchange exists in the protocol. | An ephemeral key exchange (for example ECDH) per session. |
| **No replay protection.** An attacker can resend a captured valid datagram. | The 20-byte header has no replay window. | Reject repeated or old sequence numbers per sender. |
| **Header is in clear.** Message type, sequence, acknowledgement, window and length are visible (they are authenticated, not encrypted). | The receiver needs them before it can decrypt. | Not needed for this scope. |
| **Heartbeat only over TCP.** The UDP path has no keepalive of its own, and the server has no separate reaper calling `get_stale_sessions`; it relies on the TCP socket timeout. | The TCP timeout already evicts silent clients. | A UDP heartbeat and a server-side reaper. |
