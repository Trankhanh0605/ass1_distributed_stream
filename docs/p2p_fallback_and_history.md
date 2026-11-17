# Peer-to-peer fallback and persistent chat history

Two additions to the client-server design. Normal operation is unchanged: the
server still authenticates users, relays chat and files, and tracks the roster.

## 1. Peer-to-peer fallback when the server is lost

**Goal:** after the server stops or the TCP control connection is lost, clients
that were already logged in keep chatting (broadcast and private) and sending
files to each other.

**How it works**

1. The roster (`USER_LIST_UPDATE`) now includes each client's `udp_port`. Every
   client keeps a table `username -> (ip, port)`.
   A peer that registered as `127.0.0.1` (a client on the server's own machine)
   is reached through the server's IP address by clients on other machines.
2. When the TCP connection drops (server killed, closed, or heartbeat timeout),
   `ClientCore` does not disconnect. It calls `UDPStreamClient.enter_p2p()` and
   reports a `status` event with `p2p=True` ("Server offline ... peer-to-peer mode").
3. In P2P mode `UDPStreamClient` sends chat datagrams straight to each peer
   (broadcast = one datagram per peer) and `ReliableFileTransfer` sends offers,
   data, ACKs and completion messages straight to the other client. The
   selective-repeat engine, CUBIC and SHA-256 check are the same code as before.
4. A client accepts datagrams from another client only if (a) its address is on
   the roster, (b) the datagram decrypts with the shared room key, and (c) the
   claimed sender matches the roster name for that address. A direct file packet
   must come from the peer that owns that transfer.

**Wire changes:** roster entries gain `udp_port`; direct chat payloads carry
`{"sender", "message", "recipient"?}` and **no token** (a session token is a
server secret and is never sent to peers); direct file control messages carry no
token and a direct `FILE_OFFER` names its `sender`. No header or `MsgType`
changed.

**Requirements and limits (be honest about these)**

- Needs a room password (`--room-password`). Without it there is no key to
  authenticate peers, so the client disconnects as before.
- Authentication is the shared room key only. Anyone who knows it could send as
  any roster name from a roster address; this is weaker than server-checked
  tokens. Stolen-address spoofing on the LAN is not prevented.
- Works only when peers can reach each other directly (same LAN, or loopback).
  There is no NAT traversal.
- The roster is frozen at the moment the server was lost: no new logins, no
  presence updates. A message to an offline peer is lost silently (chat has no
  ACK, by design). A private message to an unknown name raises an error.
- Messages sent in P2P mode are not stored in the server history.
- A client alone on the roster has nobody to talk to, so it disconnects.
- Reconnecting to a restarted server means logging in again (not automatic).

## 2. Chat history that survives a server restart

**Goal:** stop the server, start it again, and users see recent conversation.

**How it works**

- The server records every delivered chat message in `ChatHistory`
  (`server/chat_history.py`), a bounded list persisted as JSON Lines. One line:
  `{"ts", "kind": "broadcast"|"unicast", "sender", "recipient", "message"}`.
- On start the server loads the last `1000` messages (and compacts the file if it
  was longer or had damaged lines).
- When a client logs in, the TCP layer calls `on_login`, and the UDP server
  replays up to the newest `50` messages that user may see: all broadcasts, plus
  private messages where the user is sender or recipient. Replayed messages are
  normal chat datagrams with `"history": true` and the original `"ts"`; the
  client shows them as `[dd/mm HH:MM] text`. A message you sent yourself is
  marked as outgoing.
- Only the server may mark a datagram as history; a `history` flag from a peer
  is ignored.

**Options**

```
python3 run_server.py --room-password abc123                          # saves to chat_history.jsonl
python3 run_server.py --room-password abc123 --history-file ""        # history off
python3 run_server.py --room-password abc123 --history-file /path/to/file.jsonl
```

`chat_history.jsonl` is in `.gitignore`. The file is created readable only by its
owner (`0600`), because it holds private messages.

**Limits**

- The file is plaintext (the server sees plaintext anyway). Protect it with file
  permissions or disk encryption. Tokens and passwords are never stored.
- Replay is best effort over UDP, like all chat. An offline user does not
  receive messages sent while they were away except through this login replay.
- The server stores only messages it relayed; P2P-mode messages are not stored.
- No deletion or editing; delete the file to clear history.

## Tests

`tests/test_chat_history.py` (storage, privacy, bounds, restart replay) and
`tests/test_p2p_fallback.py` (chat and file transfer after the server stops,
spoofing and wrong-key drops, token never sent to peers, roster endpoints).
