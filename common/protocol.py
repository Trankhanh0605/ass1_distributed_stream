"""Wire format shared by UDP workers.

CRC32 covers the complete datagram with the checksum field set to zero. It
catches accidental corruption, but is not an authentication mechanism.
"""

from dataclasses import dataclass
from enum import IntEnum
import socket
import struct
import zlib

from common.constants import (
    HEADER_FORMAT,
    HEADER_SIZE,
    MAGIC_NUMBER,
    MAX_DATAGRAM_SIZE,
    MAX_PAYLOAD_SIZE,
    PROTOCOL_VERSION,
)

# Backwards-compatible aliases
MAGIC = MAGIC_NUMBER
VERSION = PROTOCOL_VERSION
HEADER = struct.Struct(HEADER_FORMAT)


class MsgType(IntEnum):
    AUTH_REQ = 0x01
    AUTH_RESP = 0x02
    HEARTBEAT = 0x03
    USER_LIST_UPDATE = 0x04
    CHAT_BROADCAST = 0x10
    CHAT_UNICAST = 0x11
    FILE_OFFER = 0x20
    FILE_ACCEPT = 0x21
    FILE_REJECT = 0x22
    FILE_DATA = 0x23
    FILE_ACK = 0x24
    FILE_COMPLETE = 0x25
    DISCONNECT = 0xFF


@dataclass(frozen=True)
class Packet:
    msg_type: MsgType
    sequence: int = 0
    acknowledgement: int = 0
    window_size: int = 0
    payload: bytes = b""


def pack_packet(packet: Packet) -> bytes:
    """Encode a packet as one UDP datagram, rejecting invalid fields."""
    try:
        msg_type = MsgType(packet.msg_type)
        if not isinstance(packet.payload, bytes):
            raise ValueError("payload must be bytes")
        if len(packet.payload) > MAX_PAYLOAD_SIZE:
            raise ValueError("payload is too large for a UDP datagram")
        header = HEADER.pack(MAGIC, VERSION, msg_type, packet.sequence,
                             packet.acknowledgement, packet.window_size,
                             len(packet.payload), 0)
    except (ValueError, TypeError, struct.error) as exc:
        raise ValueError("invalid packet fields") from exc
    checksum = zlib.crc32(header + packet.payload) & 0xFFFFFFFF
    return header[:-4] + struct.pack("!I", checksum) + packet.payload


def unpack_packet(datagram: bytes) -> Packet:
    """Validate and decode a complete UDP datagram; raise ValueError on error."""
    if not isinstance(datagram, bytes) or not HEADER.size <= len(datagram) <= MAX_DATAGRAM_SIZE:
        raise ValueError("invalid datagram length")
    magic, version, kind, sequence, ack, window, length, checksum = HEADER.unpack_from(datagram)
    if magic != MAGIC or version != VERSION:
        raise ValueError("invalid magic or version")
    if length != len(datagram) - HEADER.size:
        raise ValueError("payload length does not match datagram")
    calculated = zlib.crc32(datagram[:HEADER.size - 4] + b"\0\0\0\0" + datagram[HEADER.size:]) & 0xFFFFFFFF
    if checksum != calculated:
        raise ValueError("checksum mismatch")
    try:
        msg_type = MsgType(kind)
    except ValueError as exc:
        raise ValueError("unknown message type") from exc
    return Packet(msg_type, sequence, ack, window, datagram[HEADER.size:])


def send_tcp_packet(sock: socket.socket, packet: Packet) -> None:
    """Serialize and send a complete packet over a connected TCP stream socket."""
    data = pack_packet(packet)
    sock.sendall(data)


def recv_exact(sock: socket.socket, num_bytes: int) -> bytes:
    """Read exactly num_bytes from a TCP stream socket, or raise ConnectionResetError."""
    buf = bytearray()
    while len(buf) < num_bytes:
        chunk = sock.recv(num_bytes - len(buf))
        if not chunk:
            raise ConnectionResetError("Connection closed before reading expected bytes")
        buf.extend(chunk)
    return bytes(buf)


def recv_tcp_packet(sock: socket.socket) -> Packet:
    """Read and decode one complete packet from a TCP stream socket."""
    header_bytes = recv_exact(sock, HEADER.size)
    magic, version, kind, sequence, ack, window, length, checksum = HEADER.unpack_from(header_bytes)
    if magic != MAGIC or version != VERSION:
        raise ValueError("invalid magic or version")
    if length < 0 or length > MAX_PAYLOAD_SIZE:
        raise ValueError(f"invalid payload length: {length}")
    payload_bytes = recv_exact(sock, length) if length > 0 else b""
    return unpack_packet(header_bytes + payload_bytes)
