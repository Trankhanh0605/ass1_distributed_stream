"""AES-256-GCM protection for ST-Proto packet payloads.

The encryption key is derived from a shared room password, so every peer that
knows the password computes the same key without any key-exchange step.
"""

from __future__ import annotations
import hashlib
from common.constants import AES_KEY_SIZE, SALT_SIZE, PBKDF2_ITERATIONS, AES_NONCE_SIZE, MAX_PAYLOAD_SIZE
import os
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.exceptions import InvalidTag
import struct
from dataclasses import replace
from common.protocol import Packet

APP_SALT: bytes = hashlib.sha256("ST-Proto".encode("utf-8")).digest()[:SALT_SIZE]
GCM_TAG_SIZE = 16

def derive_key(password: str, salt: bytes = APP_SALT) -> bytes:
    """Derive a 256-bit AES key from the shared room password using PBKDF2.

    The same password and salt always produce the same key, so all peers can
    derive it independently. Raises ValueError if the password is empty or not
    a string.
    """
    if not password or not isinstance(password, str):
        raise ValueError("Invalid password")

    key = hashlib.pbkdf2_hmac(hash_name="sha256", password=password.encode("utf-8"), salt=salt, iterations=PBKDF2_ITERATIONS, dklen=AES_KEY_SIZE)

    return key

def encrypt(key: bytes, plaintext: bytes, aad: bytes = b"") -> bytes:
    """Encrypt and authenticate ``plaintext`` with AES-256-GCM.

    A fresh random nonce is generated for every call and prepended to the
    result, so the output layout is: nonce (12 B) | ciphertext | tag (16 B).
    ``aad`` is authenticated but not encrypted; the receiver must pass the
    same value to ``decrypt``.
    """
    nonce = os.urandom(AES_NONCE_SIZE)

    aesgcm = AESGCM(key=key)

    encrypted = aesgcm.encrypt(nonce, plaintext, aad)
    return nonce + encrypted

class CryptoError(ValueError):
    """Raised when a payload cannot be decrypted or authenticated.

    It subclasses ValueError so receive loops that already drop malformed
    datagrams also drop forged or wrongly keyed ones instead of crashing.
    """

def decrypt(key: bytes, blob: bytes, aad: bytes = b"") -> bytes:
    """Verify and decrypt a blob produced by ``encrypt``.

    ``blob`` must be laid out as nonce (12 B) | ciphertext | tag (16 B), and
    ``aad`` must equal the value used when encrypting. Raises CryptoError if
    the blob is too short, the key is wrong, or the data or aad was altered.
    """
    if len(blob) < AES_NONCE_SIZE + GCM_TAG_SIZE:
        raise CryptoError("Payload is too short.")

    nonce, ciphertext = blob[:AES_NONCE_SIZE], blob[AES_NONCE_SIZE:]

    try:
        decrypted = AESGCM(key).decrypt(nonce, ciphertext, aad)
        return decrypted
    except InvalidTag as e:
        raise CryptoError("Invalid key or blob modified")

def _packet_aad(packet: Packet) -> bytes:
    """Pack the header fields that must be authenticated into 11 bytes of AAD.

    Covers msg_type, sequence, ack and window. payload_length and CRC32 are
    left out because ``pack_packet`` computes them after encryption, so they
    do not have their final values when ``seal_packet`` runs.
    """
    package = struct.pack("!BIIH", packet.msg_type, packet.sequence, packet.acknowledgement, packet.window_size)

    return package

def seal_packet(key: bytes, packet: Packet) -> Packet:
    """Return a copy of ``packet`` whose payload is encrypted with AES-256-GCM.

    Call it before ``pack_packet``. The header fields msg_type, sequence, ack
    and window are bound to the ciphertext as AAD, so tampering with them makes
    ``open_packet`` fail. The encrypted payload is 28 bytes longer than the
    original (nonce + tag). The input packet is not modified.

    Raises CryptoError if the encrypted payload would exceed MAX_PAYLOAD_SIZE,
    so the caller gets a clear error here instead of a failure in pack_packet.
    """
    if len(packet.payload) + AES_NONCE_SIZE + GCM_TAG_SIZE > MAX_PAYLOAD_SIZE:
        raise CryptoError(
            f"payload of {len(packet.payload)} bytes is too large to encrypt: "
            f"at most {MAX_PAYLOAD_SIZE - AES_NONCE_SIZE - GCM_TAG_SIZE} bytes fit "
            f"once the {AES_NONCE_SIZE + GCM_TAG_SIZE}-byte encryption overhead is added")
    aad = _packet_aad(packet)

    encrypted = encrypt(key, packet.payload, aad)

    return replace(packet, payload=encrypted)

def open_packet(key: bytes, packet: Packet) -> Packet:
    """Return a copy of ``packet`` with its payload decrypted and verified.

    Call it after ``unpack_packet``. Raises CryptoError if the key is wrong,
    the payload is too short or was modified, or any header field covered by
    the AAD (msg_type, sequence, ack, window) was changed in transit.
    """
    aad = _packet_aad(packet)
    origin_payload = decrypt(key, packet.payload, aad)
    return replace(packet, payload=origin_payload)