"""AES-256-GCM payload protection tests."""
import sys
from dataclasses import replace
from pathlib import Path
import unittest

# Ensure project root is in sys.path when executed directly
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common.constants import AES_KEY_SIZE, AES_NONCE_SIZE, MAX_PAYLOAD_SIZE
from common.crypto import (
    APP_SALT,
    GCM_TAG_SIZE,
    CryptoError,
    _packet_aad,
    decrypt,
    derive_key,
    encrypt,
    open_packet,
    seal_packet,
)
from common.protocol import HEADER, MsgType, Packet, pack_packet, unpack_packet

OVERHEAD = AES_NONCE_SIZE + GCM_TAG_SIZE


class KeyDerivationTests(unittest.TestCase):
    def test_same_password_gives_same_256_bit_key(self):
        self.assertEqual(derive_key("room-secret"), derive_key("room-secret"))
        self.assertEqual(len(derive_key("room-secret")), AES_KEY_SIZE)

    def test_different_passwords_give_different_keys(self):
        self.assertNotEqual(derive_key("room-secret"), derive_key("other"))

    def test_different_salts_give_different_keys(self):
        self.assertNotEqual(derive_key("room-secret"), derive_key("room-secret", b"x" * len(APP_SALT)))

    def test_invalid_passwords_are_rejected(self):
        for bad in ("", None, 123, b"bytes"):
            with self.assertRaises(ValueError, msg=repr(bad)):
                derive_key(bad)


class EncryptDecryptTests(unittest.TestCase):
    def setUp(self):
        self.key = derive_key("room-secret")

    def test_round_trip(self):
        blob = encrypt(self.key, b"hello world", b"aad")
        self.assertEqual(decrypt(self.key, blob, b"aad"), b"hello world")

    def test_empty_plaintext_round_trip(self):
        self.assertEqual(decrypt(self.key, encrypt(self.key, b"")), b"")

    def test_large_plaintext_round_trip(self):
        data = bytes(range(256)) * 200
        self.assertEqual(decrypt(self.key, encrypt(self.key, data)), data)

    def test_overhead_is_nonce_plus_tag(self):
        self.assertEqual(len(encrypt(self.key, b"abc")), 3 + OVERHEAD)

    def test_plaintext_does_not_appear_in_ciphertext(self):
        self.assertNotIn(b"secret message", encrypt(self.key, b"secret message"))

    def test_same_input_gives_different_output(self):
        self.assertNotEqual(encrypt(self.key, b"same"), encrypt(self.key, b"same"))

    def test_nonce_is_never_reused(self):
        nonces = {encrypt(self.key, b"same")[:AES_NONCE_SIZE] for _ in range(1000)}
        self.assertEqual(len(nonces), 1000)

    def test_wrong_key_is_rejected(self):
        blob = encrypt(self.key, b"hello")
        with self.assertRaises(CryptoError):
            decrypt(derive_key("wrong"), blob)

    def test_tampered_ciphertext_is_rejected(self):
        blob = bytearray(encrypt(self.key, b"hello"))
        blob[AES_NONCE_SIZE] ^= 1
        with self.assertRaises(CryptoError):
            decrypt(self.key, bytes(blob))

    def test_tampered_nonce_is_rejected(self):
        blob = bytearray(encrypt(self.key, b"hello"))
        blob[0] ^= 1
        with self.assertRaises(CryptoError):
            decrypt(self.key, bytes(blob))

    def test_tampered_tag_is_rejected(self):
        blob = bytearray(encrypt(self.key, b"hello"))
        blob[-1] ^= 1
        with self.assertRaises(CryptoError):
            decrypt(self.key, bytes(blob))

    def test_wrong_aad_is_rejected(self):
        with self.assertRaises(CryptoError):
            decrypt(self.key, encrypt(self.key, b"hello", b"a"), b"b")

    def test_truncated_blob_is_rejected(self):
        for blob in (b"", b"x" * (OVERHEAD - 1)):
            with self.assertRaises(CryptoError):
                decrypt(self.key, blob)

    def test_crypto_error_is_a_value_error_so_receive_loops_drop_it(self):
        self.assertTrue(issubclass(CryptoError, ValueError))


class PacketAadTests(unittest.TestCase):
    def setUp(self):
        self.packet = Packet(MsgType.CHAT_UNICAST, sequence=7, acknowledgement=3,
                             window_size=16, payload=b"x")

    def test_aad_is_11_bytes(self):
        self.assertEqual(len(_packet_aad(self.packet)), 11)

    def test_aad_ignores_payload(self):
        self.assertEqual(_packet_aad(self.packet), _packet_aad(replace(self.packet, payload=b"other")))

    def test_aad_changes_with_each_covered_field(self):
        base = _packet_aad(self.packet)
        for field, value in (("msg_type", MsgType.CHAT_BROADCAST), ("sequence", 8),
                             ("acknowledgement", 4), ("window_size", 17)):
            self.assertNotEqual(base, _packet_aad(replace(self.packet, **{field: value})), field)

    def test_aad_accepts_maximum_field_values(self):
        packet = Packet(MsgType.DISCONNECT, 0xFFFFFFFF, 0xFFFFFFFF, 0xFFFF)
        self.assertEqual(len(_packet_aad(packet)), 11)


class SealedPacketTests(unittest.TestCase):
    def setUp(self):
        self.key = derive_key("room-secret")
        self.packet = Packet(MsgType.CHAT_UNICAST, sequence=7, acknowledgement=3,
                             window_size=16, payload=b'{"token":"abc","message":"hi"}')

    def test_seal_open_round_trip(self):
        self.assertEqual(open_packet(self.key, seal_packet(self.key, self.packet)), self.packet)

    def test_round_trip_through_the_wire_format(self):
        wire = pack_packet(seal_packet(self.key, self.packet))
        self.assertEqual(open_packet(self.key, unpack_packet(wire)), self.packet)

    def test_seal_actually_encrypts(self):
        sealed = seal_packet(self.key, self.packet)
        self.assertNotEqual(sealed.payload, self.packet.payload)
        self.assertEqual(len(sealed.payload), len(self.packet.payload) + OVERHEAD)

    def test_wire_bytes_do_not_leak_payload(self):
        wire = pack_packet(seal_packet(self.key, self.packet))
        self.assertNotIn(b"token", wire[HEADER.size:])
        self.assertNotIn(b"message", wire[HEADER.size:])

    def test_seal_does_not_modify_the_input_packet(self):
        seal_packet(self.key, self.packet)
        self.assertEqual(self.packet.payload, b'{"token":"abc","message":"hi"}')

    def test_seal_keeps_header_fields(self):
        sealed = seal_packet(self.key, self.packet)
        self.assertEqual((sealed.msg_type, sealed.sequence, sealed.acknowledgement, sealed.window_size),
                         (self.packet.msg_type, self.packet.sequence,
                          self.packet.acknowledgement, self.packet.window_size))

    def test_two_seals_of_the_same_packet_differ(self):
        self.assertNotEqual(seal_packet(self.key, self.packet).payload,
                            seal_packet(self.key, self.packet).payload)

    def test_empty_payload_packets_such_as_heartbeat_are_protected(self):
        heartbeat = Packet(MsgType.HEARTBEAT)
        sealed = seal_packet(self.key, heartbeat)
        self.assertEqual(len(sealed.payload), OVERHEAD)
        self.assertEqual(open_packet(self.key, sealed), heartbeat)

    def test_largest_payload_that_still_fits_after_encryption_can_be_sent(self):
        biggest = MAX_PAYLOAD_SIZE - OVERHEAD
        packet = Packet(MsgType.FILE_DATA, payload=b"x" * biggest)
        sealed = seal_packet(self.key, packet)
        self.assertEqual(len(sealed.payload), MAX_PAYLOAD_SIZE)
        self.assertEqual(open_packet(self.key, unpack_packet(pack_packet(sealed))), packet)

    def test_payload_too_large_once_encrypted_is_rejected_with_a_clear_error(self):
        packet = Packet(MsgType.FILE_DATA, payload=b"x" * (MAX_PAYLOAD_SIZE - OVERHEAD + 1))
        with self.assertRaises(CryptoError) as ctx:
            seal_packet(self.key, packet)
        self.assertIn("too large", str(ctx.exception))

    def test_header_fields_are_bound_to_the_ciphertext(self):
        sealed = seal_packet(self.key, self.packet)
        for field, value in (("msg_type", MsgType.CHAT_BROADCAST), ("sequence", 8),
                             ("acknowledgement", 4), ("window_size", 17)):
            with self.assertRaises(CryptoError, msg=field):
                open_packet(self.key, replace(sealed, **{field: value}))

    def test_wrong_key_cannot_open_packet(self):
        sealed = seal_packet(self.key, self.packet)
        with self.assertRaises(CryptoError):
            open_packet(derive_key("wrong"), sealed)

    def test_unencrypted_packet_is_rejected(self):
        with self.assertRaises(CryptoError):
            open_packet(self.key, self.packet)

    def test_crc32_alone_does_not_stop_a_forged_packet(self):
        # An attacker can recompute CRC32 for a modified datagram, but cannot forge the GCM tag.
        sealed = seal_packet(self.key, self.packet)
        damaged = bytearray(sealed.payload)
        damaged[AES_NONCE_SIZE] ^= 1
        forged_wire = pack_packet(replace(sealed, payload=bytes(damaged)))  # CRC32 is valid again
        forged = unpack_packet(forged_wire)  # passes the integrity check
        with self.assertRaises(CryptoError):
            open_packet(self.key, forged)


if __name__ == "__main__":
    unittest.main()
