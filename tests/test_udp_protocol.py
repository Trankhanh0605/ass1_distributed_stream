"""Wire-format validation for the UDP streaming protocol."""
import sys
from pathlib import Path
import unittest

# Ensure project root is in sys.path when executed directly
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common.protocol import HEADER, MAX_PAYLOAD_SIZE, MsgType, Packet, pack_packet, unpack_packet


class PacketTests(unittest.TestCase):
    def test_round_trip_and_header_size(self):
        packet = Packet(MsgType.CHAT_UNICAST, 0xFFFFFFFF, 12, 5, b"hello")
        encoded = pack_packet(packet)
        self.assertEqual(HEADER.size, 20)
        self.assertEqual(unpack_packet(encoded), packet)

    def test_corruption_truncation_and_bad_version_are_rejected(self):
        encoded = pack_packet(Packet(MsgType.CHAT_BROADCAST, payload=b"hello"))
        damaged = bytearray(encoded)
        damaged[-1] ^= 1
        wrong_version = bytearray(encoded)
        wrong_version[2] = 2
        for data in (encoded[:19], encoded[:-1], bytes(damaged), bytes(wrong_version), encoded + b"x"):
            with self.subTest(data=data):
                with self.assertRaises(ValueError):
                    unpack_packet(data)

    def test_field_bounds_and_datagram_limit(self):
        for packet in (Packet(MsgType.FILE_DATA, sequence=-1),
                       Packet(MsgType.FILE_DATA, window_size=65536),
                       Packet(MsgType.FILE_DATA, payload=b"x" * (MAX_PAYLOAD_SIZE + 1))):
            with self.subTest(packet=packet):
                with self.assertRaises(ValueError):
                    pack_packet(packet)
        self.assertEqual(len(pack_packet(Packet(MsgType.FILE_DATA, payload=b"x" * MAX_PAYLOAD_SIZE))), 65507)


if __name__ == "__main__":
    unittest.main()

