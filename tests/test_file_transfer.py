"""Real localhost UDP file transfers including selective packet/ACK drops."""

import hashlib
import os
import queue
import tempfile
import time
import unittest
from pathlib import Path

from client.reliable_file_transfer import FileTransferError, ReliableFileTransfer
from client.udp_stream_client import UDPStreamClient
from common.crypto import derive_key
from common.protocol import MsgType, Packet
from server.file_relay import ReliableFileRelay
from server.udp_streaming_server import InMemorySessionRegistry, Session, UDPStreamingServer


class FileTransferTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.registry = InMemorySessionRegistry()
        self.relay = ReliableFileRelay(self.registry)
        self.server = UDPStreamingServer(host='127.0.0.1', port=0,
                                         sessions=self.registry, file_handler=self.relay)
        self.relay.bind(self.server)
        self.server.start()
        self.clients = {}
        self.engines = {}
        self.received = {}
        for name in ('alice', 'bob'):
            client = UDPStreamClient(self.server.address, 'token-'+name,
                                     bind_address=('127.0.0.1', 0)).start()
            self.clients[name] = client
            self.registry.add(Session(name, client.token, client.local_address))
            received = []
            self.received[name] = received
            engine = ReliableFileTransfer(client, self.root/name,
                                          received_callback=received.append).start()
            self.engines[name] = engine

    def tearDown(self):
        for engine in self.engines.values():
            engine.stop()
        for client in self.clients.values():
            client.stop()
        self.server.stop()
        self.temp.cleanup()

    def source(self, name, blob):
        path = self.root/name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(blob)
        return path

    def assert_transfer(self, file_name, blob):
        source = self.source(file_name, blob)
        result = self.engines['alice'].send_file(source, 'bob', timeout=18)
        self.assertEqual(result.sha256, hashlib.sha256(blob).hexdigest())
        self.assertEqual(result.size, len(blob))
        self.assertTrue(self.received['bob'])
        destination = self.received['bob'][-1].path
        self.assertTrue(destination.is_relative_to(self.root/'bob'))
        self.assertEqual(destination.read_bytes(), blob)
        return result

    def test_text_binary_and_empty_files(self):
        self.assert_transfer('hello.txt', 'xin chào file UDP!'.encode())
        self.assert_transfer('picture.png', b'\x89PNG\r\n\x1a\n'+os.urandom(9011))
        self.assert_transfer('blank.pdf', b'')

    def test_lossy_network_and_chat_not_blocked(self):
        original_send_alice = self.clients['alice'].send_packet
        original_send_bob = self.clients['bob'].send_packet
        dropped_data, dropped_acks = set(), set()

        def alice_send(packet):
            if packet.msg_type == MsgType.FILE_DATA and packet.sequence % 9 == 2:
                if packet.sequence not in dropped_data:
                    dropped_data.add(packet.sequence)
                    return
            return original_send_alice(packet)

        def bob_send(packet):
            if packet.msg_type == MsgType.FILE_ACK and packet.acknowledgement % 11 == 4:
                if packet.acknowledgement not in dropped_acks:
                    dropped_acks.add(packet.acknowledgement)
                    return
            return original_send_bob(packet)

        self.clients['alice'].send_packet = alice_send
        self.clients['bob'].send_packet = bob_send
        source = self.source('random-data.bin', os.urandom(128*1024 + 29))
        handle = self.engines['alice'].send_file(source, 'bob', blocking=False)
        # Chat and file are dispatched into independent queues/worker paths.
        self.clients['alice'].send_broadcast('chat while file packets are lost')
        self.assertEqual(self.clients['bob'].message_queue.get(timeout=2)['message'],
                         'chat while file packets are lost')
        result = handle.wait(23)
        self.assertGreater(result.retransmissions, 0)
        self.assertTrue(dropped_data and dropped_acks)
        self.assertEqual(self.received['bob'][-1].path.read_bytes(), source.read_bytes())

    def test_duplicate_name_creates_unique_download(self):
        self.assert_transfer('same-name.txt', b'file one')
        self.assert_transfer('same-name.txt', b'file one')
        self.assertEqual(len(self.received['bob']), 2)
        self.assertNotEqual(self.received['bob'][0].path,
                            self.received['bob'][1].path)

    def test_reject_by_receiver(self):
        self.engines['bob'].accept_file = lambda sender, name, size: False
        path = self.source('rejected.bin', b'no')
        with self.assertRaises(FileTransferError):
            self.engines['alice'].send_file(path, 'bob', timeout=4)
        self.assertFalse(self.received['bob'])

    def test_pause_resume_in_run(self):
        original = self.clients['alice'].send_packet
        def slow_send(packet):
            if packet.msg_type == MsgType.FILE_DATA:
                time.sleep(0.002)
            return original(packet)
        self.clients['alice'].send_packet = slow_send
        path = self.source('resume.bin', os.urandom(96*1024))
        handle = self.engines['alice'].send_file(path, 'bob', blocking=False)
        handle.pause()
        time.sleep(0.1)
        self.assertFalse(handle.done)
        handle.resume()
        result = handle.wait(20)
        self.assertEqual(result.size, path.stat().st_size)
        self.assertEqual(self.received['bob'][-1].path.read_bytes(), path.read_bytes())

    def test_cancel(self):
        path = self.source('cancel.bin', os.urandom(96*1024))
        handle = self.engines['alice'].send_file(path, 'bob', blocking=False)
        handle.pause()
        handle.cancel()
        with self.assertRaises(FileTransferError):
            handle.wait(4)

    def test_spoofed_file_from_rogue_endpoint_is_dropped(self):
        import socket
        from common.protocol import pack_packet
        pkt = Packet(MsgType.FILE_OFFER, sequence=99, payload=b'{}')
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.sendto(pack_packet(pkt), self.server.address)
        time.sleep(0.1)
        self.assertFalse(self.received['bob'])
        self.assertFalse(self.relay._routes)


class EncryptedFileTransferTests(FileTransferTests):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.registry = InMemorySessionRegistry()
        self.relay = ReliableFileRelay(self.registry)
        key = derive_key('classroom-shared-password')
        self.server = UDPStreamingServer(host='127.0.0.1', port=0,
                                         sessions=self.registry, file_handler=self.relay,
                                         key=key)
        self.relay.bind(self.server)
        self.server.start()
        self.clients = {}
        self.engines = {}
        self.received = {}
        for name in ('alice', 'bob'):
            client = UDPStreamClient(self.server.address, 'token-'+name,
                                     bind_address=('127.0.0.1', 0), key=key).start()
            self.clients[name] = client
            self.registry.add(Session(name, client.token, client.local_address))
            received = []
            self.received[name] = received
            self.engines[name] = ReliableFileTransfer(client, self.root/name,
                                                      received_callback=received.append).start()


if __name__ == '__main__':
    unittest.main()
