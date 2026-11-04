"""Real localhost UDP file transfers including selective packet/ACK drops."""

import hashlib
import json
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

    # ---- Fault injection: zero-byte, lost FILE_COMPLETE, bad/duplicate ACKs ----

    def record_sends(self, name):
        """Record every packet a client sends (after any earlier wrapper)."""
        sent = []
        original = self.clients[name].send_packet
        def recording_send(packet):
            sent.append(packet)
            return original(packet)
        self.clients[name].send_packet = recording_send
        return sent

    def test_zero_byte_file_sends_no_file_data(self):
        alice_sent = self.record_sends('alice')
        result = self.assert_transfer('empty.txt', b'')
        self.assertEqual(result.size, 0)
        self.assertEqual(result.sha256, hashlib.sha256(b'').hexdigest())
        self.assertNotIn(MsgType.FILE_DATA, [p.msg_type for p in alice_sent])
        self.assertEqual(self.received['bob'][-1].path.stat().st_size, 0)

    def _drop_first_completion_ok(self):
        original = self.clients['bob'].send_packet
        stats = {'ok_sent': 0, 'ok_dropped': 0}
        def bob_send(packet):
            if packet.msg_type == MsgType.FILE_COMPLETE:
                if json.loads(packet.payload).get('status') == 'OK':
                    stats['ok_sent'] += 1
                    if not stats['ok_dropped']:
                        stats['ok_dropped'] += 1
                        return None  # the receiver's first confirmation is lost
            return original(packet)
        self.clients['bob'].send_packet = bob_send
        return stats

    def _assert_recovers_from_lost_completion_ok(self, file_name, blob):
        stats = self._drop_first_completion_ok()
        alice_sent = self.record_sends('alice')
        self.assert_transfer(file_name, blob)
        checks = [p for p in alice_sent if p.msg_type == MsgType.FILE_COMPLETE
                  and json.loads(p.payload).get('status') == 'CHECK']
        self.assertEqual(stats['ok_dropped'], 1)
        self.assertGreaterEqual(len(checks), 1, 'sender never retried with CHECK')
        self.assertGreaterEqual(stats['ok_sent'], 2, 'receiver never re-confirmed')
        # The repeated confirmation must not save or announce the file twice.
        self.assertEqual(len(self.received['bob']), 1)
        self.assertEqual(len(list((self.root/'bob').iterdir())), 1)

    def test_lost_completion_ok_is_reconfirmed_after_check(self):
        self._assert_recovers_from_lost_completion_ok('final.bin', os.urandom(20*1024 + 7))

    def test_lost_completion_ok_for_zero_byte_file(self):
        self._assert_recovers_from_lost_completion_ok('empty.log', b'')

    def test_duplicate_and_unsent_acks_through_relay(self):
        """End-to-end: duplicated and premature ACKs do not corrupt the transfer.

        ScriptedSenderTests below checks the exact sender state transitions.
        """
        chunks = 64
        blob = os.urandom(chunks * 1024)
        last = chunks - 1
        alice_data = []
        original_alice = self.clients['alice'].send_packet
        def alice_send(packet):
            if packet.msg_type == MsgType.FILE_DATA:
                alice_data.append(packet.sequence)
            return original_alice(packet)
        self.clients['alice'].send_packet = alice_send

        original_bob = self.clients['bob'].send_packet
        injected = {'duplicates': 0, 'unsent_ack': None}
        def bob_send(packet):
            result = original_bob(packet)
            if packet.msg_type == MsgType.FILE_ACK:
                original_bob(packet)  # every ACK is duplicated
                injected['duplicates'] += 1
                if injected['unsent_ack'] is None:
                    # ACK the last chunk long before the sender has sent it.
                    injected['unsent_ack'] = last in alice_data
                    original_bob(Packet(MsgType.FILE_ACK, sequence=packet.sequence,
                                        acknowledgement=last,
                                        window_size=packet.window_size,
                                        payload=packet.payload))
            return result
        self.clients['bob'].send_packet = bob_send

        progress = []
        self.engines['alice'].progress_callback = progress.append
        self.assert_transfer('acks.bin', blob)

        self.assertIs(injected['unsent_ack'], False, 'last chunk was already sent')
        self.assertGreaterEqual(injected['duplicates'], chunks)
        sending = [p.completed_bytes for p in progress if p.direction == 'send']
        self.assertEqual(sending, sorted(sending), 'progress went backwards')
        self.assertTrue(all(0 <= b <= len(blob) for b in sending), sending)
        self.assertEqual(sending[-1], len(blob))

    def test_spoofed_file_from_rogue_endpoint_is_dropped(self):
        import socket
        from common.protocol import pack_packet
        pkt = Packet(MsgType.FILE_OFFER, sequence=99, payload=b'{}')
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.sendto(pack_packet(pkt), self.server.address)
        time.sleep(0.1)
        self.assertFalse(self.received['bob'])
        self.assertFalse(self.relay._routes)


class _ScriptedUDP:
    """Fake UDPStreamClient: the test plays the relay/receiver by hand."""

    def __init__(self):
        self.token = 'token-alice'
        self.file_queue = queue.Queue()
        self.sent = queue.Queue()

    def send_packet(self, packet):
        self.sent.put(packet)

    def next_sent(self, kind, timeout=2.0):
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise AssertionError(f'sender never sent {kind!r}')
            try:
                packet = self.sent.get(timeout=remaining)
            except queue.Empty:
                continue
            if packet.msg_type == kind:
                return packet


class ScriptedSenderTests(unittest.TestCase):
    """Deterministic checks of the sender's ACK filtering, without a network."""

    CHUNKS = 8

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.blob = os.urandom(self.CHUNKS * 1024)
        self.path = Path(self.temp.name) / 'scripted.bin'
        self.path.write_bytes(self.blob)
        self.udp = _ScriptedUDP()
        self.progress = []
        self.engine = ReliableFileTransfer(self.udp, Path(self.temp.name) / 'dl',
                                           progress_callback=self.progress.append).start()
        self.addCleanup(self.engine.stop)

    def ack(self, fid, index):
        self.udp.file_queue.put(Packet(MsgType.FILE_ACK, sequence=fid,
                                       acknowledgement=index, window_size=16))

    def acked_bytes(self):
        values = [p.completed_bytes for p in self.progress
                  if p.direction == 'send' and p.status == 'sending']
        return max(values, default=0)

    def test_unsent_and_duplicate_acks_are_ignored(self):
        handle = self.engine.send_file(self.path, 'bob', blocking=False)
        fid = self.udp.next_sent(MsgType.FILE_OFFER).sequence
        self.udp.file_queue.put(Packet(MsgType.FILE_ACCEPT, sequence=fid, window_size=16))
        # Initial congestion window is 2: chunks 0 and 1 are in flight.
        sent = {self.udp.next_sent(MsgType.FILE_DATA).sequence for _ in range(2)}
        self.assertEqual(sent, {0, 1})

        self.ack(fid, self.CHUNKS - 1)  # ACK for a chunk that was never sent
        self.ack(fid, 0xffffffff)       # ACK for an index outside the file
        time.sleep(0.15)
        self.assertEqual(self.acked_bytes(), 0, 'unsent chunk counted as delivered')

        self.ack(fid, 0)
        self.ack(fid, 0)  # duplicate
        self.ack(fid, 0)  # duplicate
        deadline = time.monotonic() + 2
        while self.acked_bytes() == 0 and time.monotonic() < deadline:
            time.sleep(0.01)
        time.sleep(0.15)  # give the duplicates time to be (wrongly) counted
        self.assertEqual(self.acked_bytes(), 1024, 'duplicate ACK counted twice')

        # Play a well-behaved receiver for the rest of the transfer.
        acked = {0}
        deadline = time.monotonic() + 10
        while not handle.done and time.monotonic() < deadline:
            try:
                packet = self.udp.sent.get(timeout=0.05)
            except queue.Empty:
                continue
            if packet.msg_type == MsgType.FILE_DATA:
                acked.add(packet.sequence)
                self.ack(fid, packet.sequence)
            elif packet.msg_type == MsgType.FILE_COMPLETE:
                self.assertEqual(acked, set(range(self.CHUNKS)),
                                 'CHECK sent before every chunk was really ACKed')
                body = json.dumps({'transfer_id': fid, 'status': 'OK',
                                   'sha256': hashlib.sha256(self.blob).hexdigest()})
                self.udp.file_queue.put(Packet(MsgType.FILE_COMPLETE, sequence=fid,
                                               payload=body.encode()))
        result = handle.wait(1)
        self.assertEqual(result.size, len(self.blob))
        self.assertEqual(self.acked_bytes(), len(self.blob))

    def test_completion_ok_with_wrong_digest_is_not_accepted(self):
        empty = Path(self.temp.name) / 'empty.bin'
        empty.write_bytes(b'')
        self.engine.completion_retries = 2
        handle = self.engine.send_file(empty, 'bob', blocking=False)
        fid = self.udp.next_sent(MsgType.FILE_OFFER).sequence
        self.udp.file_queue.put(Packet(MsgType.FILE_ACCEPT, sequence=fid, window_size=16))
        self.udp.next_sent(MsgType.FILE_COMPLETE)  # CHECK
        forged = json.dumps({'transfer_id': fid, 'status': 'OK', 'sha256': '0' * 64})
        self.udp.file_queue.put(Packet(MsgType.FILE_COMPLETE, sequence=fid,
                                       payload=forged.encode()))
        with self.assertRaises(FileTransferError):
            handle.wait(5)  # gives up after completion_retries CHECKs


class EngineConfigurationTests(unittest.TestCase):
    """The constructor rejects settings that would break the retry logic."""

    def test_rejects_non_positive_retry_counts(self):
        for field in ('max_retries', 'offer_retries', 'completion_retries'):
            for bad in (0, -1, 1.5, True, None):
                with self.subTest(field=field, value=bad), self.assertRaises(ValueError):
                    ReliableFileTransfer(object(), **{field: bad})

    def test_rejects_invalid_window_and_size(self):
        for kwargs in ({'recv_window': 0}, {'recv_window': 65536},
                       {'max_file_size': -1}):
            with self.subTest(**kwargs), self.assertRaises(ValueError):
                ReliableFileTransfer(object(), **kwargs)

    def test_accepts_minimal_valid_configuration(self):
        engine = ReliableFileTransfer(object(), max_retries=1, offer_retries=1,
                                      completion_retries=1, recv_window=1,
                                      max_file_size=0)
        self.assertEqual((engine.offer_retries, engine.completion_retries), (1, 1))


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
