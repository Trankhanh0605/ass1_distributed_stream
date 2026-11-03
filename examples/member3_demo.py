"""Standalone localhost demo for Member 3's UDP file transfer (no GUI needed).

From the repository root:
    python -m examples.member3_demo --file /path/to/sample.pdf --loss 0.1 --secure
Without --file, generates a 128 KiB sample in a temporary directory.
"""

from __future__ import annotations

import argparse
import hashlib
import os
from pathlib import Path
import random
import tempfile

from client.reliable_file_transfer import ReliableFileTransfer
from client.udp_stream_client import UDPStreamClient
from common.crypto import derive_key
from common.protocol import MsgType
from server.file_relay import ReliableFileRelay
from server.udp_streaming_server import InMemorySessionRegistry, Session, UDPStreamingServer


def main():
    parser = argparse.ArgumentParser(description='Reliable UDP transfer through the real server file relay')
    parser.add_argument('--file', type=Path, help='path to a file to send')
    parser.add_argument('--loss', type=float, default=0.0,
                        help='simulate loss probability for FILE_DATA, e.g. 0.1')
    parser.add_argument('--secure', action='store_true', help='AES-GCM on all UDP packets')
    parser.add_argument('--output', type=Path, default=None,
                        help='folder in which Bob saves received files')
    args = parser.parse_args()
    if not 0 <= args.loss < 1:
        parser.error('--loss must be in [0, 1)')

    with tempfile.TemporaryDirectory(prefix='st-member3-demo-') as workspace:
        root = Path(workspace)
        source = args.file if args.file else root/'sample.bin'
        if not args.file:
            source.write_bytes(os.urandom(128*1024))
        output_dir = args.output or root/'downloads'
        print(f'[SOURCE] {source} | {source.stat().st_size:,} bytes', flush=True)
        print(f'[NETWORK] UDP file-data simulated loss={args.loss*100:.0f}% | AES={args.secure}', flush=True)
        key = derive_key('member3-demo-password') if args.secure else None
        sessions = InMemorySessionRegistry()
        relay = ReliableFileRelay(sessions)
        server = UDPStreamingServer('127.0.0.1', 0, sessions=sessions,
                                     file_handler=relay, key=key)
        relay.bind(server)
        server.start()
        alice = bob = sender = receiver = None
        try:
            alice = UDPStreamClient(server.address, 'alice-token',
                                    ('127.0.0.1', 0), key=key).start()
            bob = UDPStreamClient(server.address, 'bob-token',
                                  ('127.0.0.1', 0), key=key).start()
            sessions.add(Session('alice', alice.token, alice.local_address))
            sessions.add(Session('bob', bob.token, bob.local_address))
            completed = []
            receiver = ReliableFileTransfer(bob, output_dir,
                                             received_callback=completed.append).start()
            last_percent = {'value': -1}

            def progress(p):
                if p.direction == 'send':
                    percent = int(p.fraction*100)
                    if percent // 10 != last_percent['value'] // 10 or p.status == 'completed':
                        print(f'[PROGRESS] {percent:3d}% {p.status}', flush=True)
                        last_percent['value'] = percent

            sender = ReliableFileTransfer(alice, root/'alice',
                                          progress_callback=progress).start()
            if args.loss:
                rng = random.Random(1701)
                raw_send = alice.send_packet
                def lossy_send(packet):
                    if packet.msg_type == MsgType.FILE_DATA and rng.random() < args.loss:
                        return
                    return raw_send(packet)
                alice.send_packet = lossy_send
            result = sender.send_file(source, 'bob', timeout=90)
            assert completed, 'receiver did not publish completion'
            received = completed[-1]
            original = hashlib.sha256(source.read_bytes()).hexdigest()
            copied = hashlib.sha256(received.path.read_bytes()).hexdigest()
            assert result.sha256 == original == copied, 'SHA-256 mismatch'
            print('[SUCCESS] SHA-256 matches; file received without corruption.')
            print('[OUTPUT]', received.path)
            print('[RETRANSMISSIONS]', result.retransmissions)
            print('[ELAPSED]', f'{result.elapsed_seconds:.3f}s')
            if args.output is None:
                print('[NOTE] Demo files were in a temporary folder and are removed on exit; '
                      'use --output ./downloads to keep them.')
        finally:
            if sender is not None:
                sender.stop()
            if receiver is not None:
                receiver.stop()
            if alice is not None:
                alice.stop()
            if bob is not None:
                bob.stop()
            server.stop()


if __name__ == '__main__':
    main()
