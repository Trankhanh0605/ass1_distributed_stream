"""Member 5 QA harness: 10-20 simultaneous TCP logins and UDP broadcasts.

Run: python -m tests.simulate_clients --clients 10 --messages 3
Results are measurements from the local run, not a guaranteed benchmark.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import time
from client.client_core import ClientCore
from examples.member5_dev_server import DemoServer


def stress_test(count=10, messages=3, password=""):
    if not (1 <= count <= 20 and 1 <= messages <= 20):
        raise ValueError("Use 1-20 clients and 1-20 messages/client")
    server = DemoServer(tcp_port=0, udp_port=0, room_password=password).start()
    clients = [ClientCore("127.0.0.1", server.tcp_port, server.udp_port,
                          room_password=password) for _ in range(count)]
    t0 = time.monotonic()
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=count) as pool:
            jobs = [pool.submit(client.login, f"qa_{i:02d}")
                    for i, client in enumerate(clients)]
            for job in jobs:
                job.result(timeout=10)
        # The server sends roster updates concurrently; they may lag briefly.
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if all(len(client.get_online_users()) == count for client in clients):
                break
            time.sleep(0.05)
        roster_ready = sum(len(c.get_online_users()) == count for c in clients)
        with concurrent.futures.ThreadPoolExecutor(max_workers=count) as pool:
            jobs = [pool.submit(lambda c=client, k=i: [
                c.send_chat(f"load-{k}-{j}") for j in range(messages)])
                for i, client in enumerate(clients)]
            for job in jobs:
                job.result(timeout=10)
        # Observe and count distinct received messages, no assumptions about UDP reliability.
        received = [set() for _ in clients]
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            for idx, client in enumerate(clients):
                for event in client.drain_events(1000):
                    if event["type"] == "chat" and not event["outgoing"] and event["text"].startswith("load-"):
                        received[idx].add(event["text"])
            if all(len(messages_received) == (count - 1) * messages for messages_received in received):
                break
            time.sleep(0.04)
        expected = count * (count - 1) * messages
        actual = sum(map(len, received))
        return {"clients": count, "roster_ready": roster_ready,
                "broadcasts_sent": count * messages, "expected_deliveries": expected,
                "received_deliveries": actual,
                "delivery_percent": round(100 * actual / expected, 1) if expected else 100.0,
                "elapsed_seconds": round(time.monotonic() - t0, 2)}
    finally:
        with concurrent.futures.ThreadPoolExecutor(max_workers=count) as pool:
            list(pool.map(lambda c: c.disconnect(), clients))
        server.stop()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--clients", type=int, default=10)
    parser.add_argument("--messages", type=int, default=3)
    parser.add_argument("--room-password", default="")
    args = parser.parse_args()
    result = stress_test(args.clients, args.messages, args.room_password)
    for key, value in result.items():
        print(f"{key}: {value}")
    if result["roster_ready"] != result["clients"]:
        raise SystemExit("FAIL: some client rosters did not converge")


if __name__ == "__main__":
    main()
