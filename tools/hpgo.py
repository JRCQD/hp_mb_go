#!/usr/bin/env python3
"""Small command-line client for the hp_go wire protocol."""

from __future__ import annotations

import argparse
import random
import socket
import struct
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor


BROADCAST = 0
CREATE_TOPIC = 1
DELETE_TOPIC = 2
SUBSCRIBE = 3
MAX_TOPIC_SIZE = 255
MAX_PAYLOAD_SIZE = 1 << 20
HEADER_SIZE = 6


def encode_frame(message_type: int, topic: bytes, payload: bytes = b"") -> bytes:
    if len(topic) > MAX_TOPIC_SIZE:
        raise ValueError(f"topic exceeds {MAX_TOPIC_SIZE} bytes")
    if len(payload) > MAX_PAYLOAD_SIZE:
        raise ValueError(f"payload exceeds {MAX_PAYLOAD_SIZE} bytes")

    header = struct.pack("!BBI", message_type, len(topic), len(payload))
    return header + topic + payload


def add_connection_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--host", default="127.0.0.1", help="server host")
    parser.add_argument("--port", type=int, default=8080, help="server TCP port")
    parser.add_argument(
        "--timeout", type=float, default=5.0, help="socket timeout in seconds"
    )


def connect(args: argparse.Namespace) -> socket.socket:
    return socket.create_connection(
        (args.host, args.port), timeout=args.timeout
    )


def send_topic_command(args: argparse.Namespace, message_type: int) -> int:
    topic = args.topic.encode("utf-8")
    with connect(args) as connection:
        connection.sendall(encode_frame(message_type, topic))

    action = "create" if message_type == CREATE_TOPIC else "delete"
    print(f"sent {action} request for topic {args.topic!r}")
    return 0


def broadcast_worker(
    args: argparse.Namespace, topic: bytes, count: int, worker_index: int
) -> int:
    seed = None if args.seed is None else args.seed + worker_index
    generator = random.Random(seed)

    with connect(args) as connection:
        for _ in range(count):
            size = generator.randint(args.min_size, args.max_size)
            payload = generator.randbytes(size)
            connection.sendall(encode_frame(BROADCAST, topic, payload))

    return count


def broadcast(args: argparse.Namespace) -> int:
    topic = args.topic.encode("utf-8")
    workers = min(args.concurrency, args.messages)
    base, remainder = divmod(args.messages, workers)
    counts = [base + (index < remainder) for index in range(workers)]

    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [
            executor.submit(broadcast_worker, args, topic, count, index)
            for index, count in enumerate(counts)
        ]
        sent = sum(future.result() for future in futures)

    print(
        f"sent {sent} random broadcast messages to topic {args.topic!r} "
        f"with concurrency {workers}"
    )
    return 0


def receive_exact(connection: socket.socket, size: int) -> bytes:
    data = bytearray()
    while len(data) < size:
        chunk = connection.recv(size - len(data))
        if not chunk:
            raise ConnectionError("server closed the connection")
        data.extend(chunk)
    return bytes(data)


def receive_frame(connection: socket.socket) -> tuple[int, bytes, bytes]:
    header = receive_exact(connection, HEADER_SIZE)
    message_type, topic_size, payload_size = struct.unpack("!BBI", header)
    if payload_size > MAX_PAYLOAD_SIZE:
        raise ValueError(f"payload exceeds {MAX_PAYLOAD_SIZE} bytes")

    topic = receive_exact(connection, topic_size)
    payload = receive_exact(connection, payload_size)
    return message_type, topic, payload


def close_connections(
    connections: list[socket.socket], lock: threading.Lock, stop: threading.Event
) -> None:
    stop.set()
    with lock:
        active = list(connections)
    for connection in active:
        connection.close()


def subscribe_worker(
    args: argparse.Namespace,
    topic: bytes,
    connections: list[socket.socket],
    lock: threading.Lock,
    stop: threading.Event,
) -> int:
    connection = connect(args)
    connection.settimeout(None)
    with lock:
        connections.append(connection)

    received = 0
    try:
        connection.sendall(encode_frame(SUBSCRIBE, topic))
        while not stop.is_set() and (
            args.messages == 0 or received < args.messages
        ):
            message_type, message_topic, _ = receive_frame(connection)
            if message_type == BROADCAST and message_topic == topic:
                received += 1
        return received
    except OSError:
        if stop.is_set():
            return received
        raise
    finally:
        with lock:
            connections.remove(connection)
        connection.close()


def subscribe(args: argparse.Namespace) -> int:
    topic = args.topic.encode("utf-8")
    connections: list[socket.socket] = []
    lock = threading.Lock()
    stop = threading.Event()
    executor = ThreadPoolExecutor(max_workers=args.subscribers)
    futures = [
        executor.submit(subscribe_worker, args, topic, connections, lock, stop)
        for _ in range(args.subscribers)
    ]

    try:
        if args.duration > 0:
            time.sleep(args.duration)
            close_connections(connections, lock, stop)

        received = [future.result() for future in futures]
    except KeyboardInterrupt:
        close_connections(connections, lock, stop)
        print("subscription stopped", file=sys.stderr)
        return 130
    finally:
        close_connections(connections, lock, stop)
        executor.shutdown(wait=True)

    print(
        f"{args.subscribers} subscriber(s) received "
        f"{sum(received)} broadcast message(s)"
    )
    for index, count in enumerate(received, start=1):
        print(f"subscriber {index}: {count}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    create = commands.add_parser("create", help="create a topic")
    add_connection_options(create)
    create.add_argument("topic")
    create.set_defaults(handler=lambda args: send_topic_command(args, CREATE_TOPIC))

    delete = commands.add_parser("delete", help="delete a topic")
    add_connection_options(delete)
    delete.add_argument("topic")
    delete.set_defaults(handler=lambda args: send_topic_command(args, DELETE_TOPIC))

    send = commands.add_parser("broadcast", help="send random messages")
    add_connection_options(send)
    send.add_argument("topic")
    send.add_argument("--messages", type=int, default=100)
    send.add_argument("--concurrency", type=int, default=1)
    send.add_argument("--min-size", type=int, default=1, help="minimum payload size")
    send.add_argument("--max-size", type=int, default=1024, help="maximum payload size")
    send.add_argument("--seed", type=int, help="base random seed")
    send.set_defaults(handler=broadcast)

    subscribe_command = commands.add_parser(
        "subscribe", help="listen for broadcast messages"
    )
    add_connection_options(subscribe_command)
    subscribe_command.add_argument("topic")
    subscribe_command.add_argument("--subscribers", type=int, default=1)
    subscribe_command.add_argument(
        "--messages",
        type=int,
        default=0,
        help="messages per subscriber; 0 means run until interrupted",
    )
    subscribe_command.add_argument(
        "--duration",
        type=float,
        default=0,
        help="run duration in seconds; 0 means no duration limit",
    )
    subscribe_command.set_defaults(handler=subscribe)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "broadcast":
        if args.messages < 1:
            parser.error("--messages must be at least 1")
        if args.concurrency < 1:
            parser.error("--concurrency must be at least 1")
        if args.min_size < 0 or args.max_size < args.min_size:
            parser.error("payload size range is invalid")
        if args.max_size > MAX_PAYLOAD_SIZE:
            parser.error(f"--max-size cannot exceed {MAX_PAYLOAD_SIZE}")

    if args.command == "subscribe":
        if args.subscribers < 1:
            parser.error("--subscribers must be at least 1")
        if args.messages < 0:
            parser.error("--messages cannot be negative")
        if args.duration < 0:
            parser.error("--duration cannot be negative")

    try:
        return args.handler(args)
    except (OSError, ValueError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
