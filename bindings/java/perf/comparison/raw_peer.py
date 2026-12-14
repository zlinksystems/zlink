#!/usr/bin/env python3
"""Separate raw TCP peer for the Java binding comparison cell."""
import argparse
import base64
import json
import socket
import struct
import time


def frames(connection, mode, deadline):
    connection.settimeout(0.05)
    connection.sendall(struct.pack("!HI", 0, 5) + b"READY")
    pending = bytearray()
    while time.monotonic() < deadline:
        try:
            chunk = connection.recv(65536)
        except socket.timeout:
            continue
        if not chunk:
            if pending:
                raise ValueError("truncated STREAM frame")
            return
        pending.extend(chunk)
        while len(pending) >= 6:
            channel, length = struct.unpack_from("!HI", pending)
            if channel or not 0 < length <= 65536:
                raise ValueError("invalid STREAM frame")
            if len(pending) < 6 + length:
                break
            request = json.loads(pending[6:6 + length])
            del pending[:6 + length]
            required = ("runId", "cellId", "resetSeq", "phase", "clientId",
                        "sequence", "correlationId", "payload")
            if any(key not in request for key in required):
                raise ValueError("missing request field")
            if (any(not isinstance(request[key], str) or not request[key]
                    for key in required if key != "clientId")
                    or type(request["clientId"]) is not int
                    or request["clientId"] < 0
                    or request["phase"] not in ("warmup", "measure")):
                raise ValueError("invalid request identity")
            payload = base64.b64decode(request["payload"], validate=True)
            if not payload or any(byte != (31 * i + 17 * (i // 251) + 29) & 255
                                  for i, byte in enumerate(payload)):
                raise ValueError("invalid canonical payload")
            if mode == "send":
                continue
            reply = {key: request[key] for key in required}
            reply["receivedTicks"] = str(time.monotonic_ns())
            reply["clockDomainId"] = "binding-java-peer"
            body = json.dumps(reply, separators=(",", ":")).encode()
            connection.sendall(struct.pack("!HI", 0, len(body)) + body)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("port", type=int)
    parser.add_argument("mode", choices=("send", "request"))
    parser.add_argument("lifetime_ms", type=int)
    args = parser.parse_args()
    deadline = time.monotonic() + args.lifetime_ms / 1000
    with socket.socket() as connection:
        connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        while True:
            try:
                connection.connect(("127.0.0.1", args.port))
                break
            except ConnectionRefusedError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.001)
        frames(connection, args.mode, deadline)


if __name__ == "__main__":
    main()
