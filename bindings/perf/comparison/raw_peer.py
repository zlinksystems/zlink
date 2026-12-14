#!/usr/bin/env python3
"""One validating STREAM peer for all binding comparison clients."""
import argparse
import base64
import json
from pathlib import Path
import select
import socket
import struct
import time


def canonical(size):
    return base64.b64encode(bytes(
        (31 * i + 17 * (i // 251) + 29) % 256 for i in range(size)
    )).decode()


def validate(body, language, mode, size, expected_payload=None):
    if body == {"stop": True} and language == "cpp":
        return None
    keys = ("runId", "cellId", "resetSeq", "phase", "clientId",
            "sequence", "correlationId", "payload")
    if not isinstance(body, dict) or any(key not in body for key in keys):
        raise ValueError("missing request field")
    expected_payload = canonical(size) if expected_payload is None else expected_payload
    if (type(body["clientId"]) is not int or body["clientId"] < 0
            or any(type(body[key]) is not str or not body[key]
                   for key in keys if key != "clientId")
            or body["cellId"] != f"{mode}-{len(expected_payload) if language == 'cpp' else size}"
            or body["resetSeq"] != ("0" if language == "java" else "1")
            or body["phase"] not in ("warmup", "measure")
            or body["correlationId"] != f'{body["clientId"]}:{body["sequence"]}'
            or body["payload"] != expected_payload):
        raise ValueError("invalid canonical request")
    if language in ("cpp", "dotnet", "node"):
        expected = "binding-cpp" if language == "cpp" else "binding-comparison"
        if body["runId"] != expected:
            raise ValueError("invalid run identity")
    elif language == "java" and not body["runId"].startswith("binding-java-"):
        raise ValueError("invalid run identity")
    elif language == "kotlin" and body["runId"] != "binding-kotlin":
        raise ValueError("invalid run identity")
    if language == "cpp" and body.get("clockDomainId") != "binding-cpp-steady":
        raise ValueError("invalid clock domain")
    return body


def serve(language, mode, port, size, lifetime_seconds, duration_seconds=None, metrics_path=None):
    deadline = time.monotonic() + lifetime_seconds
    expected_payload = canonical(size)
    measure_start = None
    cpu_start = None
    measured_frames = 0
    measured_bytes = 0
    measurement = None

    def finish_measurement():
        nonlocal measurement
        if metrics_path is None or measurement is not None:
            return
        if measure_start is None:
            raise ValueError("peer received no measurement frames")
        wall = time.monotonic() - measure_start
        measurement = {
            "peerMeasurementSeconds": wall,
            "peerCpuCores": (time.process_time() - cpu_start) / wall,
            "peerFramesReceived": measured_frames,
            "peerBytesReceived": measured_bytes,
            "peerFramesPerSecond": measured_frames / wall,
            "peerBytesPerSecond": measured_bytes / wall,
        }
        Path(metrics_path).write_text(json.dumps(measurement) + "\n")

    with socket.socket() as peer:
        peer.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        while True:
            try:
                peer.connect(("127.0.0.1", port))
                break
            except ConnectionRefusedError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.001)
        peer.sendall(struct.pack("!HI", 0, 5) + b"READY")
        peer.setblocking(False)
        incoming, outgoing = bytearray(), bytearray()
        seen = 0
        while time.monotonic() < deadline:
            readable, writable, _ = select.select(
                [peer], [peer] if outgoing else [], [], 0.05)
            if readable:
                chunk = peer.recv(65536)
                if not chunk:
                    if incoming or outgoing or seen == 0:
                        raise ValueError("peer closed with incomplete or absent frames")
                    finish_measurement()
                    return
                incoming.extend(chunk)
            while len(incoming) >= 6:
                channel, length = struct.unpack("!HI", incoming[:6])
                if channel or not 0 < length <= 65536:
                    raise ValueError("invalid STREAM frame")
                if len(incoming) < 6 + length:
                    break
                body = json.loads(incoming[6:6 + length])
                del incoming[:6 + length]
                request = validate(body, language, mode, size, expected_payload)
                if request is None:
                    if incoming or outgoing or seen == 0:
                        raise ValueError("invalid stop boundary")
                    finish_measurement()
                    return
                seen += 1
                if (metrics_path is not None and request["phase"] == "measure"
                        and measurement is None):
                    if measure_start is None:
                        measure_start = time.monotonic()
                        cpu_start = time.process_time()
                    if time.monotonic() - measure_start < duration_seconds:
                        measured_frames += 1
                        measured_bytes += 6 + length
                if mode == "request":
                    reply = {key: request[key] for key in (
                        "runId", "cellId", "resetSeq", "phase", "clientId",
                        "sequence", "correlationId")}
                    reply.update(receivedTicks=str(time.monotonic_ns()),
                                 clockDomainId=("binding-cpp-steady" if language == "cpp"
                                                else "binding-peer-unix"),
                                 payload=request["payload"])
                    encoded = json.dumps(reply, separators=(",", ":")).encode()
                    outgoing.extend(struct.pack("!HI", 0, len(encoded)) + encoded)
            if writable:
                del outgoing[:peer.send(outgoing)]
            if (measure_start is not None and measurement is None
                    and time.monotonic() - measure_start >= duration_seconds):
                finish_measurement()
        raise TimeoutError("raw peer lifetime exceeded")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("language", choices=("cpp", "dotnet", "node", "java", "kotlin"))
    parser.add_argument("mode", choices=("send", "request"))
    parser.add_argument("port", type=int)
    parser.add_argument("size", type=int, choices=(1024, 4096))
    parser.add_argument("lifetime_seconds", type=float)
    parser.add_argument("duration_seconds", type=float)
    parser.add_argument("metrics_path", type=Path)
    args = parser.parse_args()
    serve(args.language, args.mode, args.port, args.size, args.lifetime_seconds,
          args.duration_seconds, args.metrics_path)


if __name__ == "__main__":
    main()
