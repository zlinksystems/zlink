"""Raw TCP peer and process launcher for binding STREAM comparison cells."""

import json
import base64
from pathlib import Path
import select
import socket
import struct
import subprocess
import sys
import time


ROOT = Path(__file__).resolve().parents[2]
READY_TIMEOUT_SECONDS = 10  # Multi STREAM connect-ready default.
SEND_DRAIN_TIMEOUT_SECONDS = (
    int((ROOT / "bindings/cpp/perf/multi/stream_drain_timeout_ms.txt").read_text()) / 1000
)
MAX_FRAME_BYTES = 65536  # Existing STREAM comparison frame limit.


def serve(mode, endpoint, size):
    payload = base64.b64encode(bytes(
        (31 * i + 17 * (i // 251) + 29) % 256 for i in range(size)
    )).decode()
    with socket.create_connection(
            ("127.0.0.1", int(endpoint.rsplit(":", 1)[1])),
            READY_TIMEOUT_SECONDS) as peer:
        peer.sendall(struct.pack("!HI", 0, 5) + b"READY")
        peer.setblocking(False)
        incoming = bytearray()
        outgoing = bytearray()
        seen = 0
        while True:
            readable, writable, _ = select.select(
                [peer], [peer] if outgoing else [], [], 0.05)
            if peer in readable:
                chunk = peer.recv(65536)
                if not chunk:
                    if incoming or outgoing:
                        raise ValueError("peer closed with incomplete frame")
                    if seen == 0:
                        raise ValueError("peer received no frames")
                    return
                incoming.extend(chunk)
            while len(incoming) >= 6:
                header_size, body_size = struct.unpack("!HI", incoming[:6])
                if header_size or not 0 < body_size <= MAX_FRAME_BYTES:
                    raise ValueError("invalid STREAM frame")
                if len(incoming) < 6 + body_size:
                    break
                body = json.loads(incoming[6:6 + body_size])
                if (body["payload"] != payload
                        or body["runId"] != "binding-comparison"
                        or body["cellId"] != f"{mode}-{size}"
                        or body["resetSeq"] != "1"
                        or body["phase"] not in ("warmup", "measure")
                        or body["correlationId"] != f'{body["clientId"]}:{body["sequence"]}'):
                    raise ValueError("invalid canonical request")
                seen += 1
                if mode == "request":
                    reply = {key: body[key] for key in (
                        "runId", "cellId", "resetSeq", "phase", "clientId",
                        "sequence", "correlationId")}
                    reply.update(receivedTicks=str(time.time_ns()),
                                 clockDomainId="binding-peer-unix",
                                 payload=body["payload"])
                    encoded = json.dumps(reply, separators=(",", ":")).encode()
                    outgoing.extend(struct.pack("!HI", 0, len(encoded)))
                    outgoing.extend(encoded)
                del incoming[:6 + body_size]
            if peer in writable:
                del outgoing[:peer.send(outgoing)]


def command_for(language, binary):
    if language == "dotnet":
        return [str(binary)]
    if language == "node":
        return [str(binary), str(ROOT / "bindings/node/perf/comparison/client.js")]
    raise ValueError(f"unsupported language: {language}")


def run(language, binary, argv):
    mode, size, concurrency, warmup, duration = argv
    size, concurrency, warmup, duration = map(int, (size, concurrency, warmup, duration))
    if (mode not in ("send", "request") or size not in (1024, 4096)
            or concurrency < 1 or warmup < 0 or duration < 1):
        raise ValueError("invalid comparison cell")
    command = command_for(language, binary) + [
        mode, str(size), str(concurrency), str(warmup), str(duration)]
    client = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              text=True, bufsize=1)
    peer = None
    try:
        if not select.select([client.stdout], [], [], READY_TIMEOUT_SECONDS)[0]:
            raise TimeoutError("binding STREAM bind readiness deadline exceeded")
        endpoint = client.stdout.readline().strip()
        if not endpoint.startswith("tcp://127.0.0.1:"):
            raise RuntimeError(f"binding client did not bind: {endpoint}; {client.stderr.read()}")
        peer_command = [sys.executable, str(Path(__file__).resolve()), "--peer", mode,
                        endpoint, str(size)]
        peer = subprocess.Popen(peer_command, stderr=subprocess.PIPE, text=True)
        raw, error = client.communicate(
            timeout=warmup + duration + SEND_DRAIN_TIMEOUT_SECONDS
            + READY_TIMEOUT_SECONDS + 5)
        if client.returncode:
            raise RuntimeError(f"binding client failed: {error.strip()} {raw.strip()}")
        if peer.wait(timeout=SEND_DRAIN_TIMEOUT_SECONDS + 1):
            raise RuntimeError(f"raw peer failed: {peer.stderr.read()}")
        return raw, command
    finally:
        if client.poll() is None:
            client.kill()
            client.wait()
        if peer is not None and peer.poll() is None:
            peer.kill()
            peer.wait()


if __name__ == "__main__":
    if len(sys.argv) != 5 or sys.argv[1] != "--peer":
        raise SystemExit("usage: comparison.py --peer send|request endpoint size")
    serve(sys.argv[2], sys.argv[3], int(sys.argv[4]))
