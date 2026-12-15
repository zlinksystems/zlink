#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0

"""Run against the .NET multi binary with the suite's Core runtime."""

import argparse
import array
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import os
from pathlib import Path
import platform
from queue import Empty, Queue
import select
import socket
import struct
import subprocess
import sys
import tempfile
from threading import Thread
import time

SIZE = 64
TIMEOUT = 10
STOP_TOKEN = b"__zlink_perf_stop__"
DEFAULT_PROJECT = Path(__file__).resolve().parents[1] / "multi" / "Zlink.BindingBench.Multi"
PRESSURE_HEADER = b"pressure-header"
PRESSURE_BODY = bytes(range(256)) * 4096
SIOCOUTQ = 0x5411  # Linux TCP bytes queued on the sender

# The test owns the TCP peer so it stays connected and unread even after
# the runner's client process exits. This stand-in drives the START protocol.
STOP_DRAIN_CLIENT = """#!/usr/bin/env bash
set -euo pipefail
while [[ "$1" != --endpoint ]]; do shift; done
printf '%s\n' "$2" >&"${STREAM_TEST_CLIENT_FD}"
read -r connected <&"${STREAM_TEST_CLIENT_FD}"
printf 'CLIENT_READY,64\n'
read -r start
[[ "$start" == START,64 ]]
printf '%s\n' "$start" >&"${STREAM_TEST_CLIENT_FD}"
read -r status <&"${STREAM_TEST_CLIENT_FD}"
printf 'multi_server_error:stream_echo:stream_route_overflow\n' >&2
exit "$status"
"""


def packet(header, body):
    return struct.pack("!HI", len(header), len(body)) + header + body


class Server:
    def __init__(self, binary, clients=1, trace=None, ready_audit=None):
        self.stderr = tempfile.TemporaryFile()
        env = dict(os.environ, PERF_MULTI_CLIENTS=str(clients),
                   PERF_MULTI_CONTROL_FILE="", PERF_MULTI_SERVER_BIND_PORT="0",
                   PERF_DEBUG="1", PERF_MULTI_PRINT_AUTO_HWM_DETAIL="1")
        descriptors = ()
        if trace:
            env.update(trace.environment(clients))
            descriptors = (trace.event_writer,)
        if ready_audit:
            env.update(LD_AUDIT=str(ready_audit), STREAM_TEST_TRACE_FD="1")
        self.process = subprocess.Popen(
            ["dotnet", str(binary), "--multi-server", "STREAM", "tcp", str(SIZE)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.stderr,
            pass_fds=descriptors, env=env,
        )
        self.output = Queue()
        self.lines = []
        self.output_reader = Thread(target=self.read_output, daemon=True)
        self.output_reader.start()

    def read_output(self):
        for line in self.process.stdout:
            self.output.put(line.rstrip(b"\r\n"))
        self.output.put(None)

    def __enter__(self):
        return self

    def __exit__(self, kind, value, traceback):
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait()
        self.output_reader.join()
        if kind:
            for line in self.lines:
                print(line.decode())
            while not self.output.empty():
                line = self.output.get_nowait()
                if line is not None:
                    print(line.decode())
            self.stderr.seek(0)
            print(self.stderr.read().decode())
        self.process.stdin.close()
        self.process.stdout.close()
        self.stderr.close()

    def line(self, prefix):
        deadline = time.monotonic() + TIMEOUT
        while True:
            try:
                line = self.output.get(timeout=max(0, deadline - time.monotonic()))
            except Empty as error:
                raise AssertionError(f"waiting for {prefix!r}") from error
            assert line is not None, (prefix, self.process.poll())
            self.lines.append(line)
            if line.startswith(prefix):
                return line.decode()

    def endpoint(self):
        return self.line(b"READY,").removeprefix("READY,tcp://")

    def start(self):
        self.signal(f"START,{SIZE}")
        self.await_start_ack()

    def await_start_ack(self):
        assert self.line(b"SERVER_START_READY,") == f"SERVER_START_READY,{SIZE}"
        assert any(line.startswith(b"AUTO_HWM_DETAIL,")
                   and b",label=server-connected," in line for line in self.lines), self.lines

    def signal(self, command):
        self.process.stdin.write(command.encode() + b"\n")
        self.process.stdin.flush()

    @staticmethod
    def peer(endpoint, pressure=False):
        host, port = endpoint.rsplit(":", 1)
        peer = socket.socket()
        peer.settimeout(TIMEOUT)
        if pressure:
            peer.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32 * 1024)
        peer.connect((host, int(port)))
        return peer


def receive(peer, count):
    data = bytearray()
    while len(data) < count:
        block = peer.recv(count - len(data))
        assert block, (len(data), count)
        data.extend(block)
    return bytes(data)


def framing_and_stop_token(binary):
    with Server(binary, clients=2) as server, ExitStack() as peers:
        endpoint = server.endpoint()
        peer = peers.enter_context(server.peer(endpoint))
        marker_peer = peers.enter_context(server.peer(endpoint))
        server.start()
        # Split the frame prefix, header, and body over writes. Coalesce later
        # frames, including one with an empty header, into a single write.
        first = packet(bytes(range(256)) * 255 + bytes(range(255)), b"body\x00")
        second = packet(b"", bytes(range(256)) * 4)
        third = packet(b"header\x00", b"")
        for start, end in zip((0, 1, 4, 6, len(first) - 2),
                              (1, 4, 6, len(first) - 2, len(first))):
            peer.sendall(first[start:end])
            if end < len(first):
                marker = packet(b"marker", struct.pack("!I", end))
                marker_peer.sendall(marker)
                assert receive(marker_peer, len(marker)) == marker
                assert not select.select([peer], [], [], 0)[0], ("incomplete frame echoed", end)
        peer.sendall(second + third)
        expected = first + second + third
        assert receive(peer, len(expected)) == expected
        peer.sendall(packet(b"stop", STOP_TOKEN))
        assert peer.recv(1) == b"", "stop token must not echo"
        assert server.process.wait(TIMEOUT) == 0
    print("PASS framing boundaries, FIFO and wire stop token")


def ready_gate(binary, audit):
    with Server(binary, clients=2, ready_audit=audit) as server:
        endpoint = server.endpoint()
        with server.peer(endpoint) as first:
            server.signal(f"START,{SIZE}")
            early_frame = packet(b"ready", b"wait for the second connection")
            first.sendall(early_frame)
            if audit:
                server.line(b"STREAM_TEST_READY")
            with server.peer(endpoint):
                server.await_start_ack()
                if audit:
                    # Monitor and RecvPacket writes share the ACK's pipe.
                    assert server.lines.count(b"STREAM_TEST_READY") == 2, server.lines
                    assert b"STREAM_TEST_RECV" not in server.lines, "received before ACK"
                    server.line(b"STREAM_TEST_RECV")
                assert receive(first, len(early_frame)) == early_frame
                server.signal("STOP")
                assert first.recv(1) == b""
                assert server.process.wait(TIMEOUT) == 0
    if audit:
        print("PASS both CONNECTION_READY events and connected snapshot precede ACK and receive")
    else:
        print("SKIP ready event ordering: requires Linux glibc LD_AUDIT")
    print("PASS two-peer startup, connected Auto-HWM snapshot, ACK and echo")


def stop(binary):
    with Server(binary) as server, server.peer(server.endpoint()) as peer:
        server.start()
        final = packet(b"last", b"client completes before runner STOP")
        peer.sendall(final)
        assert receive(peer, len(final)) == final
        server.signal("STOP")
        assert peer.recv(1) == b"", "echo after runner STOP"
        assert server.process.wait(TIMEOUT) == 0

    with Server(binary) as server, server.peer(server.endpoint()) as peer:
        server.start()
        peer.sendall(packet(b"", STOP_TOKEN) + packet(b"late", b"after wire STOP"))
        assert peer.recv(1) == b"", "packet after wire STOP was echoed"
        assert server.process.wait(TIMEOUT) == 0
    print("PASS runner STOP after client completion, wire STOP closes ingress, exit 0")


class Trace:
    def __init__(self, stack, library):
        self.library = library
        self.events, self.event_writer = os.pipe()
        for descriptor in (self.events, self.event_writer):
            stack.callback(os.close, descriptor)
        self.log = bytearray()

    def environment(self, clients):
        return dict(PERF_MULTI_ALLOW_MANUAL_SOCKET_OVERRIDES="1",
                    PERF_CTX_AUTO_HWM_ENABLE="0",
                    PERF_MULTI_SNDHWM=str(len(PRESSURE_BODY)),
                    PERF_MULTI_RCVHWM=str(len(PRESSURE_BODY) * (clients + 1)),
                    PERF_MULTI_SNDBUF="4096", PERF_MULTI_RCVBUF="65536",
                    LD_AUDIT=str(self.library),
                    STREAM_TEST_TRACE_FD=str(self.event_writer))

    def read(self, timeout):
        if not select.select([self.events], [], [], timeout)[0]:
            return b""
        events = os.read(self.events, 4096)
        self.log.extend(events)
        return events

    def wait_for(self, predicate):
        deadline = time.monotonic() + TIMEOUT
        while not predicate(self.log):
            assert self.read(max(0, deadline - time.monotonic())), bytes(self.log)


def fifo_state(events):
    pending = peak = 0
    for event in events:
        if event == ord("r"):
            pending += 1
            peak = max(peak, pending)
        elif event == ord("a"):
            assert pending > 0, bytes(events)
            pending -= 1
    return pending, peak


def send_burst(peer, frames):
    import fcntl

    peer.sendall(b"".join(frames))
    unacked = array.array("i", [0])
    deadline = time.monotonic() + TIMEOUT
    while True:
        fcntl.ioctl(peer, SIOCOUTQ, unacked)
        if unacked[0] == 0:
            return
        assert time.monotonic() < deadline, "producer's TCP data not acknowledged"


def block_head(peer, trace, frames):
    for index, frame in enumerate(frames):
        peer.sendall(frame)
        trace.wait_for(lambda events: b"b" in events or events.count(b"a") > index)
        if b"b" in trace.log:
            first_block = trace.log.index(b"b")
            assert fifo_state(trace.log[:first_block])[0] == 1, bytes(trace.log)
            return index, first_block
    raise AssertionError(("no backpressure with peer reads paused", bytes(trace.log)))


def pressure(binary, audit, clients, verify_bound):
    with ExitStack() as stack:
        trace = Trace(stack, audit)
        server = stack.enter_context(Server(binary, clients=clients, trace=trace))
        endpoint = server.endpoint()
        peer = stack.enter_context(server.peer(endpoint, pressure=True))
        for _ in range(clients - 1):
            stack.enter_context(server.peer(endpoint))
        server.start()

        # Deliberately exceed the raw client's one-outstanding contract while
        # the reader is stopped. Distinct IDs let the echo check detect replays.
        frames = [packet(PRESSURE_HEADER + struct.pack("!I", index), PRESSURE_BODY)
                  for index in range(9)]
        index, first_block = block_head(peer, trace, frames)
        assert len(frames) - index - 1 >= clients, "burst must exceed remaining FIFO room"
        producer = stack.enter_context(ThreadPoolExecutor(max_workers=1))
        burst = producer.submit(send_burst, peer, frames[index + 1:])

        # Keep the reader stopped until the dispatcher enters a completion-only
        # wait. TCP backpressure may hold part of the burst until echo reads resume.
        trace.wait_for(lambda events: b"p" in events or b"o" in events
                       or (verify_bound and fifo_state(events)[1] > clients))
        _, peak = fifo_state(trace.log)
        if verify_bound:
            assert peak <= clients, (
                f"FIFO peak pending={peak} exceeds capacity={clients}", bytes(trace.log))
            assert trace.log.count(b"r") < len(frames), (
                "burst fully consumed before completion-only wait")
        assert b"o" not in trace.log, ("registered POLLOUT", bytes(trace.log))
        full_wait = trace.log.index(b"p", first_block + 1)
        before_wait = trace.log[:full_wait]
        pending_at_wait, _ = fifo_state(before_wait)
        if verify_bound:
            assert pending_at_wait == clients, (
                f"completion-only wait with FIFO pending={pending_at_wait}, capacity={clients}",
                bytes(before_wait))
            assert trace.log[first_block + 1:full_wait] == b"r" * (clients - 1), bytes(trace.log)

        for index, frame in enumerate(frames):
            assert receive(peer, len(frame)) == frame, f"echo {index} changed or reordered"
        burst.result()
        server.signal("STOP")
        assert peer.recv(1) == b"", "duplicate or trailing echo"
        assert server.process.wait(TIMEOUT) == 0
        trace.read(0)

        first_writable = trace.log.index(b"w", first_block + 1)
        first_admitted = trace.log.index(b"a", first_block + 1)
        assert first_admitted > first_writable, bytes(trace.log)
        assert trace.log.count(b"r") == trace.log.count(b"a") == len(frames)
        assert b"o" not in trace.log, ("registered POLLOUT", bytes(trace.log))
        if verify_bound:
            assert trace.log.index(b"r", full_wait) > first_admitted, bytes(trace.log)
            pending, peak = fifo_state(trace.log)
            assert pending == 0 and peak <= clients, bytes(trace.log)
        print(f"target={clients} pending at wait={pending_at_wait} "
              f"peak pending={fifo_state(trace.log)[1]} trace={bytes(trace.log)!r}", flush=True)


def stop_drain(project, configuration, audit, directory, client_status, timeout_ms):
    clients = 1
    fixture = directory / "stream-client"
    fixture.write_text(STOP_DRAIN_CLIENT)
    fixture.chmod(0o700)
    runner = project.parent / "run_benchmarks.sh"
    with ExitStack() as stack:
        trace = Trace(stack, audit)
        control, client_control = socket.socketpair()
        stack.enter_context(control)
        stack.enter_context(client_control)
        control.settimeout(TIMEOUT)
        messages = stack.enter_context(control.makefile("rb"))
        env = dict(os.environ, **trace.environment(clients))
        env.pop("PERF_MULTI_SERVER_SHUTDOWN_TIMEOUT_MS", None)
        env.update(PERF_CONFIGURATION=configuration, PERF_STREAM_CLIENT=str(fixture),
                   STREAM_TEST_CLIENT_FD=str(client_control.fileno()), PERF_TASKSET="0",
                   PERF_MULTI_SERVER_BIND_PORT="0")
        command = ["bash", str(runner), "--reuse-build", "--pattern", "STREAM",
                   "--transports", "tcp", "--msg-sizes", str(SIZE), "--clients", str(clients),
                   "--runs", "1", "--duration", "1", "--latency-duration", "1",
                   "--results-dir", str(directory)]
        if timeout_ms is not None:
            command += ["--server-shutdown-timeout-ms", str(timeout_ms)]
        runner_log = stack.enter_context((directory / "runner.log").open("w+"))
        process = stack.enter_context(subprocess.Popen(
            command, stdout=runner_log, stderr=subprocess.STDOUT, env=env,
            pass_fds=(client_control.fileno(), trace.event_writer),
            start_new_session=True))
        try:
            client_control.close()
            endpoint = messages.readline().decode().strip()
            assert endpoint.startswith("tcp://"), endpoint
            peer = stack.enter_context(Server.peer(endpoint.removeprefix("tcp://"), pressure=True))
            control.sendall(b"connected\n")
            assert messages.readline() == f"START,{SIZE}\n".encode()
            frames = [packet(PRESSURE_HEADER, PRESSURE_BODY)] * 9
            _, first_block = block_head(peer, trace, frames)
            trace.wait_for(lambda events: b"p" in events)
            started = time.monotonic()
            control.sendall(f"{client_status}\n".encode())
            assert process.wait(TIMEOUT * 2) == 1
            elapsed = time.monotonic() - started
            trace.read(0)
            assert b"a" not in trace.log[first_block + 1:], bytes(trace.log)
        finally:
            if process.poll() is None:
                os.killpg(process.pid, 9)
                process.wait()

    report, = (directory / "multi" / "report").glob("*.txt")
    report_lines = report.read_text().splitlines()
    server_log = directory / "multi" / "tmp" / f"stream_tcp_{SIZE}_server_run1.log"
    reason = "stream_stop_undelivered"
    diagnostic = f"multi_server_error:stream_echo:{reason}"
    failure = f"- STREAM current tcp {SIZE}B: {reason}"
    raw = f"FAIL,current,STREAM,tcp,{SIZE},{reason}"
    failures = [line for line in report_lines if line.startswith("- STREAM current ")]
    raw_lines = [line for line in report_lines if line.startswith("FAIL,")]
    diagnostics = [line for line in server_log.read_text().splitlines()
                   if line.startswith("multi_server_error:")]
    runner_output = (directory / "runner.log").read_text().splitlines()
    print(f"client exit={client_status} drain_ms={timeout_ms} elapsed={elapsed:.3f}s "
          f"trace={bytes(trace.log)!r} failures={failures} raw={raw_lines} "
          f"server diagnostics={diagnostics}", flush=True)
    assert failures == [failure], report
    assert raw_lines == [raw] and runner_output.count(raw) == 1, report
    assert diagnostics == [diagnostic], server_log
    assert "STREAM server exited with status 1" in runner_output
    effective_ms = int(next(line.rsplit(" ", 1)[1] for line in report_lines
                            if line.startswith("- stream_drain_timeout_ms: ")))
    if timeout_ms is not None:
        assert effective_ms == timeout_ms
    assert elapsed >= effective_ms / 1000, (elapsed, effective_ms)


def build_audit(library):
    source = Path(__file__).with_name("multi_stream_audit.c")
    subprocess.run(["cc", "-std=gnu11", "-Wall", "-Wextra", "-Werror", "-shared",
                    "-fPIC", "-I", str(source.resolve().parents[4] / "core/include"),
                    "-o", str(library), str(source)], check=True)


def run_pressure(binary, audit, bounded):
    if audit is None:
        name = "bounded" if bounded else "backpressure"
        print(f"SKIP {name}: requires Linux glibc LD_AUDIT")
        return
    for clients in ((1, 3) if bounded else (3,)):
        pressure(binary, audit, clients, bounded)
    print("PASS " + ("target-sized FIFO stalls and resumes TCP ingress" if bounded
                     else "completion-only BACKPRESSURED → WRITABLE → admission, no loss or duplicates"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", type=Path, default=DEFAULT_PROJECT)
    parser.add_argument("--configuration", default="Release")
    parser.add_argument("checks", nargs="*")
    args = parser.parse_args()
    binary = args.project / "bin" / args.configuration / "net8.0" / "Zlink.BindingBench.Multi.dll"
    with tempfile.TemporaryDirectory() as temporary:
        audit = None
        needs_audit = not args.checks or {
            "ready", "bounded", "backpressure", "stop-drain",
            "stop-drain-client-error", "stop-drain-default",
        }.intersection(args.checks)
        if needs_audit and sys.platform == "linux" and platform.libc_ver()[0] == "glibc":
            audit = Path(temporary) / "stream-audit.so"
            build_audit(audit)
        run_checks(args, parser, binary, audit, Path(temporary))


def run_checks(args, parser, binary, audit, temporary):
    def check_stop_drain(client_status, timeout_ms):
        if audit is None:
            print("SKIP STOP drain: requires Linux glibc LD_AUDIT")
            return
        directory = temporary / f"stop-drain-{client_status}-{timeout_ms}"
        directory.mkdir()
        stop_drain(args.project.resolve(), args.configuration, audit, directory,
                   client_status, timeout_ms)
        print("PASS runner records STOP drain failure in Failures and raw FAIL")

    checks = {
        "framing": lambda: framing_and_stop_token(binary),
        "ready": lambda: ready_gate(binary, audit),
        "stop": lambda: stop(binary),
        "bounded": lambda: run_pressure(binary, audit, bounded=True),
        "backpressure": lambda: run_pressure(binary, audit, bounded=False),
        "stop-drain": lambda: check_stop_drain(0, 300),
        "stop-drain-client-error": lambda: check_stop_drain(19, 300),
    }
    default_checks = tuple(checks)
    checks["stop-drain-default"] = lambda: check_stop_drain(19, None)
    for name in args.checks or default_checks:
        if name not in checks:
            parser.error(f"unknown check {name!r}; choose from {', '.join(checks)}")
        checks[name]()


if __name__ == "__main__":
    main()
