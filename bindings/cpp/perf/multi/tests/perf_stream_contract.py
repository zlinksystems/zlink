#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0

import argparse
from contextlib import contextmanager
import os
from pathlib import Path
import select
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit


TIMEOUT = 8
SIZE = 16 * 1024
CLIENTS = 1
SHORT_DRAIN_MS = 300
STOP_REASON = "stream_stop_undelivered"
OVERFLOW_REASON = "stream_route_overflow"
TOKEN_PREFIX = "multi_server_error:stream_echo:"


def test_env(**overrides):
    # Run with explicit perf settings, independent of the caller's benchmark.
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(("PERF_", "CPP_PERF_STREAM_"))}
    return dict(env, PERF_MULTI_SERVER_BIND_PORT="0", PERF_TASKSET="0", **overrides)


@contextmanager
def process(command, **kwargs):
    with subprocess.Popen(command, start_new_session=True, **kwargs) as child:
        try:
            yield child
        finally:
            # The runner starts both fixture processes in this group.
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


def await_line(pipe, prefix):
    deadline = time.monotonic() + TIMEOUT
    line = bytearray()
    while True:
        remaining = deadline - time.monotonic()
        assert remaining > 0 and select.select([pipe], [], [], remaining)[0], (prefix, line)
        part = pipe.read(1)
        assert part, ("unexpected server stdout EOF", line)
        line += part
        if part == b"\n":
            if line.startswith(prefix):
                return line.decode().strip()
            line.clear()


def frame(sequence):
    header = struct.pack("!Q", sequence)
    return struct.pack("!HI", len(header), SIZE) + header + bytes([sequence % 251]) * SIZE


def read_trace(trace):
    return os.pread(trace.fileno(), os.fstat(trace.fileno()).st_size, 0)


def block_echo(peer, trace):
    # Pace the writes until a real native send returns a pending completion.
    deadline = time.monotonic() + TIMEOUT
    for sequence in range(512):
        peer.sendall(frame(sequence))
        events = b""
        while time.monotonic() < deadline:
            events = read_trace(trace)
            if b"b" in events:
                assert events == b"ra" * sequence + b"rb", events
                assert select.select([peer], [], [], 0)[0], "no unread TCP echoes"
                return sequence + 1
            if events.count(b"a") == sequence + 1:
                break
            time.sleep(0.002)
        else:
            raise AssertionError(("no echo submission", sequence, events))
    raise AssertionError("no TCP backpressure")


def read_echo(peer, expected, deadline):
    echo = bytearray()
    while len(echo) < len(expected):
        remaining = deadline - time.monotonic()
        assert remaining > 0, "echo read timed out"
        peer.settimeout(remaining)
        part = peer.recv(len(expected) - len(echo))
        assert part, "peer closed mid-echo"
        echo += part
    assert echo == expected, ("echo bytes or order differ", echo[:14], expected[:14])


def check_fifo(child, peer, trace, blocked_count):
    total = blocked_count + CLIENTS + 16
    peer.sendall(b"".join(frame(sequence) for sequence in range(blocked_count, total)))
    # The peer has queued more frames than the bound while the pending echo
    # still owns its slot. Observe the stalled receiver across a poll interval.
    time.sleep(0.4)
    paused_count = read_trace(trace).count(b"r")
    print(f"target={CLIENTS} at_backpressure={blocked_count} while_unread={paused_count} sent={total}",
          flush=True)
    assert paused_count == blocked_count, "server received beyond its full FIFO"

    deadline = time.monotonic() + TIMEOUT
    for sequence in range(total):
        read_echo(peer, frame(sequence), deadline)
    resumed_count = read_trace(trace).count(b"r")
    assert resumed_count == total
    child.stdin.write(b"STOP\n")
    assert child.wait(TIMEOUT) == 0, child.stderr.read()
    print(f"resumed={resumed_count} ordered_byte_exact_echoes={total} server_exit=0")


def check_drain(child, trace, drain_ms, interrupted):
    started = time.monotonic()
    child.stdin.write(b"STOP\n")
    try:
        status = child.wait(drain_ms / 1000 + 3)
    except subprocess.TimeoutExpired as error:
        raise AssertionError(f"server did not exit after the {drain_ms} ms drain") from error
    elapsed = time.monotonic() - started
    stderr = child.stderr.read().decode().splitlines()
    print(f"drain_ms={drain_ms} elapsed={elapsed:.3f}s server_exit={status} stderr={stderr}",
          flush=True)
    token = TOKEN_PREFIX + STOP_REASON
    assert status != 0
    assert elapsed >= drain_ms / 1000
    assert stderr[:1] == [token] and stderr.count(token) == 1
    if interrupted:
        assert b"i" in read_trace(trace), "the deadline wait did not receive EINTR"
        print("deadline wait returned EINTR and the server reported the pending echo")


def server_contract(args, directory):
    with (directory / "trace").open("w+b") as trace:
        env = test_env(
            PERF_MULTI_CLIENTS=str(CLIENTS), PERF_MULTI_ALLOW_MANUAL_SOCKET_OVERRIDES="1",
            PERF_CTX_AUTO_HWM_ENABLE="0", PERF_MULTI_SNDHWM=str(SIZE),
            PERF_MULTI_SNDBUF="4096", LD_PRELOAD=str(args.trace_library),
            CPP_PERF_STREAM_TRACE_FD=str(trace.fileno()),
        )
        drain_ms = SHORT_DRAIN_MS
        if args.case == "stop-default":
            drain_ms = int(args.drain_file.read_text())
        elif args.case.startswith("stop"):
            env["PERF_MULTI_SERVER_SHUTDOWN_TIMEOUT_MS"] = str(drain_ms)
        if args.case == "stop-eintr":
            env["CPP_PERF_STREAM_INTERRUPT_DEADLINE"] = "1"

        command = [args.server, "current", "tcp", str(SIZE)]
        with process(command, env=env, pass_fds=(trace.fileno(),), bufsize=0,
                     stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
            ready = await_line(child.stdout, b"READY,tcp://")
            endpoint = urlsplit(ready.split(",", 1)[1])
            assert endpoint.port > 0
            with socket.socket() as peer:
                peer.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
                peer.settimeout(TIMEOUT)
                peer.connect((endpoint.hostname, endpoint.port))
                child.stdin.write(f"START,{SIZE}\n".encode())
                started = await_line(child.stdout, b"SERVER_START_READY,")
                assert started == f"SERVER_START_READY,{SIZE}", started
                blocked_count = block_echo(peer, trace)
                if args.case == "fifo":
                    check_fifo(child, peer, trace, blocked_count)
                else:
                    print(f"unread peer caused backpressured echo {blocked_count}", flush=True)
                    check_drain(child, trace, drain_ms, args.case == "stop-eintr")


def fixture_server(size):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        print(f"READY,tcp://127.0.0.1:{listener.getsockname()[1]}", flush=True)
        assert sys.stdin.readline().strip() == f"START,{size}"
        print(f"SERVER_START_READY,{size}", flush=True)
        assert sys.stdin.readline().strip() == "STOP"
        if os.environ["CPP_PERF_STREAM_RUNNER_CASE"] == "runner-server-token" and size == "64":
            print(TOKEN_PREFIX + STOP_REASON + " extra", file=sys.stderr)
            print(TOKEN_PREFIX + OVERFLOW_REASON, file=sys.stderr)
            print(TOKEN_PREFIX + STOP_REASON, file=sys.stderr)
            return 1
    return 0


def fixture_client(size):
    assert sys.argv.count("--completion-wait-ms") == 1
    assert sys.argv[sys.argv.index("--completion-wait-ms") + 1] == "500"
    print(f"CLIENT_READY,{size}", flush=True)
    assert sys.stdin.readline().strip() == f"START,{size}"
    if os.environ["CPP_PERF_STREAM_RUNNER_CASE"] == "runner-server-token":
        for metric in ("throughput", "bandwidth", "latency", "latency_p95", "latency_p99"):
            print(f"RESULT,current,STREAM,tcp,{size},{metric},1", flush=True)
    else:
        print(TOKEN_PREFIX + OVERFLOW_REASON, file=sys.stderr)
    return 19 if size == "64" else 0


def runner_contract(args, directory):
    for name, fixture in (("comp_src_stream_server", "fixture-server"),
                          ("perf_stream_client", "fixture-client")):
        path = directory / name
        # Embed the active Python interpreter so CTest and the fixtures agree.
        path.write_text(f"#!{sys.executable}\nimport runpy, sys\n"
                        f"sys.argv.insert(1, {fixture!r})\n"
                        f"runpy.run_path({str(Path(__file__).resolve())!r}, run_name='__main__')\n")
        path.chmod(0o700)

    server_token = args.case == "runner-server-token"
    report = directory / "report.txt"
    env = test_env(PERF_TRANSPORTS="tcp", PERF_STREAM_MSG_SIZES="64,256" if server_token else "64",
                   PERF_MULTI_CLIENTS="1", PERF_DISABLE_RESOURCE_METRICS="1",
                   PERF_DEBUG_TRANSITIONS="1", CPP_PERF_STREAM_RUNNER_CASE=args.case)
    command = [sys.executable, "-B", args.runner, "STREAM", "--build-dir", directory,
               "--runs", "1", "--duration", "1", "--latency-duration", "1",
               "--result-file", report]
    with process(command, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                 text=True) as runner:
        output, _ = runner.communicate(timeout=20)
        print(output, end="", flush=True)
        assert runner.returncode == 1

    lines = report.read_text().splitlines()
    failures = [line for line in lines if line.startswith("- STREAM current ")]
    raw = [line for line in lines if line.startswith("FAIL,")]
    if server_token:
        assert failures == [f"- STREAM current tcp 64B: {OVERFLOW_REASON}"], failures
        assert raw == [f"FAIL,current,STREAM,tcp,64,{OVERFLOW_REASON}"], raw
        assert output.splitlines().count(raw[0]) == 1
        assert not any(line.startswith("RESULT,current,STREAM,tcp,64,") for line in lines)
        assert sum(line.startswith("RESULT,current,STREAM,tcp,256,") for line in lines) == 5
    else:
        assert TOKEN_PREFIX + OVERFLOW_REASON in output
        assert len(failures) == 1 and failures[0].startswith(
            "- STREAM current tcp 64B: non_zero_exit_19"), failures
        assert OVERFLOW_REASON not in failures[0], failures
        assert not raw, raw


def main():
    if sys.argv[1] == "fixture-server":
        return fixture_server(sys.argv[-1])
    if sys.argv[1] == "fixture-client":
        return fixture_client(sys.argv[sys.argv.index("--sizes") + 1])

    parser = argparse.ArgumentParser()
    parser.add_argument("case", choices=("fifo", "stop-short", "stop-default", "stop-eintr",
                                         "runner-server-token", "runner-client-only"))
    parser.add_argument("--server", type=Path)
    parser.add_argument("--trace-library", type=Path)
    parser.add_argument("--drain-file", type=Path)
    parser.add_argument("--runner", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="cpp-perf-stream-") as temporary:
        check = runner_contract if args.case.startswith("runner-") else server_contract
        check(args, Path(temporary))
    return 0


if __name__ == "__main__":
    sys.exit(main())
