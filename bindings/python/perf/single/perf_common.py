import argparse
import math
import os
import sys
import time
from pathlib import Path

import zlink

PERF_DIR = Path(__file__).resolve().parent.parent
if str(PERF_DIR) not in sys.path:
    sys.path.insert(0, str(PERF_DIR))

from perf_metrics import (
    HEADER_MAGIC,
    HEADER_SIZE,
    LatencySampler,
    SINGLE_ONE_WAY_BATCH_HELP,
    SINGLE_REQREP_BATCH_BY_SIZE,
    SINGLE_REQREP_BATCH_HELP,
    _HEADER_UNPACK_FROM,
    benchmark_run_id,
    configure_tls_client,
    configure_tls_server,
    env_int,
    new_payload,
    print_result_lines,
    resolve_single_connect_ready_timeout_ms,
    result_metrics,
    stamp_payload,
    transport_endpoint,
)

_MEASUREMENT_PART_COUNT = 1 if os.environ.get("PERF_PART_COUNT") == "1" else 2
WARMUP_NS = 1_000_000_000
MANUAL_OVERRIDES = "PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES"


def parse_single_args(argv, *, pattern, reqrep=False):
    parser = argparse.ArgumentParser(prog=f"perf_{pattern.lower()}.py")
    parser.add_argument("--transport", default="tcp", type=str.lower)
    parser.add_argument(
        "--duration", type=float,
        default=os.environ.get("PERF_SINGLE_DURATION_SECONDS") or "5",
    )
    parser.add_argument("--msg-size", type=int, default=256)
    batch_help = SINGLE_REQREP_BATCH_HELP if reqrep else SINGLE_ONE_WAY_BATCH_HELP
    parser.add_argument(
        "--batch", type=int, default=os.environ.get("PERF_SINGLE_BATCH") or None,
        help=f"override via --batch or PERF_SINGLE_BATCH ({batch_help})",
    )
    args = parser.parse_args(argv)
    if not math.isfinite(args.duration) or args.duration <= 0:
        parser.error("--duration must be finite and > 0")
    if args.msg_size < HEADER_SIZE:
        parser.error(f"--msg-size must be >= {HEADER_SIZE}")
    if reqrep and args.msg_size not in SINGLE_REQREP_BATCH_BY_SIZE:
        parser.error(f"unsupported REQREP message size: {args.msg_size}")
    if args.batch is None:
        if reqrep:
            args.batch = SINGLE_REQREP_BATCH_BY_SIZE[args.msg_size]
        else:
            args.batch = min(1024, max(1, (4 * 1024 * 1024) // args.msg_size))
    elif args.batch < 1:
        parser.error("--batch must be >= 1")
    return args


def measurement_parts(payload):
    return (payload,) if _MEASUREMENT_PART_COUNT == 1 else (payload, b"")


def perf_context():
    io_threads = int(os.environ.get("PERF_IO_THREADS") or "1")
    if io_threads <= 0:
        raise ValueError("PERF_IO_THREADS must be greater than zero")
    ctx = zlink.create_context()
    try:
        ctx.options.io_threads = io_threads
        max_sockets = env_int("PERF_MAX_SOCKETS", 0)
        if max_sockets > 0:
            ctx.options.max_sockets = max_sockets
        ctx.options.auto_hwm_enabled = False
    except zlink.ConfigError:
        ctx.close()
        raise
    return ctx


def resolve_single_recv_timeout_ms(*, pubsub=False):
    name = "PERF_SINGLE_RCVTIMEO_MS"
    if pubsub and os.environ.get("PERF_SINGLE_PUBSUB_RCVTIMEO_MS"):
        name = "PERF_SINGLE_PUBSUB_RCVTIMEO_MS"
    timeout_ms = env_int(name, 200)
    if not 1 <= timeout_ms <= 2_147_483_647:
        raise ValueError(f"{name} must be in 1..2147483647 ms")
    return timeout_ms


def apply_single_socket_options(*sockets, receive_timeout_ms, manual_overrides):
    send_hwm = recv_hwm = 0
    if manual_overrides:
        hwm = env_int("PERF_SINGLE_HWM", 0)
        send_hwm = env_int("PERF_SINGLE_SNDHWM", hwm)
        recv_hwm = env_int("PERF_SINGLE_RCVHWM", hwm)
        if env_int("PERF_SINGLE_SNDBUF", -1) != -1 or env_int("PERF_SINGLE_RCVBUF", -1) != -1:
            raise ValueError("Python socket options do not expose SNDBUF or RCVBUF")
    send_timeout_ms = env_int("PERF_SINGLE_SNDTIMEO_MS", 200)
    for sock in sockets:
        options = sock.options
        options.linger_ms = 0
        options.tcp_no_delay = True
        options.send_high_water_mark = send_hwm
        options.receive_high_water_mark = recv_hwm
        options.send_timeout_ms = send_timeout_ms
        options.receive_timeout_ms = receive_timeout_ms


def _wait_connection_ready(monitor, sock, event_mask):
    deadline = time.monotonic_ns() + resolve_single_connect_ready_timeout_ms() * 1_000_000
    events = zlink.create_poll_events(2)
    with zlink.create_poller() as poller:
        poller.add_monitor(monitor, zlink.PollEventFlag.POLLIN, 0)
        # Polling the socket also lets Core process connection commands.
        poller.add_socket(sock, zlink.PollEventFlag.POLLIN, 1)
        while (remaining := deadline - time.monotonic_ns()) > 0:
            ready = poller.wait(events, (remaining + 999_999) // 1_000_000)
            for index in range(ready):
                if events.slot(index) == 0:
                    event = monitor.recv(flags=zlink.RecvFlags.DONT_WAIT)
                    if event is not None and event.event & event_mask:
                        return
    raise TimeoutError("timed out waiting for socket CONNECTION_READY")


def connect_pair(binder, connector, args, prefix, *, receive_timeout_ms=None):
    if receive_timeout_ms is None:
        receive_timeout_ms = resolve_single_recv_timeout_ms()
    manual_overrides = os.environ.get(MANUAL_OVERRIDES) == "1"
    apply_single_socket_options(
        binder, connector, receive_timeout_ms=receive_timeout_ms, manual_overrides=manual_overrides,
    )
    transport = args.transport
    endpoint = transport_endpoint(transport, prefix)
    configure_tls_server(binder, transport)
    configure_tls_client(connector, transport)
    mask = zlink.MonitorEventMask.CONNECTION_READY
    with binder.monitor_open(mask) as bound, connector.monitor_open(mask) as connected:
        binder.bind(endpoint)
        connector.connect(endpoint)
        _wait_connection_ready(bound, binder, mask)
        _wait_connection_ready(connected, connector, mask)

    bound_hwm = (binder.options.send_high_water_mark, binder.options.receive_high_water_mark)
    connected_hwm = (
        connector.options.send_high_water_mark, connector.options.receive_high_water_mark
    )
    if bound_hwm != connected_hwm:
        raise RuntimeError(f"single socket HWM mismatch: {bound_hwm} and {connected_hwm}")
    if not manual_overrides and bound_hwm != (0, 0):
        raise RuntimeError(f"expected single socket HWM (0, 0), got {bound_hwm}")
    print(f"SOCKET_OPTIONS,{bound_hwm[0]},{bound_hwm[1]},{args.batch}", file=sys.stderr, flush=True)


def receive_batch(recv_into, storage, count):
    """Receive the entire submitted batch using one caller-owned storage object."""
    for index in range(count):
        if index and recv_into(storage, flags=zlink.RecvFlags.DONT_WAIT):
            yield storage
            continue
        # A TCP batch may still be arriving when the current readable run ends.
        recv_into(storage, flags=zlink.RecvFlags.NONE)
        yield storage


class SingleMeasurement:
    def __init__(self, args):
        self.args = args
        self.run_id = benchmark_run_id()
        self.payload = new_payload(args.msg_size)
        self.header = bytearray(HEADER_SIZE)
        self.sampler = LatencySampler(max(0, env_int("PERF_SINGLE_LATENCY_SAMPLE_CAP", 1_000_000)))

    def stamp(self, phase, sequence):
        return stamp_payload(self.payload, phase, run_id=self.run_id, seq=sequence)

    def _read_header(self, parts, phase):
        if len(parts) != _MEASUREMENT_PART_COUNT or (len(parts) == 2 and len(parts[1])):
            return None
        payload = parts[0]
        if len(payload) != self.args.msg_size:
            return None
        if isinstance(payload, (bytes, memoryview)):
            buffer = payload
        else:
            if payload.read_into(self.header) != HEADER_SIZE:
                return None
            buffer = self.header
        magic, run_id, actual_phase, size, _, sent_ns = _HEADER_UNPACK_FROM(buffer, 0)
        if (
            magic != HEADER_MAGIC or run_id != self.run_id
            or actual_phase != phase or size != self.args.msg_size
        ):
            return None
        return sent_ns

    def record(self, parts, completed_ns, deadline_ns):
        sent_ns = self._read_header(parts, phase=1)
        if sent_ns is None or completed_ns >= deadline_ns:
            return False
        self.sampler.add(max(0, completed_ns - sent_ns) if sent_ns > 0 else 0)
        return True

    def run(self, pattern, batch):
        sequence = 1
        for phase, elapsed_ns in ((0, WARMUP_NS), (1, int(self.args.duration * 1_000_000_000))):
            deadline_ns = time.monotonic_ns() + elapsed_ns
            while time.monotonic_ns() < deadline_ns:
                batch(phase, sequence, deadline_ns)
                sequence += self.args.batch

        if not self.sampler.count:
            raise RuntimeError(f"{pattern} benchmark did not receive any active message")
        metrics = result_metrics(
            count=self.sampler.count,
            msg_size=self.args.msg_size,
            elapsed_s=self.args.duration,
            latency_sampler=self.sampler,
        )
        print_result_lines(pattern, self.args.transport, self.args.msg_size, metrics)


def run_one_way(pattern, args, submit, recv_into, storage, *, routing_probe=False):
    measurement = SingleMeasurement(args)
    if routing_probe:
        # A single routed send/receive verifies the route before warmup.
        submit(measurement_parts(measurement.stamp(0, 0)))
        recv_into(storage, flags=zlink.RecvFlags.NONE)

    def batch(phase, first_sequence, deadline_ns):
        for sequence in range(first_sequence, first_sequence + args.batch):
            submit(measurement_parts(measurement.stamp(phase, sequence)))
        for received in receive_batch(recv_into, storage, args.batch):
            if phase:
                measurement.record(received.parts, time.monotonic_ns(), deadline_ns)

    measurement.run(pattern, batch)
