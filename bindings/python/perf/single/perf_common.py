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
    SINGLE_MANUAL_OVERRIDES,
    SINGLE_POLICY_DOC,
    SINGLE_REQREP_BATCH,
    SINGLE_WARMUP_MS,
    _HEADER_UNPACK_FROM,
    benchmark_run_id,
    configure_tls_client,
    configure_tls_server,
    env_int,
    print_result_lines,
    resolve_single_connect_ready_timeout_ms,
    resolve_single_recv_timeout_ms,
    resolve_single_send_timeout_ms,
    result_metrics,
    stamp_single_payload,
    transport_endpoint,
)

_MEASUREMENT_PART_COUNT = 1 if os.environ.get("PERF_PART_COUNT") == "1" else 2
# doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3 (one-way batch N).
SINGLE_BATCH_BYTE_BUDGET = 4 * 1024 * 1024
SINGLE_BATCH_MAX = 1024


def parse_single_args(argv, *, pattern, reqrep=False):
    parser = argparse.ArgumentParser(prog=f"perf_{pattern.lower()}.py")
    parser.add_argument("--transport", default="tcp", type=str.lower)
    parser.add_argument(
        "--duration", type=float,
        default=os.environ.get("PERF_SINGLE_DURATION_SECONDS") or "5",
    )
    parser.add_argument("--msg-size", type=int, default=256)
    parser.add_argument(
        "--batch", type=int, default=os.environ.get("PERF_SINGLE_BATCH") or None,
        help=f"diagnostic override (also PERF_SINGLE_BATCH). Defaults: {SINGLE_POLICY_DOC} §1.1.3.",
    )
    args = parser.parse_args(argv)
    if not math.isfinite(args.duration) or args.duration <= 0:
        parser.error("--duration must be finite and > 0")
    if args.msg_size < HEADER_SIZE:
        parser.error(f"--msg-size must be >= {HEADER_SIZE}")
    if reqrep and args.msg_size not in SINGLE_REQREP_BATCH:
        parser.error(f"unsupported REQREP message size: {args.msg_size}")
    if args.batch is None:
        if reqrep:
            args.batch = SINGLE_REQREP_BATCH[args.msg_size]
        else:
            args.batch = min(SINGLE_BATCH_MAX, max(1, SINGLE_BATCH_BYTE_BUDGET // args.msg_size))
    elif args.batch < 1:
        parser.error("--batch must be >= 1")
    try:
        args.send_timeout_ms = resolve_single_send_timeout_ms()
        args.finish_timeout_ms = resolve_single_recv_timeout_ms(pubsub=pattern == "PUBSUB")
    except ValueError as exc:
        parser.error(str(exc))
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


def apply_single_socket_options(*sockets, manual_overrides, send_timeout_ms):
    send_hwm = recv_hwm = 0
    if manual_overrides:
        hwm = env_int("PERF_SINGLE_HWM", 0)
        send_hwm = env_int("PERF_SINGLE_SNDHWM", hwm)
        recv_hwm = env_int("PERF_SINGLE_RCVHWM", hwm)
        if env_int("PERF_SINGLE_SNDBUF", -1) != -1 or env_int("PERF_SINGLE_RCVBUF", -1) != -1:
            raise ValueError("Python socket options do not expose SNDBUF or RCVBUF")
    for sock in sockets:
        options = sock.options
        options.linger_ms = 0
        options.tcp_no_delay = True
        options.send_high_water_mark = send_hwm
        options.receive_high_water_mark = recv_hwm
        options.send_timeout_ms = send_timeout_ms
        options.receive_timeout_ms = -1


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


def connect_pair(binder, connector, args, prefix, *, bind_sender=False):
    manual_overrides = os.environ.get(SINGLE_MANUAL_OVERRIDES) == "1"
    apply_single_socket_options(
        binder, connector, manual_overrides=manual_overrides, send_timeout_ms=args.send_timeout_ms,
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
    sender_hwm, receiver_hwm = (
        (bound_hwm, connected_hwm) if bind_sender else (connected_hwm, bound_hwm)
    )
    for role, (sndhwm, rcvhwm) in (("sender", sender_hwm), ("receiver", receiver_hwm)):
        print(f"SOCKET_OPTIONS,{role},{sndhwm},{rcvhwm},{args.batch}", file=sys.stderr, flush=True)
    if bound_hwm != connected_hwm:
        raise RuntimeError(f"single socket HWM mismatch: {bound_hwm} and {connected_hwm}")
    if not manual_overrides and bound_hwm != (0, 0):
        raise RuntimeError(f"expected single socket HWM (0, 0), got {bound_hwm}")


def remaining_batch_finish_ms(timeout_ms, deadline_ns, current_ns):
    # Policy §2: the active deadline and RCVTIMEO fix the end of batch finish.
    remaining_ns = deadline_ns + timeout_ms * 1_000_000 - current_ns
    if remaining_ns < 1_000_000:
        raise TimeoutError("timed out waiting for single batch finish")
    return remaining_ns // 1_000_000


def recv_batch_finish(
    recv_into, storage, options, timeout_ms, deadline_ns, current_ns, *, first_receive,
):
    # The receive loop has already tried a nonblocking drain for later messages.
    if first_receive:
        if recv_into(storage, flags=zlink.RecvFlags.DONT_WAIT):
            return
        current_ns = time.monotonic_ns()
    options.receive_timeout_ms = remaining_batch_finish_ms(timeout_ms, deadline_ns, current_ns)
    try:
        recv_into(storage, flags=zlink.RecvFlags.NONE)
    finally:
        options.receive_timeout_ms = -1


def record_sample(measurement, parts, part_count, completed_ns, deadline_ns):
    if completed_ns >= deadline_ns or len(parts) != part_count:
        return
    if part_count == 2 and len(parts[1].data):
        return
    data = parts[0].data
    if len(data) != measurement.args.msg_size:
        return
    magic, run_id, phase, size, _, sent_ts_ns = _HEADER_UNPACK_FROM(data, 0)
    if (
        magic == HEADER_MAGIC and run_id == measurement.run_id
        and phase == 1 and size == measurement.args.msg_size
        and 0 < sent_ts_ns <= completed_ns and sent_ts_ns >= measurement.start_ns
    ):
        measurement.sampler.add(completed_ns - sent_ts_ns)


class SingleMeasurement:
    def __init__(self, args):
        self.args = args
        self.run_id = benchmark_run_id()
        self.start_ns = 0
        self.payload = bytearray(b"a") * args.msg_size
        self.sampler = LatencySampler(max(0, env_int("PERF_SINGLE_LATENCY_SAMPLE_CAP", 1_000_000)))

    def batches(self):
        sequence = 1
        warmup_ns = SINGLE_WARMUP_MS * 1_000_000
        active_ns = int(self.args.duration * 1_000_000_000)
        for phase, elapsed_ns in ((0, warmup_ns), (1, active_ns)):
            self.start_ns = time.monotonic_ns()
            deadline_ns = self.start_ns + elapsed_ns
            while time.monotonic_ns() < deadline_ns:
                yield phase, sequence, deadline_ns
                sequence += self.args.batch

    def run(self, pattern, batch):
        for phase, sequence, deadline_ns in self.batches():
            batch(phase, sequence, deadline_ns)
        self.finish(pattern)

    def finish(self, pattern):
        if not self.sampler.count:
            raise RuntimeError(f"{pattern} benchmark did not receive any active message")
        metrics = result_metrics(
            count=self.sampler.count,
            msg_size=self.args.msg_size,
            elapsed_s=self.args.duration,
            latency_sampler=self.sampler,
        )
        print_result_lines(pattern, self.args.transport, self.args.msg_size, metrics)


def run_one_way(pattern, args, submit, recv_into, storage, recv_options, *, sender_id=None, topic=None):
    finish_timeout_ms = args.finish_timeout_ms
    measurement = SingleMeasurement(args)
    payload = measurement.payload
    run_id = measurement.run_id
    msg_size = args.msg_size
    batch_size = args.batch
    outgoing = measurement_parts(payload)
    part_count = len(outgoing)
    stamp = stamp_single_payload
    now_ns = time.monotonic_ns
    block = int(zlink.RecvFlags.NONE)
    drain = int(zlink.RecvFlags.DONT_WAIT)

    def batch(phase, first_sequence, deadline_ns):
        for sequence in range(first_sequence, first_sequence + batch_size):
            stamp(payload, phase, run_id, sequence, msg_size)
            submit(outgoing)
        for index in range(batch_size):
            if not index or not recv_into(storage, flags=drain):
                if phase and (current_ns := now_ns()) >= deadline_ns:
                    recv_batch_finish(
                        recv_into, storage, recv_options, finish_timeout_ms, deadline_ns, current_ns,
                        first_receive=not index,
                    )
                else:
                    recv_into(storage, flags=block)
            if sender_id is not None and (
                storage.routing_id != sender_id or storage.reply_token is not None
            ):
                raise RuntimeError("invalid one-way ROUTER receive metadata")
            if topic is not None and (storage.routing_id is not None or storage.topic != topic):
                raise RuntimeError("invalid PUBSUB receive metadata")
            if phase and (completed_ns := now_ns()) < deadline_ns:
                record_sample(measurement, storage.parts, part_count, completed_ns, deadline_ns)

    measurement.run(pattern, batch)
