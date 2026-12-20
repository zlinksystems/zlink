import errno
import argparse
import asyncio
import os
import sys
import time
from collections import deque
from contextlib import contextmanager
from pathlib import Path

PERF_DIR = Path(__file__).resolve().parent.parent
perf_dir_text = str(PERF_DIR)
if perf_dir_text not in sys.path:
    sys.path.insert(0, perf_dir_text)

from perf_multi_measurement import (
    MAX_BURST_PER_SENDER, PHASE_DRAIN_LIMIT_SECONDS, read_metric_header, wait_ms,
)

from perf_stop_token import (
    STOP_TOKEN,
    is_stop_token,
    is_stop_token_in_parts,
)

from perf_metrics import (
    active_message_latency_ns,
    HEADER_SIZE,
    LatencySampler,
    benchmark_run_id,
    build_report_path,
    configure_tls_client,
    configure_tls_server,
    extract_metric_payload,
    latency_ns_from_message,
    new_payload,
    is_active_message,
    payload_phase,
    parse_result_lines,
    pattern_direction_label,
    pin_current_process_cpu0,
    print_result_lines,
    resolve_multi_connect_ready_timeout_ms,
    render_effective_options,
    resolve_auto_hwm_profile,
    render_markdown_summary,
    result_metrics as compute_metrics,
    rows_by_case,
    safe_poll,
    stamp_payload,
    status_row_text,
    table_header_lines,
    throughput_unit,
    tcp_endpoint,
    transport_endpoint,
    wait_monitor_event,
    _require_zlink,
)

# Read once because this value is used on every measured-message path.
_MEASUREMENT_PART_COUNT = 1 if os.environ.get("PERF_PART_COUNT") == "1" else 2


TOPIC = b"bench"
PYTHON_MULTI_DEFAULT_IO_THREADS = 4
PERF_MULTI_AUX_POLL_WAIT_MS = 100
RELAY_SCHEDULER_QUANTUM = 32
_AUTO_HWM_DETAIL_SEEN = set()


def result_metrics(*, latency_sampler, paced_drained=True, **kwargs):
    metrics = compute_metrics(latency_sampler=latency_sampler, **kwargs)
    if not paced_drained or latency_sampler.count == 0:
        reason = "no_latency_samples" if paced_drained else "paced_drain_timeout"
        for name in ("latency", "latency_p95", "latency_p99"):
            metrics[name] = f"invalid:{reason}"
    return metrics


def print_multi_auto_hwm_detail(sock, label, transport, msg_size, socket_type):
    """Emit the C-canonical snapshot after the first effective message."""
    enabled = os.environ.get(
        "PERF_MULTI_PRINT_AUTO_HWM_DETAIL",
        os.environ.get("PERF_PRINT_AUTO_HWM_DETAIL", "1"),
    )
    if enabled == "0":
        return
    zlink_mod = _require_zlink()
    role_names = {
        1: "control", 2: "routed", 3: "fanout", 4: "recv_ingress",
        6: "peer_queue", 7: "stream",
    }
    profile_names = {0: "compact", 1: "low_latency", 2: "balanced", 3: "throughput"}
    policy_names = {
        1: "fanout", 3: "recv_ingress", 4: "routed", 5: "peer_queue",
        6: "stream", 7: "control",
    }
    reason_names = {
        1: "initial", 2: "role_change", 3: "policy_toggle",
        4: "refresh", 5: "deferred_shrink",
    }
    with sock.monitor_open(
        zlink_mod.MonitorEventMask.CONNECTION_READY,
        resolve_multi_monitor_hwm_bytes(),
    ) as monitor:
        snapshot = monitor.status()
    role_id = int(snapshot.auto_hwm_role)
    profile_id = int(snapshot.auto_hwm_profile)
    policy_id = int(snapshot.auto_hwm_policy_class)
    reason_id = int(snapshot.auto_hwm_last_recalc_reason)
    pattern = os.environ.get("PERF_MULTI_PATTERN") or os.environ.get("PERF_PATTERN") or "unknown"
    component = os.environ.get("PERF_MULTI_COMPONENT", "process")
    key = (
        pattern, transport, component, label, msg_size, role_id,
        snapshot.auto_hwm_applied_sndhwm_bytes,
        snapshot.auto_hwm_applied_rcvhwm_bytes, profile_id, policy_id,
        snapshot.snd_pending_bytes, snapshot.rcv_pending_bytes,
    )
    if key in _AUTO_HWM_DETAIL_SEEN:
        return
    _AUTO_HWM_DETAIL_SEEN.add(key)
    role = role_names.get(role_id, "none")
    send_visible = not (socket_type in {"sub", "xsub"} and role in {"recv_ingress", "control"})
    recv_visible = not (socket_type in {"pub", "xpub"} and role == "control")
    fields = (
        "AUTO_HWM_DETAIL",
        f"pattern={pattern}", f"transport={transport}", f"component={component}",
        f"label={label or 'socket'}", f"socket_type={socket_type}", f"msg_size={msg_size}",
        "source=monitor_snapshot", f"enabled={1 if snapshot.auto_hwm_enabled else 0}",
        f"role={role}", f"role_id={role_id}",
        f"profile={profile_names.get(profile_id, 'unknown')}", f"profile_id={profile_id}",
        f"policy_class={policy_names.get(policy_id, 'none')}", f"policy_class_id={policy_id}",
        f"sndhwm={snapshot.auto_hwm_applied_sndhwm_bytes if send_visible else '-'}",
        f"rcvhwm={snapshot.auto_hwm_applied_rcvhwm_bytes if recv_visible else '-'}",
        f"snd_pending_bytes={snapshot.snd_pending_bytes}",
        f"rcv_pending_bytes={snapshot.rcv_pending_bytes}",
        f"effective_sndbuf={snapshot.auto_hwm_effective_sndbuf if send_visible else 0}",
        f"effective_rcvbuf={snapshot.auto_hwm_effective_rcvbuf if recv_visible else 0}",
        f"last_recalc_ms={snapshot.auto_hwm_last_recalc_ms}",
        f"last_recalc_reason={reason_names.get(reason_id, 'none')}",
        f"send_blocked_ratio_ppm={snapshot.auto_hwm_send_blocked_ratio_ppm}",
        f"deferred_sndhwm={snapshot.auto_hwm_deferred_sndhwm_bytes}",
        f"deferred_rcvhwm={snapshot.auto_hwm_deferred_rcvhwm_bytes}",
        f"deferred_sndhwm_valid={1 if snapshot.auto_hwm_deferred_sndhwm_valid else 0}",
        f"deferred_rcvhwm_valid={1 if snapshot.auto_hwm_deferred_rcvhwm_valid else 0}",
    )
    print(",".join(fields), flush=True)


class RelaySchedulerQuantum:
    """Bound cooperative scheduling latency without limiting admissions."""

    __slots__ = ("_processed", "quantum")

    def __init__(self, quantum=RELAY_SCHEDULER_QUANTUM):
        if quantum <= 0:
            raise ValueError("relay scheduler quantum must be positive")
        self.quantum = quantum
        self._processed = 0

    def received(self):
        self._processed += 1
        if self._processed < self.quantum:
            return False
        self._processed = 0
        return True

    def reset(self):
        self._processed = 0


@contextmanager
def scoped_relay_eager_task_factory(loop=None):
    """Use Python 3.12 eager task start only within the relay hot loop."""

    loop = asyncio.get_running_loop() if loop is None else loop
    previous_factory = loop.get_task_factory()
    eager_factory = getattr(asyncio, "eager_task_factory", None)
    if eager_factory is not None:
        loop.set_task_factory(eager_factory)
    try:
        yield eager_factory is not None
    finally:
        if eager_factory is not None:
            loop.set_task_factory(previous_factory)


def make_relay_send_done_callback(pending_tasks, send_errors):
    """Create one completion classifier shared by every relay reply task."""

    zlink_mod = _require_zlink()
    ignored_results = {
        zlink_mod.SubmitResult.NOT_CONNECTED,
        zlink_mod.SubmitResult.NOT_FOUND,
    }

    def on_send_done(task):
        pending_tasks.discard(task)
        if task.cancelled():
            return
        exc = task.exception()
        if isinstance(exc, zlink_mod.SubmitError) and exc.result in ignored_results:
            return
        if exc is not None:
            send_errors.append(exc)

    return on_send_done


def track_relay_send_task(task, pending_tasks, on_send_done):
    """Track only genuinely pending tasks; classify eager completions inline."""

    if task.done():
        on_send_done(task)
        return False
    pending_tasks.add(task)
    task.add_done_callback(on_send_done)
    return True


def received_has_stop_token(received):
    parts = received.parts
    return len(parts) == 1 and len(parts[0]) == len(STOP_TOKEN) and parts[0].data == STOP_TOKEN


def received_metric_header(received, buffer, size, run_id):
    parts = received.parts
    expected_count = measurement_part_count()
    if len(parts) != expected_count or (expected_count == 2 and len(parts[1]) != 0):
        return None
    return read_metric_header(parts[0], buffer, size, run_id)


def parse_client_args(argv, *, pattern):
    parser = argparse.ArgumentParser(prog=f"perf_multi_{pattern.lower()}_client.py")
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--transport", default="tcp")
    parser.add_argument("--duration", type=float, default=5.0)
    parser.add_argument("--msg-size", type=int, default=64)
    parser.add_argument("--clients", type=int, default=100)
    args = parser.parse_args(argv)
    if args.duration <= 0 or args.msg_size < HEADER_SIZE or args.clients <= 0:
        raise SystemExit("invalid perf arguments")
    args.transport = args.transport.lower()
    return args


def parse_server_args(argv):
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoint")
    parser.add_argument("--transport", default="tcp")
    parser.add_argument("--duration", type=float, default=5.0)
    parser.add_argument("--clients", type=int, default=100)
    parser.add_argument("--msg-size", type=int, default=64)
    args = parser.parse_args(argv)
    args.transport = args.transport.lower()
    if args.duration <= 0 or args.msg_size < HEADER_SIZE or args.clients <= 0:
        raise SystemExit("invalid perf arguments")
    return args


def _env_int(name, default):
    value = os.environ.get(name)
    if value in (None, ""):
        return default
    try:
        return int(value)
    except ValueError:
        return default


def _perf_context(primary_env):
    zlink_mod = _require_zlink()
    ctx = zlink_mod.create_context()
    default_io_threads = _env_int(
        "PERF_MULTI_DEFAULT_IO_THREADS",
        _env_int("PERF_DEFAULT_IO_THREADS", PYTHON_MULTI_DEFAULT_IO_THREADS),
    )
    io_threads = _env_int(
        primary_env, _env_int("PERF_IO_THREADS", default_io_threads)
    )
    if io_threads > 0:
        ctx.options.io_threads = io_threads
    profile = os.environ.get("PERF_MULTI_CTX_AUTO_HWM_PROFILE") or os.environ.get(
        "PERF_CTX_AUTO_HWM_PROFILE", "balanced"
    )
    ctx.options.core_hwm_profile = resolve_auto_hwm_profile(zlink_mod, profile)
    return ctx


def perf_server_context():
    return _perf_context("PERF_MULTI_SERVER_IO_THREADS")


def perf_client_context():
    return _perf_context("PERF_MULTI_CLIENT_IO_THREADS")


def _env_flag(name):
    value = os.environ.get(name)
    return value is not None and value != "" and value == "1"


def bench_multi_manual_socket_overrides_allowed():
    # C perf_multi_runtime.hpp bench_manual_socket_overrides_allowed: numeric
    # HWM only applied under these env flags; default path = context auto-HWM.
    return _env_flag("PERF_MULTI_ALLOW_MANUAL_SOCKET_OVERRIDES") or _env_flag(
        "PERF_ALLOW_MANUAL_SOCKET_OVERRIDES"
    )


def resolve_multi_send_hwm():
    return _env_int("PERF_MULTI_SNDHWM", _env_int("PERF_MULTI_HWM", 0))


def resolve_multi_recv_hwm():
    return _env_int("PERF_MULTI_RCVHWM", _env_int("PERF_MULTI_HWM", 0))


def resolve_multi_send_timeout_ms():
    return _env_int("PERF_MULTI_SNDTIMEO_MS", 200)


def resolve_multi_recv_timeout_ms():
    return _env_int("PERF_MULTI_RCVTIMEO_MS", 200)


def resolve_multi_monitor_hwm_bytes(environment=None, *, cli_value=None):
    environment = os.environ if environment is None else environment
    for name in ("PERF_MULTI_MONITOR_HWM", "PERF_MONITOR_HWM"):
        if name in environment:
            raise SystemExit(f"{name} is unsupported. Use {name}_BYTES instead.")

    if cli_value:
        error = "--monitor-hwm-bytes must be a nonnegative integer"
        try:
            parsed = int(cli_value)
        except ValueError as exc:
            raise SystemExit(error) from exc
        if parsed < 0:
            raise SystemExit(error)
        return parsed

    for name in ("PERF_MULTI_MONITOR_HWM_BYTES", "PERF_MONITOR_HWM_BYTES"):
        value = environment.get(name)
        if value in (None, ""):
            continue
        try:
            parsed = int(value)
        except ValueError:
            continue
        if parsed >= 0:
            return parsed
    return 4_096_000


def resolve_multi_reqrep_timeout_ms():
    # PERF_MULTI_REQREP_TIMEOUT_MS configures paced requests only.
    return _env_int("PERF_MULTI_REQREP_TIMEOUT_MS", 200)


def resolve_multi_reqrep_drain_timeout_ms():
    return max(resolve_multi_send_drain_timeout_ms(), 4 * resolve_multi_reqrep_timeout_ms())


def resolve_multi_send_drain_timeout_ms():
    """Bounded send-admission drain after the active deadline.

    PERF_MULTI_TEST_POLICY.md § 12.3 fixes the default at 5000 ms; the drain
    starts no new submissions and adds nothing to the RESULT aggregate.
    """

    return _env_int("PERF_MULTI_SEND_DRAIN_TIMEOUT_MS", 5000)


def resolve_multi_server_ready_timeout_ms():
    return _env_int("PERF_MULTI_SERVER_READY_TIMEOUT_MS", _env_int("PERF_SERVER_READY_TIMEOUT_MS", 10000))


def resolve_multi_server_shutdown_timeout_ms():
    return _env_int("PERF_MULTI_SERVER_SHUTDOWN_TIMEOUT_MS", _env_int("PERF_SERVER_SHUTDOWN_TIMEOUT_MS", 5000))


def resolve_multi_timeout_seconds(duration_seconds, latency_seconds, pattern, transport, msg_size):
    size = max(int(msg_size), 64)
    duration = max(float(duration_seconds), 1.0)
    paced = 2 * int(latency_seconds)
    if pattern == "PUBSUB":
        # PERF_MULTI_TEST_POLICY.md §5.1: allow both receive drains.
        paced += 2 * PHASE_DRAIN_LIMIT_SECONDS
    elif pattern in {
        "DEALER_ROUTER", "ROUTER_ROUTER", "DEALER_ROUTER_REQREP", "ROUTER_ROUTER_REQREP",
    }:
        # The process watchdog must cover the client's active drain window.
        paced += PHASE_DRAIN_LIMIT_SECONDS
    if transport in {"tls", "wss"} and size >= 131072 and pattern != "STREAM":
        return max(90, int(duration * 6.0 + paced) + 30)
    return max(45, int(duration * 3.0 + paced) + 20)


def configure_multi_tls_server(target, transport):
    configure_tls_server(target, transport)


def configure_multi_tls_client(target, transport):
    configure_tls_client(target, transport)


def apply_multi_socket_options(*sockets, receive_timeout_ms=None):
    # C perf_multi_runtime.hpp apply_benchmark_hwm: numeric SNDHWM/RCVHWM only
    # under PERF_MULTI_ALLOW_MANUAL_SOCKET_OVERRIDES. Default path leaves the
    # context auto-HWM in effect.
    overrides = bench_multi_manual_socket_overrides_allowed()
    send_hwm = resolve_multi_send_hwm()
    recv_hwm = resolve_multi_recv_hwm()
    send_timeout_ms = resolve_multi_send_timeout_ms()
    recv_timeout_ms = (
        resolve_multi_recv_timeout_ms()
        if receive_timeout_ms is None
        else receive_timeout_ms
    )
    for sock in sockets:
        sock.options.linger_ms = 0
        if overrides:
            if send_hwm > 0:
                sock.options.send_high_water_mark = send_hwm
            if recv_hwm > 0:
                sock.options.receive_high_water_mark = recv_hwm
        sock.options.send_timeout_ms = send_timeout_ms
        sock.options.receive_timeout_ms = recv_timeout_ms




def recv_nonblocking(sock, *, method="recv", storage=None):
    zlink_mod = _require_zlink()
    if method == "recv":
        recv_method = sock.recv_into
        if storage is None:
            storage = zlink_mod.create_received()
    elif method == "subscribe":
        recv_method = sock.subscribe_into
        if storage is None:
            storage = zlink_mod.create_topic_message()
    else:
        raise ValueError(f"unsupported recv method: {method}")
    try:
        return storage if recv_method(storage, flags=zlink_mod.RecvFlags.DONT_WAIT) else None
    except zlink_mod.RecvError as exc:
        if exc.result == zlink_mod.RecvResult.NO_DATA:
            return None
        raise


def measurement_part_count():
    return _MEASUREMENT_PART_COUNT


def measurement_parts(payload):
    return (payload,) if measurement_part_count() == 1 else (payload, b"")


async def wait_for_backpressured_admission(
    submission, completion_poller, completion_events
):
    """Drive the public completion owner until one refused send is admitted."""

    zlink_mod = _require_zlink()
    if submission.result != zlink_mod.SubmitResult.BACKPRESSURED:
        return
    admission = submission.admitted
    while not admission.done():
        safe_poll(completion_poller, completion_events, 0)
        await asyncio.sleep(0)
    admission.result()


def submit_routed(
    sock,
    payload,
    *,
    routing_id=None,
    measurement=True,
    method="send",
):
    """Submit one routed payload and return its public admission terminal."""

    send_method = getattr(sock, method)
    op = send_method() if routing_id is None else send_method(routing_id)
    if measurement and not isinstance(payload, (list, tuple)):
        if measurement_part_count() == 1:
            op.message(payload)
        else:
            op.messages(payload, b"")
    elif isinstance(payload, (list, tuple)):
        op.messages(*payload)
    else:
        op.message(payload)
    return op.submit()


async def send_routed(
    sock,
    payload,
    *,
    completion_poller,
    completion_events,
    routing_id=None,
    measurement=True,
    method="send",
):
    """Submit one HWM-managed send through the public async terminal.

    Immediate admission returns without scheduler pacing. Backpressure waits
    only while the harness-owned public POLLCOMPLETION poller transfers the
    socket's completion; it never waits for an echo or retries outside the
    binding.
    """

    submission = submit_routed(
        sock,
        payload,
        routing_id=routing_id,
        measurement=measurement,
        method=method,
    )
    await wait_for_backpressured_admission(
        submission, completion_poller, completion_events
    )
    return True


class MultiSendTurnCoordinator:
    """Own one shared completion-poller turn for all client senders."""

    def __init__(self, completion_poller, completion_events, socket_count):
        if socket_count <= 0:
            raise ValueError("socket_count must be positive")
        self._completion_poller = completion_poller
        self._completion_events = completion_events
        self._submit_result = _require_zlink().SubmitResult
        self._pending = [None] * socket_count
        self._next = 0
        self._burst = 0
        self._deadline = float("inf")
        self._schedule = None
        self.accepted = 0

    def _record_admission(self):
        now = time.monotonic()
        if self._schedule is not None:
            self._schedule.admit(now)
        elif now < self._deadline:
            self.accepted += 1

    def _submit_round(self, active_deadline, submit):
        submitted = 0
        visited = 0
        while visited < len(self._pending):
            now = time.monotonic()
            if now >= active_deadline or (
                self._schedule is not None and not self._schedule.due(now)
            ):
                break
            index = self._next
            if self._pending[index] is not None or self._burst >= MAX_BURST_PER_SENDER:
                self._next = (self._next + 1) % len(self._pending)
                self._burst = 0
                visited += 1
                continue
            submitted += 1
            if self.submit_once(index, submit):
                self._burst += 1
        return submitted

    def submit_once(self, index, submit):
        submission = submit(index)
        if submission.result == self._submit_result.OK:
            self._record_admission()
            return True
        if submission.result == self._submit_result.BACKPRESSURED:
            self._pending[index] = submission.admitted
            return False
        raise RuntimeError(f"multi send returned submit result {submission.result}")

    def _resume_ready(self):
        for index, admission in enumerate(self._pending):
            if admission is not None and admission.done():
                admission.result()
                self._pending[index] = None
                self._record_admission()

    def poll_once(self, dispatch=None, timeout=0):
        ready_count = safe_poll(self._completion_poller, self._completion_events, timeout)
        self._resume_ready()
        if dispatch is not None and ready_count:
            dispatch(ready_count)
        return ready_count

    def has_pending(self):
        return any(admission is not None for admission in self._pending)

    async def run(
        self, active_deadline, submit, *, dispatch=None, drain_timeout_ms, schedule=None,
        outstanding=None, drain_deadline=None,
    ):
        """Drive shared sends and public completion polling for one phase."""
        self._schedule = schedule
        self._deadline = active_deadline
        counter = schedule if schedule is not None else self

        while time.monotonic() < active_deadline:
            before = counter.accepted
            self._submit_round(active_deadline, submit)
            progressed = counter.accepted != before
            now = time.monotonic()
            until = active_deadline
            if schedule is not None and not schedule.due(now):
                until = min(until, schedule.next())
            self.poll_once(dispatch, 0 if progressed else wait_ms(now, until))
            await asyncio.sleep(0)

        if drain_deadline is None:
            drain_deadline = time.monotonic() + drain_timeout_ms / 1000
        await self.drain(drain_deadline, dispatch=dispatch, outstanding=outstanding)
        return self.accepted

    async def drain(self, deadline, *, dispatch, outstanding):
        while self.has_pending() or (outstanding and outstanding()):
            now = time.monotonic()
            if now >= deadline:
                raise TimeoutError("multi send or echo drain timed out")
            self.poll_once(dispatch, wait_ms(now, deadline))
            await asyncio.sleep(0)
        self.poll_once(dispatch)


class RoutedReplySender:
    """Submit each route immediately. The binding retains backpressured parts."""

    def __init__(self, completion_poller, completion_events):
        self._completion_poller = completion_poller
        self._completion_events = completion_events
        self._available = deque()
        self._pending = set()
        self._errors = []
        self._done = make_relay_send_done_callback(self._pending, self._errors)

    def enqueue(self, received):
        zlink_mod = _require_zlink()
        try:
            submission = received.send().messages(*received.parts).submit()
            if submission.result == zlink_mod.SubmitResult.BACKPRESSURED:
                track_relay_send_task(submission.admitted, self._pending, self._done)
        except zlink_mod.SubmitError as exc:
            if exc.result not in (zlink_mod.SubmitResult.NOT_CONNECTED, zlink_mod.SubmitResult.NOT_FOUND):
                raise
        received.close()
        self._available.append(received)

    def acquire_storage(self):
        return self._available.popleft()

    def raise_if_failed(self):
        if self._errors:
            raise self._errors[0]

    async def drain(self):
        deadline = time.monotonic() + resolve_multi_send_drain_timeout_ms() / 1000
        while self._pending:
            now = time.monotonic()
            if now >= deadline:
                raise TimeoutError("relay reply admission drain timed out")
            safe_poll(self._completion_poller, self._completion_events, wait_ms(now, deadline))
            await asyncio.sleep(0)
            self.raise_if_failed()
        self.raise_if_failed()


def drain_relay_recv_burst(router, replies, storage, stop):
    for _ in range(MAX_BURST_PER_SENDER):
        if stop.is_set():
            return storage, False
        received = recv_nonblocking(router, storage=storage)
        if received is None:
            return storage, True
        storage = enqueue_received_reply(replies, received)
    return storage, False


async def relay_until_stop(router, stop):
    zlink_mod = _require_zlink()
    flags = zlink_mod.PollEventFlag
    with zlink_mod.create_poller() as poller:
        poller.add_socket(router, flags.POLLIN | flags.POLLCOMPLETION, 0)
        events = zlink_mod.create_poll_events(1)
        replies = RoutedReplySender(poller, events)
        storage = zlink_mod.create_received()
        try:
            while not stop.is_set():
                ready = safe_poll(poller, events, PERF_MULTI_AUX_POLL_WAIT_MS)
                if ready and events.has_event(0, flags.POLLIN):
                    storage, _ = drain_relay_recv_burst(router, replies, storage, stop)
                await asyncio.sleep(0)
                replies.raise_if_failed()
            poller.modify_socket(router, flags.POLLCOMPLETION)
            await replies.drain()
        finally:
            storage.close()


def enqueue_received_reply(sender, received):
    transferred = False
    try:
        if len(received.parts) != measurement_part_count():
            raise RuntimeError("invalid measured multipart request")
        if len(received.parts) == 2 and len(received.parts[1]) != 0:
            raise RuntimeError("invalid measured multipart trailing frame")
        if received.routing_id is None:
            raise RuntimeError("request is missing routing metadata")
        sender.enqueue(received)
        transferred = True
        return sender.acquire_storage()
    finally:
        if not transferred:
            received.close()



def send_phase_stop(sock, topic=None):
    """Use the C one-way STOP budget for the blocking control message."""
    zlink_mod = _require_zlink()
    sock.options.send_timeout_ms = 2000
    for _ in range(5):
        try:
            if topic is None:
                sock.send().message(STOP_TOKEN).submit_sync()
            else:
                sock.publish(topic).message(STOP_TOKEN).submit()
            return
        except zlink_mod.SubmitError as exc:
            if exc.internal_errno not in (errno.EINTR, errno.EAGAIN, errno.EWOULDBLOCK, errno.ETIMEDOUT):
                raise
    raise TimeoutError("phase stop submission timed out")


def benchmark_endpoint(transport, prefix):
    if transport.lower() == "ipc":
        sock_path = Path("/tmp") / (
            f"zlink-python-perf-{prefix}-{os.getpid()}-{time.time_ns()}.ipc"
        )
        return f"ipc://{sock_path}"
    endpoint = transport_endpoint(transport, prefix)
    bind_port = _env_int("PERF_MULTI_SERVER_BIND_PORT", 0)
    if bind_port <= 0:
        return endpoint
    scheme = transport.lower()
    if scheme not in {"tcp", "tls", "ws", "wss"}:
        return endpoint
    return f"{scheme}://127.0.0.1:{bind_port}"
