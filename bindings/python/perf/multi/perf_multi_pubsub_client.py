import queue
import sys
import time
from contextlib import ExitStack

import zlink
from perf_multi_common import (
    received_has_stop_token,
    TOPIC,
    LatencySampler,
    apply_multi_socket_options,
    benchmark_run_id,
    configure_multi_tls_client,
    measurement_part_count,
    parse_client_args,
    perf_client_context,
    print_multi_auto_hwm_detail,
    print_result_lines,
    recv_nonblocking,
    resolve_multi_connect_ready_timeout_ms,
    resolve_multi_monitor_hwm_bytes,
    result_metrics,
    safe_poll,
    wait_monitor_event,
)
# perf_multi_common puts bindings/python/perf on sys.path.
from perf_metrics import interpolated_percentile
from perf_multi_measurement import (
    MAX_BURST_PER_SENDER,
    NS_PER_SECOND,
    PHASE_ACTIVE,
    PHASE_LATENCY,
    SETTLE_SECONDS,
    PUBSUB_DRAIN_LIMIT_SECONDS,
    active_receive,
    latency_duration,
    metric_header,
    phase_commands,
)


def main(argv=None):
    args = parse_client_args(
        argv or sys.argv[1:], pattern="pubsub"
    )
    run_id = benchmark_run_id()
    latency_sampler = LatencySampler()

    with perf_client_context() as ctx:
        sockets = [zlink.create_sub_socket(ctx) for _ in range(args.clients)]
        try:
            with ExitStack() as stack:
                monitors = []
                for sock in sockets:
                    apply_multi_socket_options(sock)
                    monitor = stack.enter_context(
                        sock.monitor_open(
                            zlink.MonitorEventMask.CONNECTION_READY,
                            resolve_multi_monitor_hwm_bytes(),
                        )
                    )
                    configure_multi_tls_client(sock, args.transport)
                    sock.set_subscription(TOPIC)
                    sock.connect(args.endpoint)
                    monitors.append(monitor)
                for monitor in monitors:
                    wait_monitor_event(
                        monitor,
                        zlink.MonitorEventMask.CONNECTION_READY,
                        timeout_ms=resolve_multi_connect_ready_timeout_ms(),
                    )
            print(f"CLIENT_READY,{args.msg_size}", flush=True)
            while True:
                command = sys.stdin.readline().strip()
                if command == f"START,{args.msg_size}":
                    break
                raise SystemExit(f"unexpected command: {command}")

            ctx.recalculate_auto_hwm()
            commands = phase_commands()
            active = [0] * len(sockets)
            samples = [0] * len(sockets)
            recv_storage = [zlink.create_topic_message() for _ in sockets]

            with zlink.create_poller() as poller:
                events = zlink.create_poll_events(len(sockets))
                for index, sock in enumerate(sockets):
                    poller.add_socket(sock, zlink.PollEventFlag.POLLIN, index)

                def receive_phase(phase, seconds):
                    deadline = time.monotonic_ns() + int(seconds * NS_PER_SECOND)
                    drain_end = deadline + PUBSUB_DRAIN_LIMIT_SECONDS * NS_PER_SECOND
                    last_payload = time.monotonic()
                    done_at = None
                    done_line = f"PHASE_DONE,{args.msg_size},{phase}"
                    stopped = set()
                    while True:
                        try:
                            command, when = commands.get_nowait()
                            if command == done_line:
                                done_at = when
                        except queue.Empty:
                            pass
                        now = time.monotonic_ns()
                        if done_at is not None and done_at < drain_end / NS_PER_SECOND and (
                            len(stopped) == len(sockets)
                            or (
                                (phase == PHASE_LATENCY or now >= deadline)
                                and min(now, drain_end) / NS_PER_SECOND - max(last_payload, done_at) >= 0.05
                            )
                        ):
                            return True
                        if now >= drain_end:
                            return False
                        until = deadline if done_at is None and now < deadline else drain_end
                        ready = safe_poll(poller, events, min(100, (until - now) // 1_000_000))
                        for offset in range(ready):
                            index = events.slot(offset)
                            if index >= len(sockets) or not events.revents(offset) & int(zlink.PollEventFlag.POLLIN):
                                continue
                            for _ in range(MAX_BURST_PER_SENDER):
                                received = recv_nonblocking(
                                    sockets[index], method="subscribe", storage=recv_storage[index]
                                )
                                if received is None:
                                    break
                                with received:
                                    observed = time.monotonic_ns()
                                    if observed >= drain_end:
                                        break
                                    last_payload = observed / NS_PER_SECOND
                                    if len(received.topic) != len(TOPIC) or received.routing_id is not None:
                                        continue
                                    if received_has_stop_token(received):
                                        stopped.add(index)
                                        continue
                                    parts = received.parts
                                    if len(parts) != measurement_part_count() or (
                                        len(parts) == 2 and len(parts[1]) != 0
                                    ):
                                        raise RuntimeError(
                                            "invalid measured multipart pubsub payload"
                                        )
                                    data = parts[0].data
                                    header = metric_header(
                                        data,
                                        args.msg_size,
                                        run_id,
                                    )
                                if header is None:
                                    continue
                                header_phase, _, sent_ts_ns = header
                                observed = time.monotonic_ns()
                                if phase == PHASE_ACTIVE:
                                    if header_phase == PHASE_ACTIVE and active_receive(
                                        observed, deadline
                                    ):
                                        active[index] += 1
                                    continue
                                if header_phase == PHASE_LATENCY and 0 < sent_ts_ns <= observed:
                                    samples[index] += 1
                                    latency_sampler.add(observed - sent_ts_ns)

                if not receive_phase(PHASE_ACTIVE, args.duration):
                    raise TimeoutError("multi pubsub receive drain timed out")
                minimum = min(active)
                if minimum == 0:
                    raise RuntimeError("multi pubsub subscriber received no active messages")
                print(f"PHASE_DRAINED,{args.msg_size},{minimum}", flush=True)
                paced_drained = receive_phase(
                    PHASE_LATENCY, SETTLE_SECONDS + latency_duration(args.duration)
                )

            print(f"PHASE_COMPLETE,{args.msg_size},{min(samples)}", flush=True)
            metrics = result_metrics(
                count=sum(active), msg_size=args.msg_size, elapsed_s=args.duration,
                latency_sampler=latency_sampler, paced_drained=paced_drained,
            )
            if paced_drained and latency_sampler.count:
                p50 = interpolated_percentile(latency_sampler.samples, 0.5) / 1e6
                print(f"PUBSUB_LATENCY_DIAG,{args.msg_size},latency_p50_ms,{p50:.6f}", flush=True)
            print_multi_auto_hwm_detail(
                sockets[0], "endpoint", args.transport, args.msg_size, "sub"
            )
            print_result_lines("PUBSUB", args.transport, args.msg_size, metrics)
            print(f"CLIENT_DONE,{args.msg_size}", flush=True)
        finally:
            for sock in sockets:
                try:
                    sock.close()
                except Exception as exc:
                    print(f"[perf] close failed: {exc}", file=sys.stderr)


if __name__ == "__main__":
    main()
