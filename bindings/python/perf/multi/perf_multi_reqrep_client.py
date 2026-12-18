import asyncio
import sys
import time
from contextlib import ExitStack

import zlink

from perf_multi_common import (
    LatencySampler,
    apply_multi_socket_options,
    benchmark_run_id,
    configure_multi_tls_client,
    measurement_part_count,
    new_payload,
    parse_client_args,
    perf_client_context,
    resolve_multi_monitor_hwm_bytes,
    print_result_lines,
    print_multi_auto_hwm_detail,
    resolve_multi_connect_ready_timeout_ms,
    resolve_multi_reqrep_drain_timeout_ms,
    resolve_multi_reqrep_timeout_ms,
    result_metrics,
    stamp_payload,
    wait_monitor_event,
)

from perf_multi_measurement import (
    NS_PER_SECOND, PHASE_ACTIVE, PHASE_DRAIN_FENCE, PHASE_DRAIN_LIMIT_SECONDS,
    PHASE_LATENCY, SETTLE_SECONDS, Schedule,
    latency_duration, metric_header, record_receive, wait_ms,
)


def submit_managed_request(sock, payload, *, routing_id=None, timeout_s):
    """Submit once through the binding-owned WRITABLE retry machine."""

    operation = sock.request() if routing_id is None else sock.request(routing_id)
    if measurement_part_count() == 1:
        operation.message(payload)
    else:
        operation.messages(payload, b"")
    return operation.timeout(timeout_s).submit()


def _wait_for_runner_stop_after_done():
    """Block until the runner sends STOP/QUIT after CLIENT_DONE.

    Mirrors bindings/c/perf/multi/common/perf_multi_socket_reqrep.hpp:722-731.
    """

    for line in sys.stdin:
        if line.strip().upper() in {"STOP", "QUIT"}:
            return True
    return False


def _close_reply_parts(parts):
    if parts is None:
        return
    for part in parts:
        part.close()


async def run_reqrep_client(argv, *, pattern, routed_request):
    args = parse_client_args(argv, pattern=pattern.lower())
    run_id = benchmark_run_id()
    payloads = [new_payload(args.msg_size) for _ in range(args.clients)]
    paced_timeout_s = max(0.001, resolve_multi_reqrep_timeout_ms() / 1000.0)
    drain_timeout_s = max(
        0.001, resolve_multi_reqrep_drain_timeout_ms() / 1000.0
    )

    with perf_client_context() as ctx:
        factory = zlink.create_router_socket if routed_request else zlink.create_dealer_socket
        sockets = [factory(ctx) for _ in range(args.clients)]
        try:
            with ExitStack() as stack:
                monitors = []
                for index, sock in enumerate(sockets):
                    sock.set_routing_id(f"CLIENT-{index}".encode("ascii"))
                    if routed_request:
                        sock.router_options.connect_routing_id = b"SERVER"
                    monitor = stack.enter_context(
                        sock.monitor_open(
                            zlink.MonitorEventMask.CONNECTION_READY,
                            resolve_multi_monitor_hwm_bytes(),
                        )
                    )
                    configure_multi_tls_client(sock, args.transport)
                    apply_multi_socket_options(sock)
                    sock.connect(args.endpoint)
                    monitors.append(monitor)
                for monitor in monitors:
                    wait_monitor_event(
                        monitor,
                        zlink.MonitorEventMask.CONNECTION_READY,
                        timeout_ms=resolve_multi_connect_ready_timeout_ms(),
                    )

            # Match Node's connected-client policy: the live peer count owns
            # auto-HWM sizing, not the earlier socket-construction point.
            ctx.recalculate_auto_hwm()

            with zlink.create_poller() as completion_poller:
                events = zlink.create_poll_events(len(sockets))
                for index, sock in enumerate(sockets):
                    completion_poller.add_socket(sock, zlink.PollEventFlag.POLLCOMPLETION, index)

                async def run_phase(schedule=None, sampler=None):
                    timeout_s = PHASE_DRAIN_LIMIT_SECONDS if schedule is None else paced_timeout_s
                    completed = accepted = failed = 0
                    failures = []
                    pending = set()
                    admissions = [None] * len(sockets)
                    seqs = [1] * len(sockets)
                    phase = PHASE_ACTIVE if schedule is None else PHASE_LATENCY
                    duration = args.duration if schedule is None else (
                        SETTLE_SECONDS + latency_duration(args.duration)
                    )
                    sample_start = None if schedule is None else int(
                        (schedule.epoch + SETTLE_SECONDS) * NS_PER_SECOND
                    )
                    deadline_ns = (
                        time.monotonic_ns() + int(duration * NS_PER_SECOND)
                        if schedule is None else sample_start + latency_duration(args.duration) * NS_PER_SECOND
                    )
                    send_deadline = (
                        deadline_ns / NS_PER_SECOND if schedule is None else time.monotonic() + duration
                    )

                    def admit(index):
                        nonlocal accepted
                        if phase == PHASE_DRAIN_FENCE:
                            return
                        seqs[index] += 1
                        when = time.monotonic()
                        if schedule is not None:
                            schedule.admit(when)
                        elif when * NS_PER_SECOND < deadline_ns:
                            accepted += 1

                    def receive_reply(reply):
                        nonlocal completed, failed
                        pending.remove(reply)
                        parts = None
                        try:
                            if reply.cancelled():
                                if phase == PHASE_DRAIN_FENCE:
                                    raise RuntimeError("request drain fence reply cancelled")
                                return
                            parts = reply.result()
                            observed = time.monotonic_ns()
                            header = None
                            if len(parts) == measurement_part_count() and (
                                len(parts) != 2 or not len(parts[1].data)
                            ):
                                header = metric_header(parts[0].data, args.msg_size, run_id)
                            if phase == PHASE_DRAIN_FENCE:
                                if header is None or header[0] != phase:
                                    raise RuntimeError("invalid request drain fence reply")
                                return
                            if record_receive(header, observed, deadline_ns, sampler, 2, sample_start=sample_start):
                                completed += 1
                        except zlink.RequestError as exc:
                            if phase != PHASE_DRAIN_FENCE:
                                failed += 1
                            if phase == PHASE_DRAIN_FENCE or exc.result not in (
                                zlink.RequestResult.TIMED_OUT, zlink.RequestResult.TERMINATED
                            ):
                                failures.append(exc)
                        except Exception as exc:
                            # Propagate callback errors on the owning loop after cleanup.
                            failures.append(exc)
                        finally:
                            _close_reply_parts(parts)

                    def settle_admission(index):
                        admission = admissions[index]
                        if admission is not None and admission.done():
                            admission.result()
                            admissions[index] = None
                            admit(index)

                    def submit(index, request_timeout):
                        payload = stamp_payload(
                            payloads[index], phase=phase, run_id=run_id, seq=seqs[index]
                        )
                        submission = submit_managed_request(
                            sockets[index], payload,
                            routing_id=b"SERVER" if routed_request else None,
                            timeout_s=request_timeout,
                        )
                        reply = submission.reply
                        pending.add(reply)
                        reply.add_done_callback(receive_reply)
                        if submission.result == zlink.SubmitResult.BACKPRESSURED:
                            admissions[index] = submission.admitted
                            return False
                        admit(index)
                        return True

                    async def poll(timeout):
                        ready = completion_poller.wait(events, timeout)
                        for offset in range(ready):
                            settle_admission(events.slot(offset))
                        await asyncio.sleep(0)

                    async def drain(deadline):
                        while not failures and (pending or any(admissions)):
                            now = time.monotonic()
                            if now >= deadline:
                                raise TimeoutError("request completion drain timed out")
                            await poll(wait_ms(now, deadline))
                        if failures:
                            raise failures[0]

                    next_sender = 0
                    try:
                        while not failures and time.monotonic() < send_deadline:
                            progressed = False
                            until = send_deadline
                            for _ in sockets:
                                now = time.monotonic()
                                if now >= send_deadline or (schedule and not schedule.due(now)):
                                    break
                                index = next_sender
                                next_sender = (index + 1) % len(sockets)
                                if admissions[index] is None and submit(index, timeout_s):
                                    progressed = True
                            if schedule and not schedule.due(time.monotonic()):
                                until = min(until, schedule.next())
                            await poll(0 if progressed else wait_ms(time.monotonic(), until))

                        drain_deadline = (
                            send_deadline + PHASE_DRAIN_LIMIT_SECONDS
                            if schedule is None else time.monotonic() + drain_timeout_s
                        )
                        await drain(drain_deadline)
                        if schedule is None:
                            phase = PHASE_DRAIN_FENCE
                            for index in range(len(sockets)):
                                remaining = drain_deadline - time.monotonic()
                                if remaining <= 0:
                                    raise TimeoutError("request drain fence timed out")
                                submit(index, remaining)
                            await drain(drain_deadline)
                            if time.monotonic() >= drain_deadline:
                                raise TimeoutError("request drain fence timed out")
                    finally:
                        if pending:
                            remaining = tuple(pending)
                            for reply in remaining:
                                reply.cancel()
                            await asyncio.gather(*remaining, return_exceptions=True)
                        if failed:
                            print(f"[perf] {pattern} failed completions={failed}", file=sys.stderr)
                    return completed, accepted

                completed, active_sends = await run_phase()
                if not completed or not active_sends:
                    raise RuntimeError(f"{pattern.lower()} benchmark completed no active replies")
                latency_sampler = LatencySampler()
                schedule = Schedule(time.monotonic(), completed, args.duration)
                paced, _ = await run_phase(schedule, latency_sampler)
            schedule.print(pattern, args, active_sends, completed, paced)
            metrics = result_metrics(
                count=completed,
                msg_size=args.msg_size,
                elapsed_s=args.duration,
                latency_sampler=latency_sampler,
                bandwidth_multiplier=2.0,
            )
            if sockets:
                print_multi_auto_hwm_detail(
                    sockets[0],
                    "endpoint",
                    args.transport,
                    args.msg_size,
                    "router" if routed_request else "dealer",
                )
            print_result_lines(pattern, args.transport, args.msg_size, metrics)
            # PERF_MULTI_TEST_POLICY.md:379,386-388 / PERF_POLICY.md:483-486 -
            # emit CLIENT_DONE, keep the request completion target sockets
            # open, and close them only after the runner has stopped the
            # server and sent STOP. C reference:
            # bindings/c/perf/multi/common/perf_multi_socket_reqrep.hpp:792,:722-731.
            print(f"CLIENT_DONE,{args.msg_size}", flush=True)
            if not _wait_for_runner_stop_after_done():
                raise RuntimeError(
                    "runner closed stdin before STOP after CLIENT_DONE"
                )
        finally:
            for sock in sockets:
                try:
                    sock.close()
                except Exception as exc:
                    print(f"[perf] close failed: {exc}", file=sys.stderr)
