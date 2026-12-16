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
    NS_PER_SECOND, PHASE_ACTIVE, PHASE_LATENCY, SETTLE_SECONDS, Schedule,
    latency_duration, record_receive, wait_ms,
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
    timeout_s = max(0.001, resolve_multi_reqrep_timeout_ms() / 1000.0)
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
                    send_deadline = time.monotonic() + duration

                    def admit():
                        nonlocal accepted
                        when = time.monotonic()
                        if schedule is not None:
                            schedule.admit(when)
                        elif when * NS_PER_SECOND < deadline_ns:
                            accepted += 1

                    def receive_reply(reply):
                        nonlocal completed, failed
                        pending.remove(reply)
                        if reply.cancelled():
                            return
                        parts = None
                        try:
                            parts = reply.result()
                            if len(parts) != measurement_part_count() or (
                                len(parts) == 2 and len(parts[1].data)
                            ):
                                return
                            if record_receive(
                                parts[0].data, args.msg_size, run_id, time.monotonic_ns(),
                                deadline_ns, sampler, 2, sample_start=sample_start,
                            ):
                                completed += 1
                        except zlink.RequestError as exc:
                            failed += 1
                            if exc.result not in (zlink.RequestResult.TIMED_OUT, zlink.RequestResult.TERMINATED):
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
                            admit()

                    next_sender = 0
                    drain_deadline = None
                    try:
                        while not failures:
                            now = time.monotonic()
                            if drain_deadline is None and now >= send_deadline:
                                drain_deadline = now + drain_timeout_s
                            progressed = False
                            if drain_deadline is not None:
                                if not pending and not any(admissions):
                                    break
                                if now >= drain_deadline:
                                    raise TimeoutError("request completion drain timed out")
                                until = drain_deadline
                            else:
                                until = send_deadline
                                for _ in sockets:
                                    now = time.monotonic()
                                    if now >= send_deadline or (schedule and not schedule.due(now)):
                                        break
                                    index = next_sender
                                    next_sender = (index + 1) % len(sockets)
                                    if admissions[index] is not None:
                                        continue
                                    payload = stamp_payload(
                                        payloads[index], phase=phase, run_id=run_id, seq=seqs[index]
                                    )
                                    seqs[index] += 1
                                    submission = submit_managed_request(
                                        sockets[index], payload,
                                        routing_id=b"SERVER" if routed_request else None,
                                        timeout_s=timeout_s,
                                    )
                                    reply = submission.reply
                                    pending.add(reply)
                                    reply.add_done_callback(receive_reply)
                                    if submission.result == zlink.SubmitResult.BACKPRESSURED:
                                        admissions[index] = submission.admitted
                                    else:
                                        progressed = True
                                        admit()
                                if schedule and not schedule.due(time.monotonic()):
                                    until = min(until, schedule.next())

                            ready = completion_poller.wait(
                                events, 0 if progressed else wait_ms(time.monotonic(), until)
                            )
                            for offset in range(ready):
                                settle_admission(events.slot(offset))
                            await asyncio.sleep(0)
                        if failures:
                            raise failures[0]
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
            if latency_sampler.count == 0:
                raise RuntimeError(
                    f"{pattern.lower()} benchmark completed without latency samples"
                )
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
