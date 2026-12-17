import errno
import queue
import sys
import time

import zlink
from perf_multi_common import (
    PERF_MULTI_AUX_POLL_WAIT_MS,
    TOPIC,
    apply_multi_socket_options,
    benchmark_endpoint,
    benchmark_run_id,
    configure_multi_tls_server,
    new_payload,
    parse_server_args,
    perf_server_context,
    print_multi_auto_hwm_detail,
    measurement_parts,
    safe_poll,
    send_phase_stop,
    stamp_payload,
)
from perf_metrics import env_int, idle_wait_ms
from perf_multi_measurement import (
    PHASE_ACTIVE,
    PHASE_LATENCY,
    NS_PER_SECOND,
    SETTLE_SECONDS,
    PUBSUB_DRAIN_LIMIT_SECONDS,
    Schedule,
    latency_duration,
    phase_commands,
    read_phase_count,
    wait_ms,
)


def main(argv=None):
    args = parse_server_args(argv or sys.argv[1:])
    run_id = benchmark_run_id()
    endpoint = benchmark_endpoint(args.transport, "multi-pubsub")
    payload = new_payload(args.msg_size)
    duration = latency_duration(args.duration)

    with perf_server_context() as ctx:
        with zlink.create_pub_socket(ctx) as publisher, zlink.create_poller() as poller:
            configure_multi_tls_server(publisher, args.transport)
            apply_multi_socket_options(publisher)
            publisher.pub_options.no_drop = bool(env_int("PERF_MULTI_PUBSUB_XPUB_NODROP", 0))
            publisher.bind(endpoint)
            events = zlink.create_poll_events(1)
            poller.add_socket(publisher, zlink.PollEventFlag.POLLOUT, 0)
            print(f"READY,{endpoint}", flush=True)
            if sys.stdin.readline().strip() != f"START,{args.msg_size}":
                return
            ctx.recalculate_auto_hwm()

            def publish():
                while True:
                    try:
                        publisher.publish(TOPIC).messages(*measurement_parts(payload)).flags(
                            zlink.SendFlags.DONT_WAIT
                        ).submit()
                        return
                    except zlink.SubmitError as exc:
                        if exc.internal_errno not in (errno.EAGAIN, errno.EWOULDBLOCK):
                            raise
                    while not safe_poll(poller, events, PERF_MULTI_AUX_POLL_WAIT_MS):
                        continue

            def done(phase):
                send_phase_stop(publisher, TOPIC)
                print(f"PHASE_DONE,{args.msg_size},{phase}", flush=True)

            end = time.monotonic() + args.duration
            active_sends = 0
            while time.monotonic() < end:
                stamp_payload(payload, phase=PHASE_ACTIVE, run_id=run_id)
                publish()
                active_sends += time.monotonic() < end
            print_multi_auto_hwm_detail(publisher, "endpoint", args.transport, args.msg_size, "pub")
            done(PHASE_ACTIVE)
            received = read_phase_count("PHASE_PACED", args.msg_size)
            commands = phase_commands()
            schedule = Schedule(time.monotonic(), received, args.duration)
            if schedule.rate <= 0:
                raise RuntimeError("missing active subscriber rate")
            end = schedule.epoch + SETTLE_SECONDS + duration
            while True:
                try:
                    command, _ = commands.get_nowait()
                    if command in {"STOP", "QUIT"}:
                        return
                except queue.Empty:
                    pass
                sent_ns = time.monotonic_ns()
                now = sent_ns / NS_PER_SECOND
                if now >= end:
                    break
                if schedule.due(now):
                    # Use the header timestamp to select settling or sampling.
                    stamp_payload(
                        payload, phase=schedule.phase(now), run_id=run_id, sent_ts_ns=sent_ns
                    )
                    publish()
                    schedule.admit(time.monotonic())
                elif (timeout := wait_ms(now, min(end, schedule.next()))) > 0:
                    idle_wait_ms(timeout)

            done(PHASE_LATENCY)
            prefix = f"PHASE_COMPLETE,{args.msg_size},"
            deadline = time.monotonic() + PUBSUB_DRAIN_LIMIT_SECONDS + duration
            while time.monotonic() < deadline:
                command, _ = commands.get(timeout=max(0, deadline - time.monotonic()))
                if command.startswith(prefix):
                    schedule.print("PUBSUB", args, active_sends, received, int(command.removeprefix(prefix)))
                    if schedule.late:
                        print(
                            f"REFERENCE,current,PUBSUB,{args.transport},{args.msg_size},sender_late,{schedule.late}",
                            flush=True,
                        )
                    return
            raise TimeoutError("missing pubsub completion")


if __name__ == "__main__":
    main()
