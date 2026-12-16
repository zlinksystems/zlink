import time

import zlink

from perf_multi_common import (
    LatencySampler,
    MultiSendTurnCoordinator,
    RelaySchedulerQuantum,
    new_payload,
    received_metric_payload,
    recv_nonblocking,
    resolve_multi_send_drain_timeout_ms,
    result_metrics,
    stamp_payload,
    submit_routed,
)
from perf_multi_measurement import (
    MAX_BURST_PER_SENDER,
    NS_PER_SECOND,
    PHASE_ACTIVE,
    SETTLE_SECONDS,
    Schedule,
    latency_duration,
    record_receive,
    metric_header,
    PHASE_LATENCY,
)


async def run_echo(args, pattern, sockets, run_id, *, routing_id=None):
    payloads = [new_payload(args.msg_size) for _ in sockets]
    stores = [zlink.create_received() for _ in sockets]
    with zlink.create_poller() as poller:
        events = zlink.create_poll_events(max(1, len(sockets)))
        for index, sock in enumerate(sockets):
            poller.add_socket(
                sock, zlink.PollEventFlag.POLLIN | zlink.PollEventFlag.POLLCOMPLETION, index
            )

        async def run(schedule=None, sampler=None):
            received = 0
            replies = RelaySchedulerQuantum(MAX_BURST_PER_SENDER)
            outstanding = [0] * len(sockets)
            coordinator = MultiSendTurnCoordinator(poller, events, len(sockets))
            phase = PHASE_ACTIVE if schedule is None else PHASE_LATENCY
            if schedule is None:
                sample_start = None
                deadline = time.monotonic() + args.duration
            else:
                start = schedule.epoch + SETTLE_SECONDS
                sample_start = int(start * NS_PER_SECOND)
                deadline = start + latency_duration(args.duration)
            deadline_ns = int(deadline * NS_PER_SECOND)

            def submit(index):
                outstanding[index] += 1
                return submit_routed(
                    sockets[index],
                    stamp_payload(payloads[index], phase=phase, run_id=run_id),
                    routing_id=routing_id,
                )

            def drain(ready_count):
                nonlocal received
                for offset in range(ready_count):
                    index = events.slot(offset)
                    if index >= len(sockets) or not events.revents(offset) & int(zlink.PollEventFlag.POLLIN):
                        continue
                    while True:
                        msg = recv_nonblocking(sockets[index], storage=stores[index])
                        if msg is None:
                            break
                        observed = time.monotonic_ns()
                        with msg:
                            data = received_metric_payload(msg, expected_size=args.msg_size)
                            header = metric_header(data, args.msg_size, run_id)
                            if header is None or header[0] != phase:
                                continue
                            if not outstanding[index]:
                                raise RuntimeError("unexpected SENDSEND echo")
                            outstanding[index] -= 1
                            if record_receive(
                                data, args.msg_size, run_id, observed, deadline_ns, sampler, 2,
                                sample_start=sample_start, header=header,
                            ):
                                received += 1
                        if schedule is not None and replies.received():
                            coordinator._submit_round(deadline, submit)

            drain_timeout_ms = max(resolve_multi_send_drain_timeout_ms(), args.duration * 3000)
            active_sends = await coordinator.run(
                deadline, submit, dispatch=drain, schedule=schedule,
                drain_timeout_ms=drain_timeout_ms, outstanding=lambda: any(outstanding),
            )
            return received, active_sends

        received, active_sends = await run()
        if received == 0:
            raise RuntimeError("multi SENDSEND received no active replies")
        schedule = Schedule(time.monotonic(), received, args.duration)
        sampler = LatencySampler()
        paced, _ = await run(schedule, sampler)
    if sampler.count == 0:
        raise RuntimeError("multi SENDSEND received no paced replies")
    schedule.print(pattern, args, active_sends, received, paced)
    return result_metrics(
        count=received, msg_size=args.msg_size, elapsed_s=args.duration,
        latency_sampler=sampler, bandwidth_multiplier=2.0,
    )
