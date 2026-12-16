import asyncio
import time
from collections import deque

import zlink

from perf_common import (
    SingleMeasurement,
    connect_pair,
    measurement_parts,
    parse_single_args,
    perf_context,
    record_sample,
    recv_batch_finish,
    remaining_batch_finish_ms,
)

from perf_metrics import stamp_single_payload


async def _exchange(
    request, recv, recv_options, storage, poller, events, *, finish_timeout_ms,
    measurement, phase=0, first_sequence=0, deadline_ns=0,
):
    payload = measurement.payload
    outgoing = measurement_parts(payload)
    batch_size = measurement.args.batch
    run_id = measurement.run_id
    msg_size = measurement.args.msg_size
    stamp = stamp_single_payload
    block = int(zlink.RecvFlags.NONE)
    drain = int(zlink.RecvFlags.DONT_WAIT)
    submit_ok = zlink.SubmitResult.OK
    now_ns = time.monotonic_ns
    part_count = len(outgoing)
    pending = set()
    ready = deque()
    try:
        for sequence in range(first_sequence, first_sequence + batch_size):
            stamp(payload, phase, run_id, sequence, msg_size)
            submission = request().messages(*outgoing).submit()
            pending.add(submission.reply)
            submission.reply.add_done_callback(ready.append)
            if submission.result != submit_ok:
                raise RuntimeError(f"request submission failed: {submission.result.name}")

        for index in range(len(pending)):
            if not index or not recv(storage, flags=drain):
                if phase and (current_ns := now_ns()) >= deadline_ns:
                    recv_batch_finish(
                        recv, storage, recv_options, finish_timeout_ms, deadline_ns, current_ns,
                        first_receive=not index,
                    )
                else:
                    recv(storage, flags=block)
            if storage.routing_id != b"SENDER" or storage.reply_token is None:
                raise RuntimeError("invalid ROUTER request")
            storage.reply().messages(*storage.parts).submit()

        while pending:
            if not ready:
                timeout_ms = -1
                if phase and now_ns() >= deadline_ns:
                    poller.wait(events, 0)
                    await asyncio.sleep(0)
                    if ready:
                        continue
                    timeout_ms = remaining_batch_finish_ms(finish_timeout_ms, deadline_ns, now_ns())
                poller.wait(events, timeout_ms)
                # The owning event loop dispatches Future callbacks in completion order.
                await asyncio.sleep(0)
                continue
            reply = ready.popleft()
            pending.remove(reply)
            parts = reply.result()
            try:
                if phase:
                    record_sample(measurement, parts, part_count, now_ns(), deadline_ns)
            finally:
                for part in parts:
                    part.close()
    finally:
        for reply in pending:
            if not reply.done():
                reply.cancel()
            elif not reply.cancelled() and reply.exception() is None:
                for part in reply.result():
                    part.close()


async def _run_reqrep_pattern(args, pattern, routed_request):
    finish_timeout_ms = args.finish_timeout_ms
    requester_factory = (
        zlink.create_router_socket if routed_request else zlink.create_dealer_socket
    )
    with (
        perf_context() as ctx,
        zlink.create_router_socket(ctx) as replier,
        requester_factory(ctx) as requester,
    ):
        requester.set_routing_id(b"SENDER")
        if routed_request:
            replier.set_routing_id(b"RECEIVER")
            requester.router_options.mandatory = True

            def request():
                return requester.request(b"RECEIVER")
        else:
            request = requester.request

        connect_pair(replier, requester, args, pattern.lower())

        measurement = SingleMeasurement(args)
        with zlink.create_poller() as poller, zlink.create_received() as storage:
            # The public poller settles the request futures inline on this loop's thread.
            events = zlink.create_poll_events(1)
            poller.add_socket(requester, zlink.PollEventFlag.POLLCOMPLETION, 0)
            recv = replier.recv_into
            recv_options = replier.options
            for phase, first_sequence, deadline_ns in measurement.batches():
                await _exchange(
                    request, recv, recv_options, storage, poller, events,
                    measurement=measurement, phase=phase,
                    first_sequence=first_sequence, deadline_ns=deadline_ns,
                    finish_timeout_ms=finish_timeout_ms,
                )

            measurement.finish(pattern)


def run_reqrep_pattern(argv, *, pattern, routed_request):
    args = parse_single_args(argv, pattern=pattern, reqrep=True)
    asyncio.run(_run_reqrep_pattern(args, pattern, routed_request))
