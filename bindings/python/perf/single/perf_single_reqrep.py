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
    receive_batch,
    resolve_single_recv_timeout_ms,
)


_PROBE_PAYLOAD = b"__zlink_perf_reqrep_probe__"


def _exchange(
    request, recv, storage, poller, events, timeout_ms, payloads, on_reply=None
):
    timeout_s = timeout_ms / 1000.0
    pending = deque()
    try:
        for payload in payloads:
            operation = request().messages(*measurement_parts(payload)).timeout(timeout_s)
            submission = operation.submit()
            pending.append(submission.reply)
            if submission.result != zlink.SubmitResult.OK:
                raise RuntimeError(f"request submission failed: {submission.result.name}")

        for received in receive_batch(recv, storage, len(pending)):
            received.reply().messages(*received).submit()

        while pending:
            reply = pending[0]
            while not reply.done():
                if not poller.wait(events, timeout_ms):
                    raise RuntimeError("request completion timed out")
            parts = pending.popleft().result()
            try:
                if on_reply is not None:
                    on_reply(parts, time.monotonic_ns())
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
    timeout_ms = resolve_single_recv_timeout_ms()
    requester_factory = (
        zlink.create_router_socket if routed_request else zlink.create_dealer_socket
    )
    with (
        perf_context() as ctx,
        zlink.create_router_socket(ctx) as replier,
        requester_factory(ctx) as requester,
    ):
        replier.set_routing_id(b"SERVER")
        if routed_request:
            requester.set_routing_id(b"CLIENT")
            requester.router_options.connect_routing_id = b"SERVER"
            requester.router_options.mandatory = True
            replier.router_options.mandatory = True

            def request():
                return requester.request(b"SERVER")
        else:
            requester.set_routing_id(b"DEALER-REQ")
            request = requester.request

        connect_pair(replier, requester, args, pattern.lower(), receive_timeout_ms=timeout_ms)

        measurement = SingleMeasurement(args)
        with zlink.create_poller() as poller, zlink.create_received() as storage:
            # The public poller settles the request futures inline on this loop's thread.
            events = zlink.create_poll_events(1)
            poller.add_socket(requester, zlink.PollEventFlag.POLLCOMPLETION, 0)
            recv = replier.recv_into
            _exchange(
                request, recv, storage, poller, events, timeout_ms,
                (_PROBE_PAYLOAD,),
            )

            def batch(phase, first_sequence, deadline_ns):
                payloads = (
                    measurement.stamp(phase, first_sequence + index)
                    for index in range(args.batch)
                )

                def record(parts, completed_ns):
                    views = tuple(part.data for part in parts)
                    measurement.record(views, completed_ns, deadline_ns)

                _exchange(
                    request, recv, storage, poller, events, timeout_ms,
                    payloads, record if phase else None,
                )

            measurement.run(pattern, batch)


def run_reqrep_pattern(argv, *, pattern, routed_request):
    args = parse_single_args(argv, pattern=pattern, reqrep=True)
    asyncio.run(_run_reqrep_pattern(args, pattern, routed_request))
