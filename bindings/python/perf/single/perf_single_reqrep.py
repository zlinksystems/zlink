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
)

from perf_metrics import HEADER_MAGIC, _HEADER_UNPACK_FROM, stamp_single_payload


_PROBE_PAYLOAD = b"__zlink_perf_reqrep_probe__"
# Core uses a five-second default for zero and has no infinite request option.
# Use its largest socket default so the runner case timeout governs the wait.
_MAX_CORE_REQUEST_TIMEOUT_MS = (1 << 31) - 1


def _exchange(
    request, recv, storage, poller, events, *,
    measurement=None, phase=0, first_sequence=0, deadline_ns=0,
):
    if measurement is None:
        outgoing = measurement_parts(_PROBE_PAYLOAD)
        batch_size = 1
    else:
        payload = measurement.payload
        outgoing = measurement_parts(payload)
        batch_size = measurement.args.batch
        run_id = measurement.run_id
        msg_size = measurement.args.msg_size
        sample = measurement.sampler.add
    stamp = stamp_single_payload
    block = zlink.RecvFlags.NONE
    drain = zlink.RecvFlags.DONT_WAIT
    now_ns = time.monotonic_ns
    unpack_header = _HEADER_UNPACK_FROM
    part_count = len(outgoing)
    pending = deque()
    try:
        for sequence in range(first_sequence, first_sequence + batch_size):
            if measurement is not None:
                stamp(payload, phase, run_id, sequence, msg_size)
            submission = request().messages(*outgoing).submit()
            pending.append(submission.reply)
            if submission.result != zlink.SubmitResult.OK:
                raise RuntimeError(f"request submission failed: {submission.result.name}")

        for index in range(len(pending)):
            if not index or not recv(storage, flags=drain):
                recv(storage, flags=block)
            storage.reply().messages(*storage.parts).submit()

        while pending:
            reply = pending[0]
            while not reply.done():
                poller.wait(events, -1)
            parts = pending.popleft().result()
            try:
                if not phase:
                    continue
                completed_ns = now_ns()
                if completed_ns >= deadline_ns or len(parts) != part_count:
                    continue
                if part_count == 2 and not parts[1].is_empty():
                    continue
                payload = parts[0].data
                if len(payload) != msg_size:
                    continue
                magic, actual_run, actual_phase, actual_size, _, sent_ns = unpack_header(payload, 0)
                if (
                    magic == HEADER_MAGIC and actual_run == run_id
                    and actual_phase == phase and actual_size == msg_size
                ):
                    sample(completed_ns - sent_ns if 0 < sent_ns <= completed_ns else 0)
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
            requester.router_options.request_timeout_ms = _MAX_CORE_REQUEST_TIMEOUT_MS
            replier.router_options.mandatory = True

            def request():
                return requester.request(b"SERVER")
        else:
            requester.set_routing_id(b"DEALER-REQ")
            requester.dealer_options.request_timeout_ms = _MAX_CORE_REQUEST_TIMEOUT_MS
            request = requester.request

        connect_pair(replier, requester, args, pattern.lower())

        measurement = SingleMeasurement(args)
        with zlink.create_poller() as poller, zlink.create_received() as storage:
            # The public poller settles the request futures inline on this loop's thread.
            events = zlink.create_poll_events(1)
            poller.add_socket(requester, zlink.PollEventFlag.POLLCOMPLETION, 0)
            recv = replier.recv_into
            _exchange(request, recv, storage, poller, events)

            def batch(phase, first_sequence, deadline_ns):
                _exchange(
                    request, recv, storage, poller, events,
                    measurement=measurement, phase=phase,
                    first_sequence=first_sequence, deadline_ns=deadline_ns,
                )

            measurement.run(pattern, batch)


def run_reqrep_pattern(argv, *, pattern, routed_request):
    args = parse_single_args(argv, pattern=pattern, reqrep=True)
    asyncio.run(_run_reqrep_pattern(args, pattern, routed_request))
