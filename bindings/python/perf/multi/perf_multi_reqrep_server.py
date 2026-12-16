import errno
from collections import Counter, deque
import sys
import threading

import zlink

from perf_multi_common import (
    apply_multi_socket_options,
    benchmark_endpoint,
    configure_multi_tls_server,
    measurement_part_count,
    parse_server_args,
    PERF_MULTI_AUX_POLL_WAIT_MS,
    perf_server_context,
    recv_nonblocking,
    safe_poll,
)


def submit_reqrep_reply(request, parts):
    """Return None only when the same request must wait for POLLOUT."""
    try:
        request.reply().messages(*parts).submit()
        return True
    except zlink.SubmitError as exc:
        if exc.result == zlink.SubmitResult.BACKPRESSURED and exc.internal_errno in (
            errno.EAGAIN, errno.EWOULDBLOCK
        ):
            return None
        if exc.result in {
            zlink.SubmitResult.NOT_CONNECTED,
            zlink.SubmitResult.NOT_FOUND,
        }:
            return False
        raise


def run_reqrep_server(argv, *, endpoint_token, routed_server):
    args = parse_server_args(argv)
    endpoint = benchmark_endpoint(args.transport, endpoint_token)
    stop = threading.Event()

    def wait_stop():
        for line in sys.stdin:
            if line.strip().upper() in {"STOP", "QUIT"}:
                stop.set()
                return
        stop.set()

    threading.Thread(target=wait_stop, daemon=True).start()

    with perf_server_context() as ctx:
        with zlink.create_router_socket(ctx) as router:
            if routed_server:
                router.set_routing_id(b"SERVER")
            configure_multi_tls_server(router, args.transport)
            apply_multi_socket_options(router)
            router.bind(endpoint)
            print(f"READY,{endpoint}", flush=True)

            with zlink.create_poller() as poller:
                poller.add_socket(router, zlink.PollEventFlag.POLLIN, 0)
                poll_events = zlink.create_poll_events(1)
                _serve_replies(router, poller, poll_events, stop)


def _serve_replies(router, poller, events, stop):
    flags = zlink.PollEventFlag
    pending = deque()
    by_route = Counter()
    storage = zlink.create_received()
    mask = flags.POLLIN

    def submit(request):
        result = submit_reqrep_reply(request, request.parts)
        if result is False and not stop.is_set():
            raise RuntimeError("request route disappeared before STOP")
        return result is not None

    try:
        while not stop.is_set():
            wanted = flags.POLLIN | flags.POLLOUT if pending else flags.POLLIN
            if wanted != mask:
                poller.modify_socket(router, wanted)
                mask = wanted
            if not safe_poll(poller, events, PERF_MULTI_AUX_POLL_WAIT_MS) or stop.is_set():
                continue
            if events.has_event(0, flags.POLLIN):
                while not stop.is_set():
                    request = recv_nonblocking(router, storage=storage)
                    if request is None:
                        break
                    parts = request.parts
                    if len(parts) != measurement_part_count() or (
                        len(parts) == 2 and len(parts[1]) != 0
                    ):
                        raise RuntimeError("invalid measured multipart request")
                    route = request.routing_id
                    if route is None or request.reply_token is None:
                        raise RuntimeError("request is missing routing correlation metadata")
                    if route in by_route or not submit(request):
                        pending.append(request)
                        by_route[route] += 1
                        storage = zlink.create_received()
                    else:
                        request.close()
            if pending and events.has_event(0, flags.POLLOUT):
                request = pending[0]
                if submit(request):
                    route = request.routing_id
                    by_route[route] -= 1
                    if not by_route[route]:
                        del by_route[route]
                    pending.popleft().close()
                else:
                    pending.rotate(-1)
    finally:
        storage.close()
        for request in pending:
            request.close()


__all__ = ["run_reqrep_server"]
