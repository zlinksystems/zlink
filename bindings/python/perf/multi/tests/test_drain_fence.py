import asyncio
import io
import socket
import threading
import time
from collections import Counter

import pytest
import zlink

import perf_multi_common as relay
import perf_multi_dealer_router_client as echo_client
import perf_multi_reqrep_client as reqrep_client
import perf_multi_reqrep_server as reqrep_server
import perf_multi_sendsend as sendsend
from perf_multi_common import apply_multi_socket_options, perf_server_context
from perf_multi_measurement import PHASE_ACTIVE, PHASE_DRAIN_FENCE, PHASE_LATENCY, metric_header


@pytest.mark.parametrize("inject_delay", [False, True], ids=["control", "900ms-delay"])
@pytest.mark.parametrize("reqrep", [True, False], ids=["reqrep", "sendsend"])
def test_paced_starts_after_connection_fences(monkeypatch, inject_delay, reqrep):
    run_id = 1
    size = 64
    first_active = None
    paced_routes = set()
    late_active = []
    fences = Counter()
    fences_at_paced_start = None
    delayed = False
    server = reqrep_server if reqrep else relay
    client = reqrep_client if reqrep else echo_client
    submit_owner = reqrep_client if reqrep else sendsend
    submit_name = "submit_managed_request" if reqrep else "submit_routed"
    receive = server.recv_nonblocking
    submit = getattr(submit_owner, submit_name)

    def observe_submit(sock, payload, **kwargs):
        nonlocal first_active, fences_at_paced_start
        phase, _, _ = metric_header(payload, size, run_id)
        submission = submit(sock, payload, **kwargs)
        if submission.result == zlink.SubmitResult.OK:
            if phase == PHASE_ACTIVE:
                if first_active is None:
                    first_active = time.monotonic()
                # Keep the fixture below HWM while the server is stalled.
                time.sleep(0.002)
            elif phase == PHASE_LATENCY:
                if fences_at_paced_start is None:
                    fences_at_paced_start = fences.copy()
                paced_routes.add(bytes(sock.get_routing_id()))
        return submission

    def observe_receive(*args, **kwargs):
        nonlocal delayed
        if inject_delay and not delayed and first_active is not None:
            if time.monotonic() >= first_active + 0.8:
                delayed = True
                time.sleep(0.9)
        request = receive(*args, **kwargs)
        if request is not None:
            phase, _, _ = metric_header(request.parts[0].data, size, run_id)
            route = bytes(request.routing_id)
            if phase == PHASE_ACTIVE and route in paced_routes:
                late_active.append(route)
            elif phase == PHASE_DRAIN_FENCE:
                fences[route] += 1
        return request

    monkeypatch.setattr(client, "benchmark_run_id", lambda: run_id)
    monkeypatch.setattr(submit_owner, submit_name, observe_submit)
    monkeypatch.setattr(client.sys, "stdin", io.StringIO("STOP\n"))
    monkeypatch.setattr(server, "recv_nonblocking", observe_receive)
    stop = threading.Event()
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        endpoint = f"tcp://127.0.0.1:{probe.getsockname()[1]}"

    with perf_server_context() as ctx, zlink.create_router_socket(ctx) as router:
        apply_multi_socket_options(router)
        router.bind(endpoint)
        def serve():
            if reqrep:
                with zlink.create_poller() as poller:
                    poller.add_socket(router, zlink.PollEventFlag.POLLIN, 0)
                    reqrep_server._serve_replies(router, poller, zlink.create_poll_events(1), stop)
            else:
                asyncio.run(relay.relay_until_stop(router, stop))

        receiver = threading.Thread(target=serve)
        receiver.start()
        try:
            argv = ["--endpoint", endpoint, "--duration", "1", "--clients", "2"]
            if reqrep:
                asyncio.run(client.run_reqrep_client(
                    argv, pattern="DEALER_ROUTER_REQREP", routed_request=False,
                ))
            else:
                asyncio.run(client.main(argv))
        finally:
            stop.set()
            receiver.join()

    print(
        f"delay={delayed} paced routes={sorted(paced_routes)} late active={len(late_active)} "
        f"fences at paced start={dict(fences_at_paced_start or {})}"
    )
    assert delayed == inject_delay
    assert paced_routes == {b"CLIENT-0", b"CLIENT-1"}
    assert len(late_active) == 0
    assert fences_at_paced_start == fences == {route: 1 for route in paced_routes}
