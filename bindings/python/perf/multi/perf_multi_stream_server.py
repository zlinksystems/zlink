import asyncio
import sys
import threading
import time
from struct import pack

import zlink

from perf_multi_common import (
    apply_multi_socket_options,
    benchmark_endpoint,
    configure_multi_tls_server,
    parse_server_args,
    print_multi_auto_hwm_detail,
    perf_server_context,
    resolve_multi_monitor_hwm_bytes,
    resolve_multi_connect_ready_timeout_ms,
    safe_poll,
    PERF_MULTI_AUX_POLL_WAIT_MS,
    wait_monitor_event,
)
from perf_stop_token import STOP_TOKEN


def classify_control_line(line, msg_size):
    text = line.strip()
    if text in {"STOP", "QUIT"}:
        return "stop"
    if text == f"START,{msg_size}":
        return "start"
    return None


def wait_connection_ready_count(monitor, expected, timeout_ms):
    deadline = time.monotonic() + timeout_ms / 1000.0
    for _ in range(expected):
        remaining_ms = max(1, int((deadline - time.monotonic()) * 1000))
        if time.monotonic() >= deadline:
            raise RuntimeError(
                f"timed out waiting for {expected} STREAM connections"
            )
        wait_monitor_event(
            monitor,
            zlink.MonitorEventMask.CONNECTION_READY,
            timeout_ms=remaining_ms,
        )


async def main(argv=None):
    args = parse_server_args(argv or sys.argv[1:])
    endpoint = benchmark_endpoint(args.transport, "multi-stream")
    loop = asyncio.get_running_loop()
    async_stop = asyncio.Event()
    start_requested = asyncio.Event()

    def wait_control():
        for line in sys.stdin:
            command = classify_control_line(line, args.msg_size)
            if command == "start":
                loop.call_soon_threadsafe(start_requested.set)
            elif command == "stop":
                loop.call_soon_threadsafe(async_stop.set)
                return

    threading.Thread(target=wait_control, daemon=True).start()

    with perf_server_context() as ctx:
        with (
            zlink.create_stream_socket(ctx) as server,
            zlink.create_poller() as completion_poller,
        ):
            configure_multi_tls_server(server, args.transport)
            apply_multi_socket_options(server)
            server.options.tcp_no_delay = True
            server.stream_options.recv_mode = zlink.StreamRecvMode.PACKET
            monitor = server.monitor_open(
                zlink.MonitorEventMask.CONNECTION_READY,
                resolve_multi_monitor_hwm_bytes(),
            )
            server.bind(endpoint)
            completion_events = zlink.create_poll_events(1)
            flags = zlink.PollEventFlag
            receive_events = flags.POLLIN | flags.POLLCOMPLETION
            completion_poller.add_socket(server, receive_events, 0)

            print(f"READY,{endpoint}", flush=True)

            start_wait = asyncio.create_task(start_requested.wait())
            stop_wait = asyncio.create_task(async_stop.wait())
            done, pending_control = await asyncio.wait(
                {start_wait, stop_wait}, return_when=asyncio.FIRST_COMPLETED
            )
            for task in pending_control:
                task.cancel()
            await asyncio.gather(*pending_control, return_exceptions=True)
            if stop_wait in done:
                monitor.close()
                return

            # The runner only releases this owner-thread recalculation after the
            # shared raw client reports that every requested connection is ready.
            # Confirm the target-side monitor count before recalculating HWM.
            try:
                wait_connection_ready_count(
                    monitor,
                    args.clients,
                    resolve_multi_connect_ready_timeout_ms(),
                )
                ctx.recalculate_auto_hwm()
            finally:
                monitor.close()
            # The ready-count barrier proves the target application pipes are
            # attached before this connected snapshot is collected.
            print_multi_auto_hwm_detail(
                server, "endpoint", args.transport, args.msg_size, "stream"
            )
            print(f"SERVER_START_READY,{args.msg_size}", flush=True)

            packet = zlink.StreamPacket()
            admission = None
            drain_deadline = None
            try:
                while not async_stop.is_set() or admission is not None:
                    timeout = PERF_MULTI_AUX_POLL_WAIT_MS
                    if async_stop.is_set():
                        now = time.monotonic()
                        if drain_deadline is None:
                            drain_deadline = now + 10
                        if now >= drain_deadline:
                            raise TimeoutError("STREAM packet admission drain timed out")
                        timeout = min(timeout, max(1, int((drain_deadline - now) * 1000)))
                    ready = safe_poll(completion_poller, completion_events, timeout)
                    await asyncio.sleep(0)
                    if admission is not None:
                        if admission.done():
                            admission.result()
                            admission = None
                            completion_poller.modify_socket(server, receive_events)
                        continue
                    if not ready or not completion_events.has_event(0, flags.POLLIN):
                        continue
                    while not async_stop.is_set() and server.recv_packet_into(
                        packet, flags=zlink.RecvFlags.DONT_WAIT
                    ):
                        body = packet.body.data
                        if len(body) == len(STOP_TOKEN) and body == STOP_TOKEN:
                            async_stop.set()
                            break
                        frame = build_packet_frame(packet.header.data, body)
                        routing_id = packet.routing_id
                        packet.close()
                        submission = server.send(routing_id).message(frame).submit()
                        if submission.result == zlink.SubmitResult.BACKPRESSURED:
                            admission = submission.admitted
                            completion_poller.modify_socket(server, flags.POLLCOMPLETION)
                            break
            finally:
                packet.close()


def build_packet_frame(header_view, body_view):
    lengths = pack("!HI", len(header_view), len(body_view))
    return b"".join((lengths, header_view, body_view))


if __name__ == "__main__":
    asyncio.run(main())
