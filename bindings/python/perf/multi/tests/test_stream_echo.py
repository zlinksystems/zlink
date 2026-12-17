import asyncio
import io
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import zlink

import perf_multi_stream_server as stream


@pytest.mark.parametrize(
    "deferred_error",
    [None, zlink.SubmitResult.NOT_FOUND, zlink.SubmitResult.INVALID_STATE],
)
def test_stream_echo_waits_only_for_backpressure(monkeypatch, deferred_error):
    server, context, poller = Mock(), Mock(), Mock()
    packet = zlink.StreamPacket()
    route = zlink.RoutingId.from_(b"route")
    admission = None
    trace = []
    packets = iter([
        (b"H", b"first"),
        (b"\x00\x01", b"last"),
        (b"", stream.STOP_TOKEN),
    ])
    frames = [
        b"\x00\x01\x00\x00\x00\x05Hfirst",
        b"\x00\x02\x00\x00\x00\x04\x00\x01last",
    ]
    deferred_exception = (
        None if deferred_error is None else zlink.SubmitError(deferred_error, 0)
    )

    def receive(out, *, flags):
        assert out is packet
        assert flags == zlink.RecvFlags.DONT_WAIT
        assert out.is_empty
        assert admission is None or admission.done()
        parts = next(packets, None)
        if parts is None:
            return False
        header, body = parts
        trace.append("recv")
        out.routing_id = route
        out.header = SimpleNamespace(data=memoryview(header), close=Mock())
        out.body = SimpleNamespace(data=memoryview(body), close=Mock())
        return True

    def send(routing_id):
        assert routing_id is route
        assert packet.is_empty
        assert asyncio.current_task() is owner
        return SimpleNamespace(message=lambda frame: SimpleNamespace(
            submit=lambda: submit(frame)
        ))

    def submit(frame):
        nonlocal admission
        assert type(frame) is bytes
        expected = frames.pop(0)
        assert frame == expected
        trace.append("submit")
        if frame.endswith(b"first"):
            admission = asyncio.get_running_loop().create_future()
            return SimpleNamespace(result=zlink.SubmitResult.BACKPRESSURED, admitted=admission)
        return SimpleNamespace(result=zlink.SubmitResult.OK)

    def poll(_, timeout):
        assert 0 < timeout <= 100
        if admission is None or admission.done():
            trace.append("ready")
            return 1
        trace.append("poll")
        if deferred_exception is None:
            admission.set_result(None)
        else:
            admission.set_exception(deferred_exception)
        return 1

    server.recv_packet_into.side_effect = receive
    server.send.side_effect = send
    poller.wait.side_effect = poll
    monkeypatch.setattr(stream.sys, "stdin", io.StringIO("START,64\n"))
    monkeypatch.setattr(stream, "perf_server_context", lambda: nullcontext(context))
    monkeypatch.setattr(stream, "wait_connection_ready_count", Mock())
    monkeypatch.setattr(stream, "apply_multi_socket_options", Mock())
    monkeypatch.setattr(stream, "print_multi_auto_hwm_detail", Mock())
    monkeypatch.setattr(stream.zlink, "create_stream_socket", lambda _: nullcontext(server))
    monkeypatch.setattr(stream.zlink, "StreamPacket", lambda: packet)
    monkeypatch.setattr(stream.zlink, "create_poller", lambda: nullcontext(poller))
    events = Mock()
    events.has_event.return_value = True
    monkeypatch.setattr(stream.zlink, "create_poll_events", lambda _: events)

    async def run():
        nonlocal owner
        owner = asyncio.current_task()
        await stream.main(["--clients", "1", "--msg-size", "64"])

    owner = None
    if deferred_error is not None:
        with pytest.raises(zlink.SubmitError) as caught:
            asyncio.run(asyncio.wait_for(run(), timeout=2))
        assert caught.value is deferred_exception
    else:
        asyncio.run(asyncio.wait_for(run(), timeout=2))

    expected = ["ready", "recv", "submit", "poll"]
    if deferred_error is None:
        expected += ["ready", "recv", "submit", "recv"]
        assert not frames
    else:
        assert len(frames) == 1
    assert trace == expected
    assert packet.is_empty
