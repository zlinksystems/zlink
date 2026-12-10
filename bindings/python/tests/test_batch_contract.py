# SPDX-License-Identifier: MPL-2.0

import asyncio
from contextlib import ExitStack
import socket
import struct

import pytest
import zlink


def test_receive_batch_limit_order_and_no_prefetch(pair):
    sender, receiver, ordinary = pair
    for value in (b"first", b"second"):
        sender.send().messages(value, b"").submit_sync()

    batch = receiver.recv_batch(3)
    assert batch.result is zlink.RecvResult.NO_DATA
    with ExitStack() as stack:
        assert [stack.enter_context(row).to_bytes_list() for row in batch.records] == [
            [b"first", b""], [b"second", b""],
        ]

    for value in (b"third", b"fourth"):
        sender.send().message(value).submit_sync()
    batch = receiver.recv_batch(1)
    assert batch.result is zlink.RecvResult.OK
    assert len(batch.records) == 1
    with batch.records[0] as row:
        assert row.to_bytes_list() == [b"third"]
    assert receiver.recv_into(ordinary, flags=zlink.RecvFlags.DONT_WAIT)
    assert ordinary.to_bytes_list() == [b"fourth"]
    with pytest.raises(ValueError):
        receiver.recv_batch(0)


def test_send_batch_accepts_all_in_order(managed_link):
    sender, receiver, ordinary, route = managed_link
    with zlink.Message.from_(b"first") as first:
        records = [
            (route[0], parts) if route else parts
            for parts in ((first, b""), (b"second",))
        ]
        result = sender.send_batch(records)
        assert result.accepted_count == 2
        assert result.result is zlink.SubmitResult.OK
        assert result.unsubmitted == []
        assert first.to_bytes() == b""
        for parts in ([b"first", b""], [b"second"]):
            assert receiver.recv_into(ordinary)
            assert ordinary.to_bytes_list() == parts


def test_send_batch_backpressure_returns_owned_suffix():
    with ExitStack() as stack:
        context = stack.enter_context(zlink.create_context())
        sender = stack.enter_context(zlink.create_pair_socket(context))
        receiver = stack.enter_context(zlink.create_pair_socket(context))
        poller = stack.enter_context(zlink.create_poller())
        ordinary = stack.enter_context(zlink.create_received())
        sender.options.send_high_water_mark = 1024
        receiver.options.receive_high_water_mark = 1024
        receiver.options.receive_timeout_ms = 1000
        receiver.bind("inproc://batch-backpressure")
        sender.connect("inproc://batch-backpressure")
        poller.add_socket(sender, zlink.PollEventFlag.POLLCOMPLETION, 0)
        payloads = [bytes([i]) * 4096 for i in range(12)]
        messages = [stack.enter_context(zlink.Message.from_(data)) for data in payloads]
        records = [(part,) for part in messages]

        result = sender.send_batch(records)
        accepted = result.accepted_count
        assert 0 < accepted < len(records)
        assert result.result is zlink.SubmitResult.BACKPRESSURED
        assert result.unsubmitted == records[accepted:]
        for index, part in enumerate(messages):
            assert part.to_bytes() == (b"" if index < accepted else payloads[index])
        for payload in payloads[:accepted]:
            assert receiver.recv_into(ordinary)
            assert ordinary.to_bytes_list() == [payload]
        assert not receiver.recv_into(ordinary, flags=zlink.RecvFlags.DONT_WAIT)
        assert poller.wait(zlink.create_poll_events(1), 0) == 0

        for record, payload in zip(result.unsubmitted, payloads[accepted:]):
            sender.send().messages(*record).submit_sync()
            assert receiver.recv_into(ordinary)
            assert ordinary.to_bytes_list() == [payload]


def test_send_batch_validation_submits_nothing(pair):
    sender, receiver, ordinary = pair
    payload = b"owned" * 1024
    with zlink.Message.from_(payload) as message:
        ref_count = message.ref_count()
        with pytest.raises(TypeError):
            sender.send_batch([(message,), (b"staged", object())])
        assert message.to_bytes() == payload
        assert message.ref_count() == ref_count
        assert not receiver.recv_into(ordinary, flags=zlink.RecvFlags.DONT_WAIT)

        parts = iter((message,))
        with pytest.raises(TypeError, match="record parts must be a sequence"):
            sender.send_batch([(b"would send",), parts])
        assert next(parts) is message
        assert not receiver.recv_into(ordinary, flags=zlink.RecvFlags.DONT_WAIT)


def test_stream_send_batch_rejects_invalid_routing_id_before_native_submit(monkeypatch):
    import zlink._runtime.sockets.socket_base as socket_base

    with zlink.create_context() as context, zlink.create_stream_socket(context) as stream:
        calls = []
        monkeypatch.setattr(
            socket_base._native_extension,
            "send_batch",
            lambda *args: calls.append(args),
        )
        with pytest.raises(zlink.SubmitError) as error:
            stream.send_batch([(b"short", (b"payload",))])
        assert error.value.result is zlink.SubmitResult.INVALID_ARGUMENT
        assert calls == []


def test_receive_batch_relays_received_records(managed_link):
    sender, receiver, ordinary, route = managed_link
    expected = [b"multipart", b"", b"relay"]
    sender.send(*route).messages(*expected).submit_sync()
    assert receiver.recv_into(ordinary)
    single_target = (ordinary.routing_id,) if not route else ()
    receiver.send(*single_target).messages(*ordinary.parts).submit_sync()
    assert sender.recv_into(ordinary)
    assert ordinary.to_bytes_list() == expected

    sender.send(*route).messages(*expected).submit_sync()
    batch = receiver.recv_batch(1)
    assert batch.result is zlink.RecvResult.OK
    with batch.records[0] as row:
        if not route:
            assert row.routing_id is not None
            assert row.route_generation != 0
        assert receiver.send_batch([row]).accepted_count == 1
        assert row.to_bytes_list() == expected
    assert sender.recv_into(ordinary)
    assert ordinary.to_bytes_list() == expected


def test_receive_batch_stops_on_core_capacity_and_leaves_record_in_core(pair):
    sender, receiver, ordinary = pair
    multipart = [bytes([part]) for part in range(9)]
    sender.send().message(b"before").submit_sync()
    sender.send().messages(*multipart).submit_sync()
    sender.send().message(b"after").submit_sync()

    batch = receiver.recv_batch(3)
    assert batch.result is zlink.RecvResult.BUFFER_TOO_SMALL
    assert len(batch.records) == 1
    with batch.records[0] as record:
        assert record.to_bytes_list() == [b"before"]
    assert receiver.recv_into(ordinary, flags=zlink.RecvFlags.DONT_WAIT)
    assert ordinary.to_bytes_list() == multipart
    assert receiver.recv_into(ordinary, flags=zlink.RecvFlags.DONT_WAIT)
    assert ordinary.to_bytes_list() == [b"after"]


def test_send_batch_rejects_message_shared_by_two_records(pair):
    sender, receiver, ordinary = pair
    with zlink.Message.from_(b"shared") as part:
        with pytest.raises(ValueError):
            sender.send_batch([(part,), (part,)])
        assert part.to_bytes() == b"shared"
        assert not receiver.recv_into(ordinary, flags=zlink.RecvFlags.DONT_WAIT)


def test_stream_batch_uses_routed_whole_message_send(stream_link):
    server, peer, rid = stream_link
    with zlink.Message.from_(b"stream") as part:
        result = server.send_batch([(rid, (part,))])
        assert result.result is zlink.SubmitResult.OK
        assert result.accepted_count == 1
        assert part.to_bytes() == b""
    data = bytearray()
    while len(data) < len(b"stream"):
        chunk = peer.recv(len(b"stream") - len(data))
        assert chunk
        data.extend(chunk)
    assert data == b"stream"


def test_receive_batch_preserves_each_router_reply_token():
    async def exchange():
        with (
            zlink.create_context() as context,
            zlink.create_router_socket(context) as server,
            zlink.create_dealer_socket(context) as client,
            zlink.create_poller() as poller,
            zlink.create_poller() as ingress,
            ExitStack() as stack,
        ):
            server.bind("inproc://batch-reply-token")
            client.connect("inproc://batch-reply-token")
            poller.add_socket(client, zlink.PollEventFlag.POLLCOMPLETION, 0)
            ingress.add_socket(server, zlink.PollEventFlag.POLLIN, 0)
            events = zlink.create_poll_events(1)
            pending = []
            for data in (b"a", b"b"):
                submission = client.request().message(data).submit()
                assert submission.result is zlink.SubmitResult.OK
                pending.append(submission.reply)
            rows = []
            while len(rows) < 2:
                assert ingress.wait(events, 1000) == 1
                batch = server.recv_batch(2 - len(rows))
                assert batch.result in (zlink.RecvResult.OK, zlink.RecvResult.NO_DATA)
                assert batch.records
                rows.extend(stack.enter_context(row) for row in batch.records)
            first, second = rows
            assert first.routing_id == second.routing_id
            assert first.route_generation == second.route_generation != 0
            assert first.reply_token != second.reply_token
            for row in (second, first):
                row.reply().messages(*row.parts).submit()
            while not all(reply.done() for reply in pending):
                assert poller.wait(events, 1000) > 0
            for reply, expected in zip(pending, (b"a", b"b")):
                (part,) = reply.result()
                with part:
                    assert part.to_bytes() == expected

    asyncio.run(exchange())


def test_stream_packet_batch_preserves_header_body_and_routing_id():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        host, port = probe.getsockname()
    with (
        zlink.create_context() as context,
        zlink.create_stream_socket(context) as server,
        zlink.create_poller() as poller,
        ExitStack() as stack,
    ):
        server.stream_options.recv_mode = zlink.StreamRecvMode.PACKET
        server.bind(f"tcp://{host}:{port}")
        peer = stack.enter_context(socket.create_connection((host, port), timeout=1))
        poller.add_socket(server, zlink.PollEventFlag.POLLIN, 0)
        frame = struct.pack("!HI", 1, 4) + b"hbody"
        peer.sendall(frame)
        assert poller.wait(zlink.create_poll_events(1), 1000) == 1
        batch = server.recv_batch(2)
        assert batch.result is zlink.RecvResult.NO_DATA
        (record,) = batch.records
        with record:
            assert record.to_bytes_list() == [b"h", b"body"]
            assert len(bytes(record.routing_id)) == 4
