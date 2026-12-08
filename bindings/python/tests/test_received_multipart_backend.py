# SPDX-License-Identifier: MPL-2.0

import asyncio
import pytest

import zlink


def test_native_receive_inline_and_heap_parts_close_independently():
    # 1 and 2 parts use the inline native storage, 3 parts the heap path.
    with (
        zlink.create_context() as context,
        zlink.create_pair_socket(context) as sender,
        zlink.create_pair_socket(context) as receiver,
        zlink.create_received() as received,
    ):
        sender.options.linger_ms = receiver.options.linger_ms = 0
        receiver.options.receive_timeout_ms = 1000
        receiver.bind("inproc://inline-heap-parts")
        sender.connect("inproc://inline-heap-parts")
        for payloads in ([b"one"], [b"head", b""], [b"a", b"b", b"c"]):
            sender.send().messages(*payloads).submit_sync()
            assert receiver.recv_into(received)
            parts = received.parts
            assert [part.to_bytes() for part in parts] == payloads
            parts[0].close()
            assert [part.to_bytes() for part in parts[1:]] == payloads[1:]


def test_router_recv_into_uses_trusted_core_routing_id(monkeypatch):
    with (
        zlink.create_context() as context,
        zlink.create_dealer_socket(context) as dealer,
        zlink.create_router_socket(context) as router,
        zlink.create_received() as received,
    ):
        dealer.options.linger_ms = router.options.linger_ms = 0
        dealer.set_routing_id(b"trusted-peer")
        router.bind("inproc://trusted-router-rid")
        dealer.connect("inproc://trusted-router-rid")

        async def send():
            submission = dealer.send().messages(b"payload", b"").submit()
            return await submission.admitted

        assert asyncio.run(send()) is None

        def reject_revalidation(cls, value):
            raise AssertionError("Core routing id was redundantly revalidated")

        monkeypatch.setattr(zlink.RoutingId, "from_", classmethod(reject_revalidation))
        assert router.recv_into(received)
        assert received.routing_id == b"trusted-peer"
        assert received.to_bytes_list() == [b"payload", b""]


def test_multipart_receive_wraps_each_part_in_order_and_keeps_its_snapshot():
    with (
        zlink.create_context() as context,
        zlink.create_pair_socket(context) as sender,
        zlink.create_pair_socket(context) as receiver,
        zlink.create_received() as received,
    ):
        sender.options.linger_ms = receiver.options.linger_ms = 0
        receiver.options.receive_timeout_ms = 1000
        sender.bind("inproc://multipart-backend")
        receiver.connect("inproc://multipart-backend")
        sender.send().messages(b"a", b"", b"b").submit_sync()

        assert receiver.recv_into(received)
        views = [part.data for part in received]
        received.close()
        assert [bytes(view) for view in views] == [b"a", b"", b"b"]


def test_recv_into_replaces_unread_parts_and_preserves_materialized_snapshots():
    with (
        zlink.create_context() as context,
        zlink.create_pair_socket(context) as sender,
        zlink.create_pair_socket(context) as receiver,
        zlink.create_received() as received,
    ):
        sender.options.linger_ms = receiver.options.linger_ms = 0
        receiver.options.receive_timeout_ms = 1000
        sender.bind("inproc://multipart-replacement")
        receiver.connect("inproc://multipart-replacement")

        sender.send().messages(b"unread", b"").submit_sync()
        assert receiver.recv_into(received)
        assert len(received) == 2
        assert received.to_bytes_list() == [b"unread", b""]

        sender.send().messages(b"next", b"tail").submit_sync()
        assert receiver.recv_into(received)
        first = received.first_part()
        parts = received.parts
        assert received.parts is parts
        assert parts == tuple(received)
        assert first is parts[0]
        assert len(first) == 4
        assert first.to_bytes() == b"next"
        view = first.data
        assert not receiver.recv_into(received, flags=zlink.RecvFlags.DONT_WAIT)
        assert received.parts is parts

        sender.send().message(b"single").submit_sync()
        assert receiver.recv_into(received)
        assert len(received) == 1
        assert received.is_single_part()
        assert len(received.single_part_or_throw()) == 6
        assert bytes(view) == b"next"
        received.close()
        assert len(received) == 0
        assert received.parts == ()
        assert received.to_bytes_list() == []
        assert bytes(view) == b"next"

        sender.send().message(b"closed unread").submit_sync()
        assert receiver.recv_into(received)
        received.close()
        assert received.parts == ()


def test_recv_into_parts_can_close_independently(pair):
    sender, receiver, received = pair
    sender.send().messages(b"first", b"second").submit_sync()
    assert receiver.recv_into(received)
    first, second = received.parts
    first_snapshot = first.data

    first.close()
    first.close()

    with pytest.raises(RuntimeError, match="received message is closed"):
        first.to_bytes()
    assert second.to_bytes() == b"second"
    assert bytes(first_snapshot) == b"first"


@pytest.mark.parametrize("old_payloads", [(b"first",), (b"first", b"")])
def test_recv_into_closes_previous_owner_even_with_retained_parts(pair, old_payloads):
    sender, receiver, received = pair
    sender.send().messages(*old_payloads).submit_sync()
    assert receiver.recv_into(received)
    old_parts = received.parts
    old_owner = received._owner
    snapshots = tuple(part.data for part in old_parts)

    assert not receiver.recv_into(received, flags=zlink.RecvFlags.DONT_WAIT)
    assert received.parts is old_parts
    assert tuple(part.to_bytes() for part in old_parts) == old_payloads

    sender.send().messages(b"replacement", b"tail").submit_sync()
    assert receiver.recv_into(received)

    assert received.parts is not old_parts
    assert received.to_bytes_list() == [b"replacement", b"tail"]
    assert all(old is not new for old, new in zip(old_parts, received.parts))
    for index, part in enumerate(old_parts):
        with pytest.raises(RuntimeError, match="received message is closed"):
            old_owner.to_bytes(index)
        with pytest.raises(RuntimeError, match="received message is closed"):
            part.to_bytes()
        part.close()
    assert tuple(bytes(view) for view in snapshots) == old_payloads
    assert received.to_bytes_list() == [b"replacement", b"tail"]
