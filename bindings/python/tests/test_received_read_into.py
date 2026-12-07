# SPDX-License-Identifier: MPL-2.0

import sys
import ctypes

import pytest
import zlink
from zlink._runtime.sockets.socket_base import _MessageSocket


def _received(payload):
    context = zlink.create_context()
    sender = zlink.create_pair_socket(context)
    receiver = zlink.create_pair_socket(context)
    received = zlink.create_received()
    sender.options.linger_ms = receiver.options.linger_ms = 0
    sender.options.send_timeout_ms = 1000
    receiver.options.receive_timeout_ms = 1000
    endpoint = f"inproc://received-read-into-{id(context)}"
    sender.bind(endpoint)
    receiver.connect(endpoint)
    sender.send().messages(payload, b"").submit_sync()
    assert receiver.recv_into(received)
    return context, sender, receiver, received, received.first_part()


def _assert_read_into_contract(part, payload):
    with pytest.raises(TypeError):
        part.read_into(b"xxxx")
    with pytest.raises(TypeError):
        part.read_into(object())
    with pytest.raises(ValueError):
        part.read_into(bytearray(8), -1)
    with pytest.raises(ValueError):
        part.read_into(bytearray(8), len(part) + 1)
    short = bytearray(3)
    assert part.read_into(short) == 3
    assert short == payload[:3]
    target = bytearray(b"!!!!!!!!!!")
    copied = min(len(target), len(payload) - 2)
    assert part.read_into(target, 2) == copied
    assert target[:copied] == payload[2 : 2 + copied]
    assert target[copied:] == b"!" * (len(target) - copied)
    assert part.read_into(target, len(part)) == 0
    part.close()
    with pytest.raises(Exception) as read_error:
        part.read_into(bytearray(8))
    with pytest.raises(Exception) as bytes_error:
        part.to_bytes()
    assert type(read_error.value) is type(bytes_error.value)
    assert str(read_error.value) == str(bytes_error.value)


def test_read_into_requires_writable_buffer():
    context, sender, receiver, received, part = _received(b"payload")
    try:
        with pytest.raises(TypeError):
            part.read_into(b"xxxx")
        with pytest.raises(TypeError):
            part.read_into(object())
    finally:
        received.close()
        receiver.close()
        sender.close()
        context.close()


@pytest.fixture(params=["native", "python-message", "python-owner"])
def received_part_for_buffer_export(request):
    from zlink._native.ffi import ZlinkMsg
    from zlink._runtime.handles.native_support import (
        _init_msg_from_buffer,
        _ReceivedPartsOwner,
    )
    from zlink._runtime.messaging.message_materializer import (
        create_received_message,
        received_message_from_owner,
    )

    payload = b"payload"
    if request.param == "native":
        from zlink._native import _zlink_native

        sender, receiver, received = request.getfixturevalue("pair")
        sender.send().messages(payload, b"").submit_sync()
        assert receiver.recv_into(received)
        part = received.first_part()
        assert isinstance(part, _zlink_native.ReceivedPartBase)
        yield part
        return

    if request.param == "python-message":
        msg = ZlinkMsg()
        _init_msg_from_buffer(msg, payload)
        with create_received_message(msg) as part:
            yield part
        return

    parts = (ZlinkMsg * 1)()
    _init_msg_from_buffer(parts[0], payload)
    owner = _ReceivedPartsOwner(parts, len(parts))
    try:
        yield received_message_from_owner(owner, 0)
    finally:
        owner.close()


@pytest.mark.skipif(sys.version_info < (3, 12), reason="__buffer__ requires Python 3.12")
def test_read_into_rejects_part_closed_during_buffer_export(received_part_for_buffer_export):
    part = received_part_for_buffer_export

    class ClosingBuffer:
        def __buffer__(self, flags):
            part.close()
            return memoryview(bytearray(8))

    with pytest.raises(RuntimeError):
        part.read_into(ClosingBuffer())
    with pytest.raises(RuntimeError):
        part.to_bytes()


def test_pair_received_parts_owner_read_into_contract():
    from zlink._native import _zlink_native

    payload = b"pair-data"
    context, sender, receiver, received, part = _received(payload)
    try:
        assert isinstance(part._owner, _zlink_native.NativeReceivedPartsOwner)
        _assert_read_into_contract(part, payload)
    finally:
        received.close()
        receiver.close()
        sender.close()
        context.close()


def test_read_into_validates_offset():
    context, sender, receiver, received, part = _received(b"payload")
    try:
        with pytest.raises(ValueError):
            part.read_into(bytearray(8), -1)
        with pytest.raises(ValueError):
            part.read_into(bytearray(8), len(part) + 1)
    finally:
        received.close()
        receiver.close()
        sender.close()
        context.close()


def test_read_into_copies_available_bytes_from_offset():
    context, sender, receiver, received, part = _received(b"abcdefgh")
    try:
        short = bytearray(3)
        assert part.read_into(short) == 3
        assert short == b"abc"
        offset_buffer = bytearray(b"........")
        assert part.read_into(offset_buffer, 2) == 6
        assert offset_buffer == b"cdefgh.."
        received.close()
    finally:
        received.close()
        receiver.close()
        sender.close()
        context.close()

    context, sender, receiver, received, part = _received(b"abcdefgh")
    try:
        target = bytearray(b"!!!!!!!!!!")
        assert part.read_into(target, 3) == 5
        assert target == b"defgh!!!!!"
        assert part.read_into(target, len(part)) == 0
        assert target == b"defgh!!!!!"
    finally:
        received.close()
        receiver.close()
        sender.close()
        context.close()


def test_read_into_is_snapshot_and_closed_error_matches_to_bytes():
    context, sender, receiver, received, part = _received(b"snapshot")
    target = bytearray(8)
    try:
        assert part.read_into(target) == 8
        received.close()
        assert target == b"snapshot"
        with pytest.raises(Exception) as read_error:
            part.read_into(bytearray(8))
        with pytest.raises(Exception) as bytes_error:
            part.to_bytes()
        assert type(read_error.value) is type(bytes_error.value)
        assert str(read_error.value) == str(bytes_error.value)
    finally:
        received.close()
        receiver.close()
        sender.close()
        context.close()


def test_read_into_reuses_buffer_without_allocating_blocks():
    context, sender, receiver, received, part = _received(b"h" * 40)
    target = bytearray(40)
    try:
        part.read_into(target)
        counts = (ctypes.c_ssize_t(), ctypes.c_ssize_t())
        counts[0].value = sys.getallocatedblocks()
        count = 1000
        while count:
            part.read_into(target)
            count -= 1
        counts[1].value = sys.getallocatedblocks()
        assert counts[1].value <= counts[0].value
    finally:
        received.close()
        receiver.close()
        sender.close()
        context.close()


def test_ctypes_parts_owner_read_into_contract():
    from unittest.mock import patch
    from zlink._runtime.handles.native_support import _ReceivedPartsOwner
    from zlink._runtime.sockets.socket_base import _PythonMessageSocket

    with patch.object(
        _MessageSocket, "recv_into", _PythonMessageSocket.recv_into
    ):
        context, sender, receiver, received, part = _received(b"abcdefgh")
        try:
            assert isinstance(part._owner, _ReceivedPartsOwner)
            _assert_read_into_contract(part, b"abcdefgh")
        finally:
            received.close()
            receiver.close()
            sender.close()
            context.close()


def test_router_received_parts_owner_read_into_contract():
    from unittest.mock import patch
    from zlink._runtime.handles.native_support import _ReceivedPartsOwner

    payload = b"router-data"
    with (
        zlink.create_context() as context,
        zlink.create_dealer_socket(context) as dealer,
        zlink.create_router_socket(context) as router,
        zlink.create_received() as received,
    ):
        endpoint = "inproc://read-into-router-path"
        router.options.receive_timeout_ms = dealer.options.receive_timeout_ms = 1000
        router.bind(endpoint)
        dealer.connect(endpoint)
        dealer.send().message(payload).submit_sync()
        with patch("zlink._runtime.sockets.socket_base_impl._native_extension", None):
            assert router.recv_into(received)
        part = received.first_part()
        assert isinstance(part._owner, _ReceivedPartsOwner)
        _assert_read_into_contract(part, payload)


def test_topic_received_parts_owner_read_into_contract():
    from unittest.mock import patch
    from zlink._runtime.handles.native_support import _ReceivedPartsOwner

    payload = b"topic-data"
    with (
        zlink.create_context() as context,
        zlink.create_xpub_socket(context) as publisher,
        zlink.create_xsub_socket(context) as subscriber,
        zlink.create_topic_message() as received,
    ):
        endpoint = "inproc://read-into-topic-path"
        for socket in (publisher, subscriber):
            socket.options.linger_ms = 0
            socket.options.receive_timeout_ms = 1000
        publisher.bind(endpoint)
        subscriber.connect(endpoint)
        subscriber.set_subscription("topic")
        event = zlink.create_subscription_event()
        assert publisher.receive_subscription_event_into(event)
        assert (event.topic, event.subscribed) == ("topic", True)
        publisher.publish("topic").message(payload).submit()
        with patch(
            "zlink._runtime.sockets.socket_base._native_extension", None
        ), patch("zlink._runtime.sockets.socket_base._native_subscribe_owner", None):
            assert subscriber.subscribe_into(received)
        part = received.first_part()
        assert isinstance(part._owner, _ReceivedPartsOwner)
        _assert_read_into_contract(part, payload)


@pytest.mark.parametrize("part_count", [2, 5])
def test_subscribe_into_receives_multipart_natively(part_count, monkeypatch):
    from zlink._runtime.sockets import socket_base

    topic = "topic"
    payloads = [f"part-{index}".encode() for index in range(part_count)]
    helper_calls = []
    original_helper = socket_base._receive_subscribe_owner

    def counted_helper(*args, **kwargs):
        helper_calls.append(1)
        return original_helper(*args, **kwargs)

    monkeypatch.setattr(socket_base, "_receive_subscribe_owner", counted_helper)
    with (
        zlink.create_context() as context,
        zlink.create_xpub_socket(context) as publisher,
        zlink.create_xsub_socket(context) as subscriber,
        zlink.create_topic_message() as received,
    ):
        endpoint = f"inproc://native-subscribe-{part_count}"
        for socket in (publisher, subscriber):
            socket.options.linger_ms = 0
            socket.options.receive_timeout_ms = 1000
        publisher.bind(endpoint)
        subscriber.connect(endpoint)
        subscriber.set_subscription(topic)
        event = zlink.create_subscription_event()
        assert publisher.receive_subscription_event_into(event)
        assert (event.topic, event.subscribed) == (topic, True)
        assert subscriber.subscribe_into(
            received, flags=zlink.RecvFlags.DONT_WAIT
        ) is False
        publisher.publish(topic).messages(*payloads).submit()

        assert subscriber.subscribe_into(received)
        assert received.topic == topic
        assert received.to_bytes_list() == payloads
        assert helper_calls == []


def test_subscribe_into_long_topic_uses_python_helper(monkeypatch):
    from zlink._runtime.sockets import socket_base

    topic = "t" * 300
    payloads = [b"payload", b""]
    helper_calls = []
    original_helper = socket_base._receive_subscribe_owner

    def counted_helper(*args, **kwargs):
        helper_calls.append(1)
        return original_helper(*args, **kwargs)

    monkeypatch.setattr(socket_base, "_receive_subscribe_owner", counted_helper)
    with (
        zlink.create_context() as context,
        zlink.create_xpub_socket(context) as publisher,
        zlink.create_xsub_socket(context) as subscriber,
        zlink.create_topic_message() as received,
    ):
        endpoint = "inproc://native-subscribe-long-topic"
        for socket in (publisher, subscriber):
            socket.options.linger_ms = 0
            socket.options.receive_timeout_ms = 1000
        publisher.bind(endpoint)
        subscriber.connect(endpoint)
        subscriber.set_subscription(topic)
        event = zlink.create_subscription_event()
        assert publisher.receive_subscription_event_into(event)
        assert (event.topic, event.subscribed) == (topic, True)
        publisher.publish(topic).messages(*payloads).submit()

        assert subscriber.subscribe_into(received)
        assert received.topic == topic
        assert received.to_bytes_list() == payloads
        assert helper_calls == [1]
