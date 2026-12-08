# SPDX-License-Identifier: MPL-2.0

import ctypes
import errno
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack

import pytest
import zlink
from zlink._native.ffi import ZlinkMsg, lib

# ZLINK_PY_RECV_PREFETCH does not exist on main. The tests set it so that a
# receive path that prefetches several messages would run under the same
# contracts; the current single-message path ignores it.

DONT_WAIT = zlink.RecvFlags.DONT_WAIT
POLLIN = zlink.PollEventFlag.POLLIN


def _connect(sender, receiver):
    endpoint = f"inproc://python-prefetch-{uuid.uuid4().hex}"
    receiver.bind(endpoint)
    sender.connect(endpoint)


def test_pollin_remains_ready_between_data_receives():
    with (
        zlink.create_context() as ctx,
        zlink.create_pair_socket(ctx) as sender,
        zlink.create_pair_socket(ctx) as receiver,
        zlink.create_poller() as poller,
        zlink.create_received() as received,
    ):
        _connect(sender, receiver)
        poller.add_socket(receiver, POLLIN, 7)
        events = zlink.create_poll_events(1)
        burst = (b"first", b"second", b"third")
        for payload in burst:
            sender.send().message(payload).submit_sync()
        for payload in burst:
            assert poller.wait(events, 1000) == 1
            assert events.slot(0) == 7
            assert events.revents(0) == POLLIN
            assert receiver.recv_into(received, flags=DONT_WAIT)
            assert received.to_bytes_list() == [payload]
        assert poller.wait(events, 0) == 0


def test_router_multipart_order_across_serial_thread_handoffs():
    with ExitStack() as stack:
        ctx = stack.enter_context(zlink.create_context())
        router = stack.enter_context(zlink.create_router_socket(ctx))
        router.options.receive_timeout_ms = 1000
        endpoint = f"inproc://python-prefetch-{uuid.uuid4().hex}"
        router.bind(endpoint)
        dealers = {}
        for name in (b"first", b"second"):
            dealer = stack.enter_context(zlink.create_dealer_socket(ctx))
            dealer.set_routing_id(zlink.RoutingId.from_(name))
            dealer.connect(endpoint)
            dealers[name] = dealer

        count = 10
        for index in range(count):
            for name, dealer in dealers.items():
                dealer.send().messages(name, bytes([index]), b"").submit_sync()

        def receive():
            with zlink.create_received() as received:
                assert router.recv_into(received)
                assert received.route_generation != 0
                return received.routing_id, received.to_bytes_list()

        workers = [stack.enter_context(ThreadPoolExecutor(1)) for _ in dealers]
        # Each future finishes before handing the receive role to the other thread.
        seen = {name: [] for name in dealers}
        for index in range(count * len(dealers)):
            rid, (name, sequence, tail) = workers[index % 2].submit(receive).result()
            assert rid == zlink.RoutingId.from_(name)
            assert tail == b""
            seen[name].append(sequence)
        assert seen == {name: [bytes([i]) for i in range(count)] for name in dealers}
        with zlink.create_received() as received:
            assert not router.recv_into(received, flags=DONT_WAIT)


def test_receive_timeout_only_applies_on_empty_socket():
    with (
        zlink.create_context() as ctx,
        zlink.create_pair_socket(ctx) as sender,
        zlink.create_pair_socket(ctx) as receiver,
        zlink.create_received() as received,
    ):
        _connect(sender, receiver)
        receiver.options.receive_timeout_ms = 2000
        for payload in (b"first", b"second"):
            sender.send().message(payload).submit_sync()
        for payload in (b"first", b"second"):
            assert receiver.recv_into(received)
            assert received.to_bytes_list() == [payload]
        start = time.monotonic()
        assert not receiver.recv_into(received, flags=DONT_WAIT)
        assert time.monotonic() - start < 1.0
        start = time.monotonic()
        with pytest.raises(zlink.RecvError) as raised:
            receiver.recv_into(received)
        assert raised.value.result == zlink.RecvResult.NO_DATA
        assert 1.5 <= time.monotonic() - start < 4
        assert received.to_bytes_list() == [b"second"]


def test_close_releases_unread_native_payload():
    payload = ctypes.create_string_buffer(b"x" * 256)
    released = threading.Event()
    free_fn = ctypes.CFUNCTYPE(None, ctypes.c_void_p, ctypes.c_void_p)(
        lambda _data, _hint: released.set()
    )
    native = lib()
    with (
        zlink.create_context() as ctx,
        zlink.create_pair_socket(ctx) as sender,
        zlink.create_pair_socket(ctx) as receiver,
        zlink.create_received() as received,
    ):
        receiver.options.linger_ms = 0
        _connect(sender, receiver)
        sender.send().message(b"first").submit_sync()
        msg = ZlinkMsg()
        assert (
            native.zlink_msg_init_data(ctypes.byref(msg), payload, 256, free_fn, None)
            == 0
        )
        assert (
            native.zlink_send(sender._handle, ctypes.byref(msg), 1, 0, None, None) == 0
        )
        assert receiver.recv_into(received)
        assert received.to_bytes_list() == [b"first"]
        assert not released.is_set()
        receiver.close()
        assert received.to_bytes_list() == [b"first"]
    assert released.wait(2)


def _refill_after_one_receive(hwm, burst_size, refill_size):
    with (
        zlink.create_context() as ctx,
        zlink.create_pair_socket(ctx) as sender,
        zlink.create_pair_socket(ctx) as receiver,
        zlink.create_received() as received,
    ):
        ctx.options.auto_hwm_enabled = False
        sender.options.send_high_water_mark = hwm
        receiver.options.receive_high_water_mark = hwm
        sender.options.send_timeout_ms = 0
        _connect(sender, receiver)

        def fill(payload_size):
            for count in range(256):
                try:
                    sender.send().message(b"x" * payload_size).submit_sync()
                except zlink.SubmitError as error:
                    assert error.result == zlink.SubmitResult.BACKPRESSURED
                    return count
            pytest.fail("manual byte HWM never backpressured")

        initial = fill(burst_size)
        assert initial > 1
        assert receiver.recv_into(received)
        return initial, fill(refill_size)


@pytest.mark.parametrize(
    "cap,hwm,burst_size,refill_size",
    [(8, 4096, 256, 256), (2, 8192, 2048, 64)],
    ids=["same-size", "smaller-refill"],
)
def test_hwm_refill_is_bounded(monkeypatch, cap, hwm, burst_size, refill_size):
    monkeypatch.setenv("ZLINK_PY_RECV_PREFETCH", "1")
    original, baseline_refill = _refill_after_one_receive(hwm, burst_size, refill_size)
    monkeypatch.setenv("ZLINK_PY_RECV_PREFETCH", str(cap))
    configured, prefetch_refill = _refill_after_one_receive(
        hwm, burst_size, refill_size
    )
    assert configured == original
    assert 0 <= prefetch_refill - baseline_refill <= cap


def test_subscribe_preserves_topics_and_multipart_boundaries():
    with (
        zlink.create_context() as ctx,
        zlink.create_xpub_socket(ctx) as publisher,
        zlink.create_sub_socket(ctx) as subscriber,
        zlink.create_topic_message() as received,
    ):
        endpoint = f"inproc://python-prefetch-{uuid.uuid4().hex}"
        publisher.bind(endpoint)
        subscriber.connect(endpoint)
        subscriber.set_subscription("topic")
        subscription = zlink.create_subscription_event()
        assert publisher.receive_subscription_event_into(subscription)
        assert subscription.subscribed
        assert subscription.topic == "topic"

        burst = ("topic:" + "x" * 300, "topic:next")
        for topic in burst:
            publisher.publish(topic).messages(b"first", b"", b"last").submit()
        for topic in burst:
            assert subscriber.subscribe_into(received)
            assert received.topic == topic
            assert received.to_bytes_list() == [b"first", b"", b"last"]
        assert not subscriber.subscribe_into(received, flags=DONT_WAIT)


def _subscribe(publisher, subscriber, topic="topic"):
    publisher.options.receive_timeout_ms = 1000
    _connect(subscriber, publisher)
    subscriber.set_subscription(topic)
    subscription = zlink.create_subscription_event()
    assert publisher.receive_subscription_event_into(subscription)
    assert subscription.subscribed
    assert subscription.topic == topic


@pytest.mark.parametrize("factory", [zlink.create_sub_socket, zlink.create_xsub_socket])
def test_subscribe_pollin_remains_ready(monkeypatch, factory):
    monkeypatch.setenv("ZLINK_PY_RECV_PREFETCH", "8")
    with (
        zlink.create_context() as ctx,
        zlink.create_xpub_socket(ctx) as publisher,
        factory(ctx) as subscriber,
        zlink.create_poller() as poller,
        zlink.create_topic_message() as received,
    ):
        _subscribe(publisher, subscriber)
        poller.add_socket(subscriber, POLLIN, 7)
        events = zlink.create_poll_events(1)
        burst = (b"first", b"second", b"third")
        for payload in burst:
            publisher.publish("topic").message(payload).submit()
        for payload in burst:
            assert poller.wait(events, 0) == 1
            assert events.source_kind(0) == zlink.PollSourceKind.SOCKET
            assert events.slot(0) == 7
            assert events.revents(0) == POLLIN
            assert subscriber.subscribe_into(received, flags=DONT_WAIT)
            assert received.to_bytes_list() == [payload]
        assert poller.wait(events, 0) == 0


@pytest.mark.parametrize("iteration", range(40))
def test_subscribe_order_across_serial_thread_handoffs(monkeypatch, iteration):
    monkeypatch.setenv("ZLINK_PY_RECV_PREFETCH", "8")
    with ExitStack() as stack:
        ctx = stack.enter_context(zlink.create_context())
        subscriber = stack.enter_context(zlink.create_sub_socket(ctx))
        subscriber.options.receive_timeout_ms = 1000
        publishers = [
            stack.enter_context(zlink.create_xpub_socket(ctx)) for _ in range(2)
        ]
        for publisher in publishers:
            _subscribe(publisher, subscriber)

        count = 10
        for index in range(count):
            for source, publisher in enumerate(publishers):
                topic = f"topic:{source}:" + "x" * (300 if source else 0)
                publisher.publish(topic).messages(
                    bytes([index]), b"", *([b"x"] * 20)
                ).submit()

        def receive():
            with zlink.create_topic_message() as received:
                assert subscriber.subscribe_into(received)
                return threading.get_ident(), received.topic, received.to_bytes_list()

        workers = [stack.enter_context(ThreadPoolExecutor(1)) for _ in publishers]
        seen = {0: [], 1: []}
        thread_ids = set()
        for index in range(count * len(publishers)):
            thread_id, topic, parts = workers[index % 2].submit(receive).result()
            thread_ids.add(thread_id)
            source = int(topic.split(":")[1])
            assert topic == f"topic:{source}:" + "x" * (300 if source else 0)
            assert parts[1:] == [b""] + [b"x"] * 20
            seen[source].append(parts[0])
        assert len(thread_ids) == 2
        assert seen == {source: [bytes([i]) for i in range(count)] for source in seen}
        with zlink.create_topic_message() as received:
            assert not subscriber.subscribe_into(received, flags=DONT_WAIT)


@pytest.mark.parametrize("cap", [1, 8])
def test_subscribe_timeout_only_applies_on_empty_socket(monkeypatch, cap):
    monkeypatch.setenv("ZLINK_PY_RECV_PREFETCH", str(cap))
    with (
        zlink.create_context() as ctx,
        zlink.create_xpub_socket(ctx) as publisher,
        zlink.create_sub_socket(ctx) as subscriber,
        zlink.create_topic_message() as received,
    ):
        _subscribe(publisher, subscriber)
        subscriber.options.receive_timeout_ms = 2000
        for payload in (b"first", b"second"):
            publisher.publish("topic").message(payload).submit()
        for payload in (b"first", b"second"):
            start = time.monotonic()
            assert subscriber.subscribe_into(received)
            assert time.monotonic() - start < 1.0
            assert received.to_bytes_list() == [payload]
        start = time.monotonic()
        assert not subscriber.subscribe_into(received, flags=DONT_WAIT)
        assert time.monotonic() - start < 1.0
        start = time.monotonic()
        with pytest.raises(zlink.RecvError) as raised:
            subscriber.subscribe_into(received)
        assert raised.value.result == zlink.RecvResult.NO_DATA
        assert 1.5 <= time.monotonic() - start < 4
        assert received.to_bytes_list() == [b"second"]


def test_subscribe_close_releases_waiting_payload(monkeypatch):
    monkeypatch.setenv("ZLINK_PY_RECV_PREFETCH", "8")
    payload = ctypes.create_string_buffer(b"x" * 256)
    released = threading.Event()
    free_fn = ctypes.CFUNCTYPE(None, ctypes.c_void_p, ctypes.c_void_p)(
        lambda _data, _hint: released.set()
    )
    native = lib()
    with (
        zlink.create_context() as ctx,
        zlink.create_xpub_socket(ctx) as publisher,
        zlink.create_sub_socket(ctx) as subscriber,
        zlink.create_topic_message() as received,
    ):
        subscriber.options.linger_ms = 0
        _subscribe(publisher, subscriber)
        publisher.publish("topic").message(b"first").submit()
        msg = ZlinkMsg()
        assert (
            native.zlink_msg_init_data(ctypes.byref(msg), payload, 256, free_fn, None)
            == 0
        )
        assert (
            native.zlink_publish(publisher._handle, b"topic", ctypes.byref(msg), 1, 0)
            == 0
        )
        assert subscriber.subscribe_into(received)
        assert received.to_bytes_list() == [b"first"]
        assert not released.is_set()
        subscriber.close()
        assert received.to_bytes_list() == [b"first"]
    assert released.wait(2)


def _nodrop_refill_after_modelled_batch_reads(hwm, burst_size, refill_size, cap):
    """Model Core-side batch reads with the public receive API.

    This does not exercise a binding prefetch; it measures how much NODROP
    send credit returns when the subscriber reads `cap` messages at once.
    """
    with (
        zlink.create_context() as ctx,
        zlink.create_xpub_socket(ctx) as publisher,
        zlink.create_sub_socket(ctx) as subscriber,
        zlink.create_topic_message() as received,
    ):
        ctx.options.auto_hwm_enabled = False
        publisher.options.send_high_water_mark = hwm
        subscriber.options.receive_high_water_mark = hwm
        publisher.pub_options.no_drop = True
        _subscribe(publisher, subscriber)

        def fill(payload_size):
            for count in range(256):
                try:
                    publisher.publish("topic").message(b"x" * payload_size).flags(
                        zlink.SendFlags.DONT_WAIT
                    ).submit()
                except zlink.SubmitError as error:
                    assert error.result == zlink.SubmitResult.BACKPRESSURED
                    assert error.internal_errno == errno.EAGAIN
                    return count
            pytest.fail("NODROP never backpressured")

        initial = fill(burst_size)
        assert initial > 1
        assert subscriber.subscribe_into(received)
        assert received.to_bytes_list() == [b"x" * burst_size]
        # Model the Core reads of a batch using the public receive API.
        for _ in range(cap - 1):
            if not subscriber.subscribe_into(received, flags=DONT_WAIT):
                break
            assert received.to_bytes_list() == [b"x" * burst_size]
        return initial, fill(refill_size)


@pytest.mark.parametrize(
    "cap,hwm,burst_size,refill_size",
    [(8, 4096, 256, 256), (2, 8192, 2048, 64)],
    ids=["same-size", "smaller-refill"],
)
def test_subscribe_nodrop_refill_after_modelled_core_batch(
    cap, hwm, burst_size, refill_size
):
    original, baseline_refill = _nodrop_refill_after_modelled_batch_reads(
        hwm, burst_size, refill_size, 1
    )
    configured, prefetch_refill = _nodrop_refill_after_modelled_batch_reads(
        hwm, burst_size, refill_size, cap
    )
    print(
        f"NODROP {hwm=} {burst_size=} {refill_size=} {cap=} {original=} {baseline_refill=} {prefetch_refill=}"
    )
    assert configured == original
    assert prefetch_refill > baseline_refill
    if refill_size < burst_size:
        assert prefetch_refill - baseline_refill > cap


@pytest.mark.parametrize("resubscribe", [False, True], ids=["unset", "unset-then-set"])
def test_subscribe_matches_waiting_topic_at_receive(monkeypatch, resubscribe):
    monkeypatch.setenv("ZLINK_PY_RECV_PREFETCH", "8")
    with (
        zlink.create_context() as ctx,
        zlink.create_xpub_socket(ctx) as publisher,
        zlink.create_sub_socket(ctx) as subscriber,
        zlink.create_topic_message() as received,
    ):
        _subscribe(publisher, subscriber, "first")
        subscriber.set_subscription("second")
        subscription = zlink.create_subscription_event()
        assert publisher.receive_subscription_event_into(subscription)
        assert (subscription.subscribed, subscription.topic) == (True, "second")
        publisher.publish("first").message(b"a").submit()
        publisher.publish("second").message(b"b").submit()
        if resubscribe:
            subscriber.unset_subscription("second")
        assert subscriber.subscribe_into(received, flags=DONT_WAIT)
        assert received.topic == "first"
        assert received.to_bytes_list() == [b"a"]
        if not resubscribe:
            subscriber.unset_subscription("second")
            assert not subscriber.subscribe_into(received, flags=DONT_WAIT)
        else:
            subscriber.set_subscription("second")
            assert subscriber.subscribe_into(received, flags=DONT_WAIT)
            assert received.topic == "second"
            assert received.to_bytes_list() == [b"b"]
