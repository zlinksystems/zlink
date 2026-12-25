# SPDX-License-Identifier: MPL-2.0

import asyncio
from concurrent.futures import ThreadPoolExecutor
import errno
from threading import Event
from unittest.mock import patch

import pytest
import zlink

from zlink._runtime.sockets.socket_base_impl import _ManagedSendOp


class BytesSubclass(bytes):
    pass


class BytesConvertible:
    def to_bytes(self):
        return b"converted"


@pytest.mark.parametrize(
    ("steps", "terminal", "expected", "delegated"),
    [
        ([("message", (b"exact",))], "submit_sync", [b"exact"], False),
        ([("message", (b"",))], "submit_sync", [b""], False),
        ([("message", (BytesSubclass(b"subclass"),))], "submit_sync", [b"subclass"], False),
        ([("message", (bytearray(b"mutable"),))], "submit_sync", [b"mutable"], False),
        ([("message", (memoryview(b"view"),))], "submit_sync", [b"view"], False),
        ([("message", (b"a",)), ("message", (b"b",))], "submit_sync", [b"a", b"b"], False),
        ([("messages", (b"batch",))], "submit_sync", [b"batch"], False),
        ([("message", (b"a",)), ("messages", ())], "submit_sync", [b"a"], False),
        ([("messages", ()), ("message", (b"b",))], "submit_sync", [b"b"], False),
        ([("messages", ([b"a", b"b"],))], "submit_sync", [b"a", b"b"], True),
        ([("message", (b"async",))], "submit", [b"async"], True),
        ([("messages", (bytearray(b"runner"), b""))], "submit_sync", [b"runner", b""], False),
        ([("messages", (memoryview(b"01234")[::2], b"", b"tail"))], "submit_sync",
         [b"024", b"", b"tail"], False),
        ([("messages", (b"head", BytesConvertible()))], "submit_sync",
         [b"head", b"converted"], True),
    ],
)
def test_pair_send_native_terminal_selection(pair, monkeypatch, steps, terminal, expected, delegated):
    sender, receiver, received = pair
    bridge = sender._submit_send
    calls = []

    def record(target, payload, synchronous):
        calls.append(synchronous)
        return bridge(target, payload, synchronous)

    monkeypatch.setattr(sender, "_submit_send", record)
    op = sender.send()
    assert isinstance(op, zlink.SendOp)
    assert type(op).__module__ == "zlink._native._zlink_native"
    for name, args in steps:
        assert getattr(op, name)(*args) is op

    async def exercise():
        if terminal == "submit":
            submission = op.submit()
            assert submission.result is zlink.SubmitResult.OK
            await submission.admitted
        else:
            assert op.submit_sync() is None

    asyncio.run(exercise())
    assert calls == ([terminal == "submit_sync"] if delegated else [])
    assert receiver.recv_into(received)
    assert received.to_bytes_list() == expected


@pytest.mark.parametrize(
    "make_op", [lambda sender: sender.send(), _ManagedSendOp], ids=["native", "python"]
)
def test_pair_send_message_accepts_empty_vectorcall_kwnames(
    pair, make_op, vectorcall
):
    sender, receiver, received = pair
    op = make_op(sender)
    assert vectorcall(op.message, b"payload") is op
    assert op.submit_sync() is None
    assert receiver.recv_into(received)
    assert received.to_bytes_list() == [b"payload"]


def test_native_send_projects_core_result(unconnected_sender):
    with (
        unconnected_sender() as (sender, args, tail),
        patch.object(sender, "_submit_send", wraps=sender._submit_send) as bridge,
    ):
        op = sender.send(*args).messages(bytearray(b"payload"), *tail)
        assert type(op).__module__ == "zlink._native._zlink_native"

        with pytest.raises(zlink.SubmitError) as raised:
            op.submit_sync()

        # A STREAM RID without a connection can never become writable.
        if isinstance(sender, zlink.StreamSocket):
            expected = (zlink.SubmitResult.NOT_CONNECTED, errno.EHOSTUNREACH)
        else:
            expected = (zlink.SubmitResult.BACKPRESSURED, errno.EAGAIN)
        assert (raised.value.result, raised.value.internal_errno) == expected
        bridge.assert_not_called()


def test_native_send_close_races_with_submit(unconnected_sender):
    class PausedBuffer(bytearray):
        def to_bytes(self):
            # The builder has captured the Core handle before converting buffers.
            converting.set()
            assert resume.wait(5)
            return self

    with ThreadPoolExecutor(max_workers=1) as worker:
        for iteration in range(100):
            converting = Event()
            resume = Event()
            with (
                unconnected_sender(iteration) as (sender, args, tail),
                patch.object(sender, "_submit_send", wraps=sender._submit_send) as bridge,
            ):
                op = sender.send(*args).messages(PausedBuffer(b"payload"), *tail)
                result = worker.submit(op.submit_sync)
                try:
                    assert converting.wait(5), iteration
                    assert sender.close() is None, iteration
                finally:
                    resume.set()

                with pytest.raises(zlink.SubmitError) as raised:
                    result.result(timeout=5)
                assert raised.value.result is zlink.SubmitResult.TERMINATED, iteration
                assert raised.value.internal_errno == getattr(errno, "ESHUTDOWN", errno.ENOTCONN), iteration
                bridge.assert_not_called()
