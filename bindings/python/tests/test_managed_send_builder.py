# SPDX-License-Identifier: MPL-2.0

import asyncio
import errno

import pytest
from test_pair_send_builder import assert_submitted

import zlink
from zlink._runtime.messaging import native_parts
from zlink._runtime.sockets.socket_base_impl import _ManagedSendOp


def test_managed_send_reads_multipart_at_submit(managed_link):
    sender, receiver, received, args = managed_link
    mutable = bytearray(b"before")
    tail = [bytes([value]) for value in range(9)]
    op = sender.send(*args)
    assert op.messages() is op
    with pytest.raises(zlink.SubmitError) as raised:
        op.submit_sync()
    assert raised.value.result is zlink.SubmitResult.INVALID_ARGUMENT
    assert raised.value.internal_errno == 0

    assert op.message(payload=mutable).messages(b"", *tail) is op
    mutable[:] = b"after"
    assert not receiver.recv_into(received, flags=zlink.RecvFlags.DONT_WAIT)
    assert op.submit_sync() is None
    assert_submitted(op)
    assert receiver.recv_into(received)
    assert received.to_bytes_list() == [b"after", b"", *tail]


def test_managed_send_uses_current_handle_after_close(managed_link):
    sender, _, _, args = managed_link
    op = sender.send(*args).messages(bytearray(b"data"), b"")
    sender.close()
    with pytest.raises(TypeError, match="argument 1 must be int"):
        op.submit_sync()
    assert_submitted(op)


def test_managed_send_conversion_error_runs_once(managed_link):
    sender, receiver, received, args = managed_link
    calls = []

    class FailingBuffer(bytearray):
        def to_bytes(self):
            calls.append(True)
            raise ValueError("builder conversion failed")

    op = sender.send(*args).messages(b"head", FailingBuffer(b"body"))
    assert calls == []
    with pytest.raises(ValueError, match="builder conversion failed"):
        op.submit_sync()
    assert calls == [True]
    assert_submitted(op)
    assert not receiver.recv_into(received, flags=zlink.RecvFlags.DONT_WAIT)


def test_managed_send_async_consumes_message_on_admission(managed_link):
    sender, receiver, received, args = managed_link

    async def submit():
        with zlink.Message.from_(b"owned") as message:
            op = sender.send(*args).messages(message, b"")
            admission = op.submit()
            assert admission.result is zlink.SubmitResult.OK
            await admission.admitted
            assert message.size() == 0
            assert_submitted(op)

    asyncio.run(submit())
    assert receiver.recv_into(received)
    assert received.to_bytes_list() == [b"owned", b""]


@pytest.mark.parametrize("managed_link", ["dealer"], indirect=True)
def test_native_send_pins_converter_across_multipart_conversion(managed_link):
    if native_parts._native_extension is None:
        pytest.skip("native extension required")
    sender, receiver, received, args = managed_link
    convert = native_parts._as_bytes_view

    def replacement(_):
        raise AssertionError("conversion switched within a submit")

    class ReentrantConverter:
        def __call__(self, payload):
            native_parts._as_bytes_view = replacement
            return convert(payload)

    async def submit():
        admission = sender.send(*args).messages(memoryview(b"one"), memoryview(b"two")).submit()
        assert admission.result is zlink.SubmitResult.OK
        await admission.admitted

    native_parts._as_bytes_view = ReentrantConverter()
    try:
        asyncio.run(submit())
    finally:
        native_parts._as_bytes_view = convert
    assert receiver.recv_into(received)
    assert received.to_bytes_list() == [b"one", b"two"]


def test_managed_send_preserves_message_ownership_for_buffer_subclasses(managed_link):
    sender, receiver, received, args = managed_link

    class BufferMessage(zlink.Message):
        def __buffer__(self, flags):
            return memoryview(b"buffer")

    with BufferMessage.from_(b"owned") as message:
        assert sender.send(*args).message(message).submit_sync() is None
        assert message.size() == 0
    assert receiver.recv_into(received)
    assert received.to_bytes_list() == [b"owned"]


@pytest.mark.parametrize("managed_link", ["router"], indirect=True)
def test_router_send_captures_routing_id_at_creation(managed_link):
    router, dealer, received, (peer_id,) = managed_link
    routing_id = bytearray(peer_id.to_bytes())
    op = router.send(routing_id=routing_id).message(b"")
    routing_id[:] = b"missing"
    assert op.submit_sync() is None
    assert dealer.recv_into(received)
    assert received.to_bytes_list() == [b""]

    router.options.send_timeout_ms = 0
    missing = router.send(routing_id).message(b"missing")
    with pytest.raises(zlink.SubmitError) as raised:
        missing.submit_sync()
    assert raised.value.result is zlink.SubmitResult.BACKPRESSURED
    assert raised.value.internal_errno == errno.EAGAIN
    assert_submitted(missing)

    unrouted = router.send(None).message(b"unrouted")
    with pytest.raises(zlink.SubmitError) as raised:
        unrouted.submit_sync()
    assert raised.value.result is zlink.SubmitResult.NOT_SUPPORTED
    assert raised.value.internal_errno == errno.ENOTSUP


@pytest.mark.parametrize("factory", [zlink.create_router_socket, zlink.create_stream_socket])
def test_routed_send_validates_routing_id_at_creation(factory):
    with zlink.create_context() as context, factory(context) as sender:
        for invalid in (b"", bytes(256)):
            with pytest.raises(ValueError, match="routing_id length"):
                sender.send(invalid)
        with pytest.raises(TypeError):
            sender.send(object())


def test_stream_send_preserves_single_part_contract(stream_link):
    stream, client, rid = stream_link
    with pytest.raises(zlink.SubmitError) as raised:
        stream.send(rid).messages(b"first", b"").submit_sync()
    assert raised.value.result is zlink.SubmitResult.NOT_SUPPORTED
    assert raised.value.internal_errno == errno.ENOTSUP

    payload = bytearray(b"before")
    op = stream.send(rid).message(payload)
    payload[:] = b"after"
    assert op.submit_sync() is None
    assert_submitted(op)
    with client.makefile("rb") as wire:
        assert wire.read(5) == b"after"

    stream.options.send_timeout_ms = 0
    unknown = bytearray(rid.to_bytes())
    unknown[-1] ^= 1
    missing = stream.send(unknown).message(b"missing")
    with pytest.raises(zlink.SubmitError) as raised:
        missing.submit_sync()
    assert raised.value.result is zlink.SubmitResult.NOT_CONNECTED
    assert raised.value.internal_errno == errno.EHOSTUNREACH
    assert_submitted(missing)

    assert stream.send(rid).message(b"").submit_sync() is None
    assert client.recv(1) == b""
    closed = stream.send(rid).message(b"closed")
    stream.close()
    with pytest.raises(TypeError, match="argument 1 must be int"):
        closed.submit_sync()
    assert_submitted(closed)


def test_managed_send_bypasses_owner_only_for_copyable_sync_payloads(
    managed_link, monkeypatch
):
    sender, receiver, received, args = managed_link
    owner = sender._completion_owner
    sync_submit = owner.submit_send_sync
    async_submit = owner.submit_send
    calls = []

    def record_sync(target, payload):
        calls.append(("sync", target))
        return sync_submit(target, payload)

    def record_async(target, payload):
        calls.append(("async", target))
        return async_submit(target, payload)

    monkeypatch.setattr(type(owner), "submit_send_sync", lambda _, *a: record_sync(*a))
    monkeypatch.setattr(type(owner), "submit_send", lambda _, *a: record_async(*a))
    target = None if not args else args[0].to_bytes()
    assert sender.send(*args).messages(bytearray(b"direct"), b"").submit_sync() is None
    assert calls == []
    assert receiver.recv_into(received)
    assert received.to_bytes_list() == [b"direct", b""]

    assert sender.send(*args).message([b"sequence", b""]).submit_sync() is None
    assert calls == [("sync", target)]
    assert receiver.recv_into(received)
    assert received.to_bytes_list() == [b"sequence", b""]

    async def submit():
        submission = sender.send(*args).message(b"async").submit()
        assert submission.result is zlink.SubmitResult.OK
        await submission.admitted

    asyncio.run(submit())
    assert calls == [("sync", target), ("async", target)]
    assert receiver.recv_into(received)
    assert received.to_bytes_list() == [b"async"]


def test_stream_send_submits_buffer_without_owner(stream_link, monkeypatch):
    stream, client, rid = stream_link

    def unexpected_owner(*args):
        pytest.fail("synchronous buffer send went through CompletionOwner")

    monkeypatch.setattr(type(stream._completion_owner), "submit_send_sync", unexpected_owner)
    assert stream.send(rid).message(bytearray(b"stream")).submit_sync() is None
    with client.makefile("rb") as wire:
        assert wire.read(6) == b"stream"


@pytest.mark.parametrize("native", [True, False], ids=["native", "python"])
def test_managed_send_message_accepts_empty_vectorcall_kwnames(
    managed_link, vectorcall, native
):
    sender, receiver, received, args = managed_link
    op = sender.send(*args) if native else _ManagedSendOp(
        sender, args[0].to_bytes() if args else None
    )

    assert vectorcall(op.message, b"payload") is op
    assert op.submit_sync() is None
    assert receiver.recv_into(received)
    assert received.to_bytes_list() == [b"payload"]


@pytest.mark.parametrize("native", [True, False], ids=["native", "python"])
def test_stream_send_message_accepts_empty_vectorcall_kwnames(
    stream_link, vectorcall, native
):
    stream, client, rid = stream_link
    op = stream.send(rid) if native else _ManagedSendOp(stream, rid.to_bytes())

    assert vectorcall(op.message, b"payload") is op
    assert op.submit_sync() is None
    with client.makefile("rb") as wire:
        assert wire.read(7) == b"payload"
