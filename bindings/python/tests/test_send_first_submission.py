# SPDX-License-Identifier: MPL-2.0

import asyncio
import ctypes
import errno
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest
import zlink
from zlink._native.ffi import lib
from zlink._runtime.handles.native_support import _msg_data_ptr
from zlink._runtime.messaging import native_parts
from zlink._runtime.messaging import routed_async

from test_completion_projection_contract import completion_runtime  # noqa: F401
from test_submit_join_contract import BACKPRESSURED, OK, _owner, _writable


@pytest.fixture
def send_owner(completion_runtime, monkeypatch):  # noqa: F811
    if completion_runtime._native_extension is None:
        monkeypatch.setattr(native_parts, "_native_extension", None)
    owner, public_owner = _owner(completion_runtime)
    return completion_runtime, owner, public_owner


def _install_drain(monkeypatch, records):
    def receive(_handle, output, _flags):
        if not records:
            return int(zlink.RecvResult.NO_DATA)
        completion = records.popleft()
        ctypes.memmove(output, ctypes.byref(completion), ctypes.sizeof(completion))
        return int(zlink.RecvResult.OK)

    monkeypatch.setattr(lib(), "zlink_completion_recv", receive)


def test_result_and_admitted(send_owner, monkeypatch):
    _, owner, _ = send_owner

    def submit_initial(_target, _parts, _flags, _context):
        return *OK, 0

    async def exercise():
        monkeypatch.setattr(owner, "_submit_initial_send", submit_initial)
        submission = zlink.SendSubmission(*owner.submit_send(None, b"payload"))
        assert submission.result is zlink.SubmitResult.OK
        assert submission.admitted.done()
        assert submission.admitted.result() is None
        assert submission.admitted.get_loop() is asyncio.get_running_loop()
        assert await submission.admitted is None
        assert await asyncio.gather(submission.admitted) == [None]

    asyncio.run(exercise())


@pytest.mark.parametrize("outcome", ["ok", "backpressure", "failure"])
def test_message_consumption_at_submission(send_owner, monkeypatch, outcome):
    _, owner, _ = send_owner
    with zlink.Message.from_(b"caller payload") as message:
        def submit_initial(_target, _parts, _flags, _context):
            assert message.to_bytes() == b"caller payload"
            if outcome == "ok":
                return *OK, 0
            if outcome == "backpressure":
                return *BACKPRESSURED, 71
            return int(zlink.SubmitResult.NOT_CONNECTED), errno.ENOTCONN, 0

        async def exercise():
            monkeypatch.setattr(owner, "_submit_initial_send", submit_initial)
            if outcome == "failure":
                with pytest.raises(zlink.SubmitError) as raised:
                    owner.submit_send(None, message)
                assert raised.value.result is zlink.SubmitResult.NOT_CONNECTED
                assert message.to_bytes() == b"caller payload"
            else:
                result, admission = owner.submit_send(None, message)
                assert result is (zlink.SubmitResult.OK if outcome == "ok"
                                  else zlink.SubmitResult.BACKPRESSURED)
                assert message.to_bytes() == b""
                assert admission.done() == (outcome == "ok")
                if outcome == "backpressure":
                    admission.cancel()
                    await asyncio.sleep(0)
            owner.shutdown()

        asyncio.run(exercise())


def test_retry_payload_and_writable_order(send_owner, monkeypatch, pair):
    _, owner, public_owner = send_owner
    records = deque()
    attempts = []
    sender, receiver, received = pair
    owner._socket = sender
    real_submit = owner._submit_parts
    _install_drain(monkeypatch, records)
    sources = [bytearray(b"first"), bytearray(b"second")]

    def submit_initial(_target, _parts, _flags, context):
        attempts.append(context)
        # Mutate during the first call, before BP can be published.
        source = sources[len(attempts) - 1]
        source[:] = b"x" * len(source)
        return *BACKPRESSURED, 70 + len(attempts)

    def submit(target, parts, flags, entry):
        attempts.append(entry.context)
        return real_submit(target, parts, flags, entry)

    async def exercise():
        monkeypatch.setattr(owner, "_submit_initial_send", submit_initial)
        monkeypatch.setattr(owner, "_submit_parts", submit)
        submissions = [zlink.SendSubmission(*owner.submit_send(None, source))
                       for source in sources]
        assert all(s.result is zlink.SubmitResult.BACKPRESSURED for s in submissions)
        assert all(not s.admitted.done() for s in submissions)
        records.extend(_writable(71 + i, ctx) for i, ctx in enumerate(attempts))
        assert owner.drain(public_owner).total_count == 2
        assert attempts == attempts[:2] * 2
        for submission, expected in zip(submissions, (b"first", b"second")):
            assert submission.admitted.result() is None
            assert receiver.recv_into(received, flags=zlink.RecvFlags.DONT_WAIT)
            assert received.to_bytes_list() == [expected]

    asyncio.run(exercise())


def test_shutdown_rejects_new_sends_and_terminates_waiter(send_owner, monkeypatch):
    _, owner, _ = send_owner
    shutdown_errno = getattr(errno, "ESHUTDOWN", errno.ECANCELED)
    calls = []

    def submit_initial(_target, _parts, _flags, context):
        calls.append(context)
        return *BACKPRESSURED, 71

    async def exercise():
        monkeypatch.setattr(owner, "_submit_initial_send", submit_initial)
        result, admission = owner.submit_send(None, b"waiting")
        assert result is zlink.SubmitResult.BACKPRESSURED
        entry, = owner._entries.values()
        entry_type = type(entry)
        shutdown = entry_type.shutdown

        def assert_rejected():
            with pytest.raises(zlink.SubmitError) as raised:
                owner.submit_send(None, b"after shutdown started")
            assert (raised.value.result, raised.value.internal_errno) == (
                zlink.SubmitResult.INVALID_STATE, shutdown_errno,
            )

        closed = []

        def closing(entry):
            assert_rejected()
            closed.append(entry)
            shutdown(entry)

        monkeypatch.setattr(entry_type, "shutdown", closing)
        owner.shutdown()
        assert closed == [entry]
        assert_rejected()
        with pytest.raises(zlink.SubmitError) as terminal:
            await admission
        assert (terminal.value.result, terminal.value.internal_errno) == (
            zlink.SubmitResult.TERMINATED, shutdown_errno,
        )
        assert len(calls) == 1
        assert not owner._entries
        assert not owner._entries_by_id

    asyncio.run(exercise())


def test_success_creates_no_send_entry_or_admission_future(send_owner, monkeypatch):
    runtime, owner, _ = send_owner
    entries = []
    futures = []
    original_init = runtime._SendEntry.__init__

    def count_entry(self, *args, **kwargs):
        entries.append(None)
        original_init(self, *args, **kwargs)

    def submit_initial(_target, _parts, _flags, _context):
        return *OK, 0

    async def exercise():
        loop = asyncio.get_running_loop()
        create_future = loop.create_future

        def count_future():
            futures.append(None)
            return create_future()

        monkeypatch.setattr(runtime._SendEntry, "__init__", count_entry)
        monkeypatch.setattr(loop, "create_future", count_future)
        monkeypatch.setattr(owner, "_submit_initial_send", submit_initial)
        for _ in range(2):
            owner.submit_send(None, b"payload")
        assert (len(entries), len(futures)) == (0, 0)

    asyncio.run(exercise())


def test_drain_during_core_call_joins_writable_once(send_owner, monkeypatch):
    _, owner, public_owner = send_owner
    records = deque()
    attempts = []
    _install_drain(monkeypatch, records)

    started = Event()
    join = owner._join_record
    workers = []

    def observe(context):
        started.set()
        return join(context)

    monkeypatch.setattr(owner, "_join_record", observe)
    with ThreadPoolExecutor(max_workers=1) as drain_thread:
        def submit_initial(_target, _parts, _flags, context):
            attempts.append(context)
            records.append(_writable(71, attempts[0]))
            workers.append(drain_thread.submit(owner.drain, public_owner))
            assert started.wait(5)
            assert not workers[0].done()
            assert len(attempts) == 1
            return *BACKPRESSURED, 71

        def submit(_target, parts, _flags, entry):
            owner._close_unsubmitted(parts)
            attempts.append(entry.context)
            return *OK, 0

        async def exercise():
            monkeypatch.setattr(owner, "_submit_initial_send", submit_initial)
            monkeypatch.setattr(owner, "_submit_parts", submit)
            result, admission = owner.submit_send(None, b"payload")
            assert result is zlink.SubmitResult.BACKPRESSURED
            assert workers[0].result(5).total_count == 1
            assert await asyncio.wait_for(admission, 2) is None
            assert attempts == [attempts[0], attempts[0]]
            assert not owner._entries
            assert not owner._entries_by_id

        asyncio.run(exercise())


def test_rejected_send_retires_slot_while_early_writable_is_being_read(
    send_owner, monkeypatch
):
    _, owner, public_owner = send_owner
    records = deque()
    record_started = Event()
    release_record = Event()
    _install_drain(monkeypatch, records)
    join_record = owner._join_record

    def pause_record(completion):
        record_started.set()
        assert release_record.wait(5)
        return join_record(completion)

    async def reject():
        with pytest.raises(zlink.SubmitError) as raised:
            owner.submit_send(None, b"payload")
        assert (raised.value.result, raised.value.internal_errno) == (
            zlink.SubmitResult.INTERNAL_ERROR, errno.EPROTO,
        )

    with ThreadPoolExecutor(max_workers=2) as threads:
        def submit_initial(_target, _parts, _flags, context):
            records.append(_writable(71, context))
            drains.append(threads.submit(owner.drain, public_owner))
            assert record_started.wait(2)
            return int(zlink.SubmitResult.BACKPRESSURED), errno.EINVAL, 71

        drains = []
        monkeypatch.setattr(owner, "_join_record", pause_record)
        monkeypatch.setattr(owner, "_submit_initial_send", submit_initial)
        submit = threads.submit(lambda: asyncio.run(reject()))
        try:
            submit.result(timeout=3)
        finally:
            release_record.set()
        assert drains[0].result(timeout=2).total_count == 1

    assert not owner._early_writable
    assert not owner._entries
    assert not owner._entries_by_id


def test_shutdown_between_core_and_publication_rejects_send(send_owner, monkeypatch):
    _, owner, _ = send_owner

    def submit_initial(_target, _parts, _flags, _context):
        owner.shutdown()
        return *BACKPRESSURED, 71

    async def exercise():
        monkeypatch.setattr(owner, "_submit_initial_send", submit_initial)
        with pytest.raises(zlink.SubmitError) as raised:
            owner.submit_send(None, b"racing shutdown")
        assert raised.value.result == zlink.SubmitResult.INVALID_STATE
        assert not owner._entries
        assert not owner._entries_by_id

    asyncio.run(exercise())


def test_success_on_loop_that_rejects_custom_attributes(send_owner, pair):
    _, owner, _ = send_owner
    sender, receiver, received = pair
    owner._socket = sender

    class RestrictedLoop(asyncio.SelectorEventLoop):
        def __setattr__(self, name, value):
            if getattr(self, "_thread_id", None) is not None and not hasattr(self, name):
                raise AttributeError(name)
            super().__setattr__(name, value)

    async def exercise():
        result, admission = owner.submit_send(None, b"payload")
        assert result is zlink.SubmitResult.OK
        assert admission.get_loop() is asyncio.get_running_loop()
        assert await admission is None
        assert receiver.recv_into(received)
        assert received.to_bytes_list() == [b"payload"]

    loop = RestrictedLoop()
    try:
        loop.run_until_complete(exercise())
    finally:
        loop.close()


def test_success_keeps_64k_message_backing_storage(send_owner, pair):
    _, owner, _ = send_owner
    sender, receiver, received = pair
    owner._socket = sender
    payload = bytes(range(256)) * 256

    async def exercise():
        with zlink.Message.from_(payload) as message:
            address = _msg_data_ptr(message._msg)
            # The prefix stays small in the send, and a Message part must use
            # the same native backing storage even within a mixed multipart.
            result, admission = owner.submit_send(None, [b"prefix", message])
            assert result is zlink.SubmitResult.OK
            assert admission.done()
            assert message.size() == 0
            assert receiver.recv_into(received)
            assert received.to_bytes_list() == [b"prefix", payload]
            part = received.parts[1]._clone_native_for_send()
            try:
                assert _msg_data_ptr(part) == address
            finally:
                lib().zlink_msg_close(ctypes.byref(part))

    asyncio.run(exercise())


def test_invalid_multipart_releases_prepared_message_reference(send_owner):
    _, owner, _ = send_owner
    payload = b"x" * 65536

    async def exercise():
        with zlink.Message.from_(payload) as message:
            refs = message.ref_count()
            with pytest.raises(TypeError, match="buffer protocol"):
                owner.submit_send(None, [message, object()])
            assert message.ref_count() == refs
            assert message.to_bytes() == payload

    asyncio.run(exercise())


def test_native_backpressure_publishes_entry_and_retries_after_writable(send_owner, pair):
    _, owner, public_owner = send_owner
    sender, receiver, received = pair
    sender.options.send_high_water_mark = 1
    receiver.options.receive_high_water_mark = 1
    owner._socket = sender

    async def exercise():
        submission = None
        blocked_payload = None
        for index in range(32):
            payload = f"payload-{index}".encode()
            candidate = zlink.SendSubmission(
                *owner.submit_send(None, payload)
            )
            if candidate.result is zlink.SubmitResult.BACKPRESSURED:
                submission = candidate
                blocked_payload = payload
                break
        assert submission is not None
        assert submission.admitted is not None
        entry, = owner._entries.values()
        assert entry.waiting_native
        assert entry.completion_id

        assert receiver.recv_into(received)
        assert owner.drain(public_owner).total_count == 1
        assert await asyncio.wait_for(submission.admitted, 2) is None
        delivered = []
        while receiver.recv_into(received, flags=zlink.RecvFlags.DONT_WAIT):
            delivered.extend(received.to_bytes_list())
        assert blocked_payload in delivered
        assert not owner._entries
        assert not owner._entries_by_id

    asyncio.run(exercise())


def test_shutdown_between_core_and_publication_preserves_message_and_releases_stage(
    send_owner, monkeypatch
):
    _, owner, _ = send_owner
    with zlink.Message.from_(b"shutdown payload") as message:
        before = message.ref_count()

        def submit_initial(_target, _parts, _flags, _context):
            owner.shutdown()
            return *BACKPRESSURED, 71

        async def exercise():
            monkeypatch.setattr(owner, "_submit_initial_send", submit_initial)
            with pytest.raises(zlink.SubmitError) as raised:
                owner.submit_send(None, message)
            assert raised.value.result == zlink.SubmitResult.INVALID_STATE
            assert message.to_bytes() == b"shutdown payload"
            assert message.ref_count() == before
            assert not owner._entries
            assert not owner._entries_by_id

        asyncio.run(exercise())


def test_backpressured_send_without_public_owner_releases_stage(send_owner, monkeypatch):
    _, owner, _ = send_owner
    with zlink.Message.from_(b"ownerless payload") as message:
        before = message.ref_count()

        def submit_initial(_target, _parts, _flags, _context):
            owner.release_public(owner._public_owner)
            return *BACKPRESSURED, 71

        async def exercise():
            monkeypatch.setattr(owner, "_submit_initial_send", submit_initial)
            with pytest.raises(zlink.SubmitError) as raised:
                owner.submit_send(None, message)
            assert (raised.value.result, raised.value.internal_errno) == (
                zlink.SubmitResult.INVALID_STATE, 0,
            )
            assert message.to_bytes() == b"ownerless payload"
            assert message.ref_count() == before
            entry, = owner._entries.values()
            assert entry.payload is None
            assert entry.waiting_native
            owner.shutdown()
            assert not owner._entries
            assert not owner._entries_by_id

        asyncio.run(exercise())


def test_success_on_loop_without_weakref_support(send_owner, monkeypatch):
    _, owner, _ = send_owner

    class LoopProxy:
        __slots__ = ("loop",)

        def __init__(self, loop):
            self.loop = loop

    async def exercise():
        loop = asyncio.get_running_loop()
        proxy = LoopProxy(loop)
        monkeypatch.setattr(routed_async.asyncio, "get_running_loop", lambda: proxy)

        def submit_initial(_target, _parts, _flags, _context):
            return *OK, 0

        monkeypatch.setattr(owner, "_submit_initial_send", submit_initial)
        result, admission = owner.submit_send(None, b"payload")
        assert result is zlink.SubmitResult.OK
        assert admission.done()
        assert admission.get_loop() is proxy

    asyncio.run(exercise())


def test_ok_with_nonzero_completion_token_is_protocol_error(send_owner, monkeypatch):
    _, owner, _ = send_owner

    def submit_initial(_target, _parts, _flags, _context):
        return *OK, 71

    async def exercise():
        monkeypatch.setattr(owner, "_submit_initial_send", submit_initial)
        with pytest.raises(zlink.SubmitError) as raised:
            owner.submit_send(None, b"payload")
        assert (raised.value.result, raised.value.internal_errno) == (
            zlink.SubmitResult.INTERNAL_ERROR, errno.EPROTO,
        )

    asyncio.run(exercise())


# The cases below run the first SEND end to end on both owners: the native
# submit_send the extension installs (hotpath.h owner_submit_send) and the
# Python body. Their snapshot, shutdown and rejection outcomes must match.


def test_native_owner_installs_the_send_start(completion_runtime):  # noqa: F811
    owner_type = completion_runtime.CompletionOwner
    installed = [
        hasattr(getattr(owner_type, name), "__code__")
        for name in ("submit_send", "_begin_send", "_submit_initial_send")
    ]
    native = completion_runtime._native_extension is not None
    assert installed == [not native] * 3


def _bytes_like_payloads():
    """name -> (payload, caller bytearrays behind it, parts the peer receives)."""
    frozen, strided, wide = bytearray(b"frozen"), bytearray(b"fXrXoXzXeXn"), bytearray(b"frozen")
    body, tail, head = bytearray(b"body"), bytearray(b"tail"), bytearray(b"head")
    return {
        "bytes": (b"frozen", [], [b"frozen"]),
        "bytearray": (frozen, [frozen], [b"frozen"]),
        "memoryview": (memoryview(frozen), [frozen], [b"frozen"]),
        "strided-memoryview": (memoryview(strided)[::2], [strided], [b"frozen"]),
        "wide-memoryview": (memoryview(wide).cast("H"), [wide], [b"frozen"]),
        "list": ([b"head", body, memoryview(tail)], [body, tail], [b"head", b"body", b"tail"]),
        "tuple": ((head, b"tail"), [head], [b"head", b"tail"]),
    }


@pytest.mark.parametrize("kind", list(_bytes_like_payloads()))
def test_success_sends_the_snapshot_and_leaves_the_caller_buffer(send_owner, pair, kind):
    _, owner, _ = send_owner
    sender, receiver, received = pair
    owner._socket = sender
    payload, buffers, expected = _bytes_like_payloads()[kind]

    async def exercise():
        result, admission = owner.submit_send(None, payload)
        assert result is zlink.SubmitResult.OK
        assert admission.done()
        assert not owner._early_writable
        assert not owner._entries
        for buffer in buffers:
            buffer[:] = b"X" * len(buffer)
        assert receiver.recv_into(received)
        assert received.to_bytes_list() == expected

    asyncio.run(exercise())


@pytest.mark.parametrize("kind", ("bytearray", "memoryview", "list"))
def test_backpressured_retry_sends_the_snapshot_not_the_later_buffer(
    send_owner, monkeypatch, pair, kind
):
    _, owner, public_owner = send_owner
    records = deque()
    sender, receiver, received = pair
    owner._socket = sender
    _install_drain(monkeypatch, records)
    source = bytearray(b"before")
    payload = {"bytearray": source, "memoryview": memoryview(source),
               "list": [b"head", source]}[kind]
    expected = [b"before"] if kind != "list" else [b"head", b"before"]
    contexts = []

    def submit_initial(_target, parts, _flags, context):
        contexts.append(context)
        # Core was handed the snapshot, never the caller's buffer.
        snapshot = parts if isinstance(parts, list) else [parts]
        assert all(type(part) is bytes for part in snapshot)
        assert snapshot == expected
        return *BACKPRESSURED, 71

    async def exercise():
        monkeypatch.setattr(owner, "_submit_initial_send", submit_initial)
        result, admission = owner.submit_send(None, payload)
        assert result is zlink.SubmitResult.BACKPRESSURED
        source[:] = b"after!"
        records.append(_writable(71, contexts[0]))
        assert owner.drain(public_owner).total_count == 1
        assert admission.result() is None
        assert receiver.recv_into(received, flags=zlink.RecvFlags.DONT_WAIT)
        assert received.to_bytes_list() == expected

    asyncio.run(exercise())


@pytest.mark.parametrize("result", ("not-connected", "protocol"))
def test_rejected_send_keeps_the_caller_payload(send_owner, monkeypatch, result):
    _, owner, _ = send_owner
    source = bytearray(b"caller buffer")
    rejected = {
        "not-connected": (int(zlink.SubmitResult.NOT_CONNECTED), errno.ENOTCONN, 0),
        # OK with a completion token is a Core protocol error.
        "protocol": (*OK, 71),
    }[result]

    def submit_initial(_target, _parts, _flags, _context):
        return rejected

    async def exercise():
        monkeypatch.setattr(owner, "_submit_initial_send", submit_initial)
        with zlink.Message.from_(b"caller message") as message:
            with pytest.raises(zlink.SubmitError) as raised:
                owner.submit_send(None, [source, message])
            assert raised.value.result is (
                zlink.SubmitResult.NOT_CONNECTED if result == "not-connected"
                else zlink.SubmitResult.INTERNAL_ERROR
            )
            # Core accepted the protocol-error SEND, so it took the Message.
            assert message.to_bytes() == (
                b"caller message" if result == "not-connected" else b""
            )
            with pytest.raises(zlink.SubmitError):
                owner.submit_send(None, source)
        assert source == bytearray(b"caller buffer")
        source.extend(b"!")  # no buffer export outlives the rejection
        assert not owner._early_writable
        assert not owner._entries

    asyncio.run(exercise())


@pytest.mark.parametrize("payload_kind", ("bytes", "message"))
def test_shutdown_after_snapshot_rejects_before_core(send_owner, monkeypatch, payload_kind):
    _, owner, _ = send_owner
    shutdown_errno = getattr(errno, "ESHUTDOWN", errno.ECANCELED)
    begin_send = owner._begin_send
    submitted = []

    def shutdown_then_begin():
        owner.shutdown()
        return begin_send()

    def submit_initial(*args):
        submitted.append(args)
        return *OK, 0

    async def exercise():
        monkeypatch.setattr(owner, "_begin_send", shutdown_then_begin)
        monkeypatch.setattr(owner, "_submit_initial_send", submit_initial)
        with zlink.Message.from_(b"caller message") as message:
            initial_refs = message.ref_count()
            payload = [bytearray(b"caller buffer"), message if payload_kind == "message" else b"x"]
            with pytest.raises(zlink.SubmitError) as raised:
                owner.submit_send(None, payload)
            assert (raised.value.result, raised.value.internal_errno) == (
                zlink.SubmitResult.INVALID_STATE, shutdown_errno,
            )
            assert message.to_bytes() == b"caller message"
            assert message.ref_count() == initial_refs
        assert payload[0] == bytearray(b"caller buffer")
        assert not submitted
        assert not owner._early_writable

    asyncio.run(exercise())
