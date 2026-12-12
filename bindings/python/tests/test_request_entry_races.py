# SPDX-License-Identifier: MPL-2.0

"""Force completion lifetime races at the Core receive/close boundary."""

import asyncio
import ctypes
import errno
import threading
from types import SimpleNamespace

import pytest
import zlink
from zlink._native.ffi import ZLINK_COMPLETION_REQUEST, ZlinkCompletion, ZlinkMsg
from zlink._runtime.messaging import routed_async as routed


class _RecordQueue:
    def __init__(self):
        self.records = []
        self.closed = []
        self.before_close = None
        self.storage = (ZlinkMsg * 1)()

    def add(self, entry, token, *, payload=True):
        record = ZlinkCompletion()
        record.struct_size = ctypes.sizeof(record)
        record.kind = ZLINK_COMPLETION_REQUEST
        record.completion_id = token
        record.user_context = entry.context
        if payload:
            record.reply_parts = self.storage
            record.reply_part_count = 1
        self.records.append(record)

    def zlink_completion_recv(self, handle, pointer, flags):
        if not self.records:
            return int(zlink.RecvResult.NO_DATA)
        record = self.records.pop(0)
        ctypes.memmove(pointer, ctypes.byref(record), ctypes.sizeof(record))
        return int(zlink.RecvResult.OK)

    def zlink_completion_close(self, pointer):
        if self.before_close is not None:
            self.before_close()
        self.closed.append(pointer._obj.completion_id)


@pytest.fixture
def requests(monkeypatch):
    queue = _RecordQueue()
    messages = []

    class Part:
        def __new__(cls):
            part = super().__new__(cls)
            part.close_count = 0
            messages.append(part)
            return part

        def close(self):
            self.close_count += 1

    monkeypatch.setattr(routed, "lib", lambda: queue)
    monkeypatch.setattr(routed, "Message", Part)
    monkeypatch.setattr(routed, "_clone_native_msg", lambda native: object())
    if routed._native_extension is not None:
        monkeypatch.setattr(
            routed._native_extension,
            "completion_messages",
            lambda record, message, storage: [
                message.__new__(message) for _ in range(record.reply_part_count)
            ],
        )
    return routed.CompletionOwner(SimpleNamespace(_handle=1)), queue, messages


def _entry(owner, loop=None):
    entry = routed._CompletionEntry(ZLINK_COMPLETION_REQUEST, loop)
    owner._register(entry)
    return entry


@pytest.mark.parametrize(
    "winner", ("cancel", "close", "record", "cancel_after_record", "detach_after_record")
)
def test_worker_drain_interleaves_with_caller(requests, winner):
    owner, queue, messages = requests

    async def exercise():
        loop = asyncio.get_running_loop()
        loop_thread = threading.get_ident()
        entry = _entry(owner, loop)
        owner._finish_request_submit(entry, 17)
        queue.add(entry, 17)

        ready = threading.Barrier(2, timeout=5)
        release = threading.Barrier(2, timeout=5)
        completed_on = []
        entry.future.add_done_callback(
            lambda future: completed_on.append(threading.get_ident())
        )

        def pause():
            ready.wait()
            release.wait()

        before_commit = winner in ("cancel", "close")
        if before_commit:
            queue.before_close = pause

        drained = []
        errors = []

        def drain():
            try:
                drained.append(owner.drain().total_count)
                if not before_commit:
                    pause()
            except BaseException as error:
                errors.append(error)

        worker = threading.Thread(target=drain)
        worker.start()
        try:
            ready.wait()
            if not before_commit:
                assert entry.settled and not entry.future.done()
            if winner in ("cancel", "cancel_after_record"):
                entry.future.cancel()
            elif winner == "detach_after_record":
                entry.detach()
            else:
                owner.shutdown()
        finally:
            release.wait()
            worker.join(timeout=5)
        assert not worker.is_alive()
        assert errors == []
        assert drained == [1]

        if winner == "record":
            assert await entry.future == messages
            assert messages[0].close_count == 0
            messages[0].close()
        elif winner == "close":
            with pytest.raises(zlink.RequestError) as raised:
                await entry.future
            assert raised.value.result == zlink.RequestResult.TERMINATED
        elif winner != "detach_after_record":
            with pytest.raises(asyncio.CancelledError):
                await entry.future

        await asyncio.sleep(0)
        if winner == "detach_after_record":
            assert not entry.future.done()
            assert completed_on == []
        else:
            assert completed_on == [loop_thread]
        assert queue.closed == [17]
        assert [part.close_count for part in messages] == [1]
        assert owner._entries == {}
        assert owner._entries_by_id == {}

    asyncio.run(exercise())


@pytest.mark.parametrize("early", (False, True))
def test_mismatched_token_keeps_live_token_until_matching_record(requests, early):
    owner, queue, messages = requests
    entry = _entry(owner)
    if not early:
        owner._finish_request_submit(entry, 17)
    queue.add(entry, 19)
    assert owner.drain().total_count == 1

    if early:
        assert not entry.settled
        queue.add(entry, 19)
        assert owner.drain().total_count == 1
        assert len(messages) == 1
        owner._finish_request_submit(entry, 17)
    with pytest.raises(zlink.RequestError) as raised:
        entry.wait_request()
    assert raised.value.result == zlink.RequestResult.INTERNAL_ERROR
    assert raised.value.internal_errno == errno.EPROTO
    assert entry.waiting_native
    assert owner._entries_by_id == {17: entry}

    queue.add(entry, 20)
    queue.add(entry, 17)
    assert owner.drain().total_count == 2
    assert queue.closed == ([19, 19, 20, 17] if early else [19, 20, 17])
    assert [part.close_count for part in messages] == ([1] if early else [])
    assert owner._entries == {}
    assert owner._entries_by_id == {}


def test_inline_terminal_failure_retires_token_only_on_matching_record(requests):
    owner, queue, messages = requests
    entry = _entry(owner)
    owner._finish_request_submit(entry, 17)
    owner._fail_drain_wait(errno.EIO)

    with pytest.raises(zlink.RequestError) as raised:
        entry.wait_request()
    assert raised.value.internal_errno == errno.EIO
    assert entry.waiting_native
    assert owner._entries_by_id == {17: entry}

    queue.add(entry, 20)
    queue.add(entry, 17)
    assert owner.drain().total_count == 2
    assert queue.closed == [20, 17]
    assert messages == []
    assert not entry.waiting_native
    assert owner._entries == {}
    assert owner._entries_by_id == {}
