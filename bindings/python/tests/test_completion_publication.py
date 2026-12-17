# SPDX-License-Identifier: MPL-2.0

import asyncio
import ctypes
import errno
import threading
import time

import pytest
import zlink
from zlink._native.ffi import ZLINK_COMPLETION_REQUEST, ZlinkCompletion, lib

from test_completion_concurrency import run
from test_completion_projection_contract import completion_runtime  # noqa: F401
from test_submit_join_contract import _owner, _submit, _turn, _writable


@pytest.mark.parametrize("operation", ("send", "request"))
def test_record_release_reschedules_retry_once(completion_runtime, operation, monkeypatch):
    owner, _ = _owner(completion_runtime)
    attempts = []

    def initial(target, parts, flags, context):
        attempts.append(context)
        return int(zlink.SubmitResult.BACKPRESSURED), errno.EAGAIN, 71

    def submit(target, parts, flags, entry, timeout=None):
        owner._close_unsubmitted(parts)
        if not attempts:
            return initial(target, parts, flags, entry.context)
        attempts.append(entry.context)
        return int(zlink.SubmitResult.OK), 0, 72 if operation == "request" else 0

    async def exercise():
        result, admitted, *reply = _submit(owner, operation)
        assert result == zlink.SubmitResult.BACKPRESSURED
        retries = []
        owner._process_completion(_writable(71, attempts[0]), retries)
        (entry,) = retries
        assert owner._join_record(entry.context) is entry
        try:
            asyncio.get_running_loop().call_soon(owner._retry_attempt(entry), entry)
            await _turn()
            assert not admitted.done()
            assert attempts == [entry.context]
        finally:
            run(owner._release_writer, entry, completion_runtime._RECORD).result(5)
        await asyncio.wait_for(admitted, 5)
        await _turn()
        assert attempts == [entry.context, entry.context]
        if reply:
            record = ZlinkCompletion(
                kind=ZLINK_COMPLETION_REQUEST, completion_id=72, user_context=entry.context
            )
            owner._process_completion(record, [])
            assert await asyncio.wait_for(reply[0], 5) == []
        assert not owner._entries and not owner._entries_by_id

    monkeypatch.setattr(owner, "_submit_initial_send", initial)
    monkeypatch.setattr(owner, "_submit_parts", submit)
    asyncio.run(exercise())


def test_blocking_submit_does_not_hold_writer(completion_runtime, monkeypatch):
    owner, public = _owner(completion_runtime)
    entered, resume, popped = threading.Event(), threading.Event(), threading.Event()
    submitted = []
    workers = []

    def receive(handle, out, flags):
        if popped.is_set():
            return int(zlink.RecvResult.NO_DATA)
        record = ZlinkCompletion(
            kind=ZLINK_COMPLETION_REQUEST, completion_id=71, user_context=submitted[0].context
        )
        ctypes.memmove(out, ctypes.byref(record), ctypes.sizeof(record))
        popped.set()
        return int(zlink.RecvResult.OK)

    def submit(target, parts, flags, entry, timeout):
        owner._close_unsubmitted(parts)
        assert flags == 0
        submitted.append(entry)
        entered.set()
        assert resume.wait(5)
        workers.append(run(owner.drain, public))
        assert popped.wait(5)
        assert not workers[0].done()
        return int(zlink.SubmitResult.OK), 0, 71

    monkeypatch.setattr(owner, "_submit_parts", submit)
    monkeypatch.setattr(lib(), "zlink_completion_recv", receive)
    caller = run(owner.submit_request_sync, None, b"request", 5000)
    try:
        assert entered.wait(5)
        assert submitted[0].load() == 0
    finally:
        resume.set()
        assert caller.result(5) == []
        assert workers[0].result(5).total_count == 1
    assert not owner._entries and not owner._entries_by_id


def test_packet_close_sleeps_until_receive_finishes(monkeypatch):
    packet = zlink.StreamPacket()
    sleeping, resume = threading.Event(), threading.Event()
    delays = []

    def sleep(seconds):
        delays.append(seconds)
        sleeping.set()
        assert resume.wait(5)

    packet._begin_receive()
    monkeypatch.setattr(time, "sleep", sleep)
    closing = run(packet.close)
    try:
        assert sleeping.wait(5)
        assert not closing.done()
        assert delays[0] > 0
    finally:
        packet._finish_receive("rid")
        resume.set()
        closing.result(5)
    assert packet.is_empty


@pytest.mark.parametrize("accepted", (True, False))
def test_blocking_close_during_admission(completion_runtime, accepted, monkeypatch):
    owner, _ = _owner(completion_runtime)

    def submit(target, parts, flags, entry, timeout):
        owner._close_unsubmitted(parts)
        run(owner.shutdown).result(5)
        if accepted:
            return int(zlink.SubmitResult.OK), 0, 71
        return int(zlink.SubmitResult.NOT_CONNECTED), errno.ENOTCONN, 0

    monkeypatch.setattr(owner, "_submit_parts", submit)
    caller = run(owner.submit_request_sync, None, b"request", 5000)
    with pytest.raises(zlink.RequestError if accepted else zlink.SubmitError) as raised:
        caller.result(5)
    expected = zlink.RequestResult.TERMINATED if accepted else zlink.SubmitResult.NOT_CONNECTED
    assert raised.value.result == expected
    assert not owner._entries and not owner._entries_by_id and not owner._early_writable
