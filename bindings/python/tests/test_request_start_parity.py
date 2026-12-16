# SPDX-License-Identifier: MPL-2.0

"""Request submit behaves the same natively and in the Python fallback (#5748).

Every test runs against the native owner and the Python fallback owner
(`completion_runtime`) with the same input and asserts the same outcome.
"""

import asyncio
import ctypes
import errno
import threading
from unittest.mock import patch

import pytest

import zlink
from zlink._native.ffi import (
    ZLINK_COMPLETION_REQUEST,
    ZlinkCompletion,
    lib,
)

from test_completion_projection_contract import completion_runtime  # noqa: F401
from test_submit_join_contract import (  # noqa: F401
    BACKPRESSURED,
    OK,
    _owner,
    _turn,
    _writable,
)


def _reply_completion(completion_id, context):
    completion = ZlinkCompletion()
    completion.struct_size = ctypes.sizeof(ZlinkCompletion)
    completion.kind = ZLINK_COMPLETION_REQUEST
    completion.completion_id = completion_id
    completion.user_context = context
    completion.request_result = int(zlink.RequestResult.OK)
    completion.reply_part_count = 0
    return completion


@pytest.mark.parametrize("reply_token", (91, 92), ids=("matching", "mismatching"))
def test_completion_arriving_during_submit_is_joined(
    completion_runtime, reply_token  # noqa: F811
):
    owner, public_owner = _owner(completion_runtime)
    import threading
    from test_completion_concurrency import run

    popped = threading.Event()
    workers = []
    seen = []

    def submit(target, native_parts, flags, entry, timeout_ms=None):
        owner._close_unsubmitted(native_parts)
        completion = _reply_completion(reply_token, entry.context)
        receives = []

        def receive(handle, output, receive_flags):
            receives.append(None)
            if len(receives) > 1:
                return int(zlink.RecvResult.NO_DATA)
            ctypes.memmove(output, ctypes.byref(completion), ctypes.sizeof(completion))
            popped.set()
            return int(zlink.RecvResult.OK)

        def drain():
            with patch.object(lib(), "zlink_completion_recv", side_effect=receive):
                return owner.drain(public_owner)

        workers.append(run(drain))
        assert popped.wait(5)
        seen.append(entry)
        return OK[0], 0, 91

    async def exercise():
        with patch.object(owner, "_submit_parts", side_effect=submit):
            result, admitted, reply = owner.submit_request(None, b"payload", 1000)
            assert workers[0].result(5).total_count == 1
            await asyncio.wait_for(admitted, 5)
            try:
                outcome = ("ok", await asyncio.wait_for(reply, 5))
            except zlink.RequestError as error:
                outcome = ("error", error.code, error.internal_errno)
            return result, outcome

    result, outcome = asyncio.run(exercise())
    assert result == zlink.SubmitResult.OK
    if reply_token == 91:
        assert outcome == ("ok", [])
    else:
        assert outcome == ("error", zlink.RequestResult.INTERNAL_ERROR, errno.EPROTO)
    assert seen[0].settled
    # A matching token retires the wait; a mismatching one leaves it to Core's late completion.
    assert seen[0].waiting_native == (reply_token != 91)
    if reply_token == 91:
        assert not owner._entries
        assert not owner._entries_by_id


@pytest.mark.parametrize("ending", ("cancel", "shutdown"))
def test_backpressure_wait_ending_releases_the_payload_once(
    completion_runtime, ending  # noqa: F811
):
    owner, public_owner = _owner(completion_runtime)
    submissions = []
    closed = []

    def submit(target, native_parts, flags, entry, timeout_ms=None):
        submissions.append(entry)
        closed.append(len(native_parts))
        owner._close_unsubmitted(native_parts)
        return BACKPRESSURED[0], BACKPRESSURED[1], 71

    async def exercise():
        with patch.object(owner, "_submit_parts", side_effect=submit):
            submission = owner.submit_request(None, [b"a", b"b"], 1000)
            entry = submissions[0]
            assert entry.payload is not None
            if ending == "cancel":
                submission[1].cancel()
                await _turn()
                receives = []

                def receive(handle, output, flags):
                    receives.append(None)
                    if len(receives) > 1:
                        return int(zlink.RecvResult.NO_DATA)
                    completion = _writable(71, entry.context)
                    ctypes.memmove(
                        output, ctypes.byref(completion), ctypes.sizeof(completion)
                    )
                    return int(zlink.RecvResult.OK)

                with patch.object(lib(), "zlink_completion_recv", side_effect=receive):
                    owner.drain(public_owner)
            else:
                owner.shutdown()
            await _turn()
            return submission, entry

    submission, entry = asyncio.run(exercise())
    assert len(submissions) == 1
    assert entry.settled
    assert entry.payload is None
    assert entry.target is None
    assert not owner._entries
    assert not owner._entries_by_id
    if ending == "cancel":
        assert submission[1].cancelled()
    else:
        assert submission[1].done()
        assert isinstance(submission[1].exception(), zlink.SubmitError)
        assert submission[2].exception() is submission[1].exception()


def test_admission_from_another_thread_resolves_on_the_loop(
    completion_runtime,  # noqa: F811
):
    owner, _ = _owner(completion_runtime)
    submissions = []

    def submit(target, native_parts, flags, entry, timeout_ms=None):
        submissions.append(entry)
        owner._close_unsubmitted(native_parts)
        if len(submissions) == 1:
            return BACKPRESSURED[0], BACKPRESSURED[1], 71
        return OK[0], 0, 72

    async def exercise():
        with patch.object(owner, "_submit_parts", side_effect=submit):
            result, admitted, reply = owner.submit_request(None, b"payload", 1000)
            assert result == zlink.SubmitResult.BACKPRESSURED
            entry = submissions[0]
            threads = []

            def attempt():
                threads.append(threading.get_ident())
                owner._attempt_request(entry)

            await asyncio.to_thread(attempt)
            await asyncio.wait_for(admitted, 2)
            return threads[0], entry, reply

    thread, entry, reply = asyncio.run(exercise())
    assert thread != threading.get_ident()
    assert len(submissions) == 2
    assert entry.completion_id == 72
    assert entry.waiting_native
    assert entry.payload is None
    assert owner._entries_by_id[72] is entry
    reply.cancel()


def test_retry_after_the_loop_closed_fails_the_request(completion_runtime):  # noqa: F811
    owner, _ = _owner(completion_runtime)
    submissions = []

    def submit(target, native_parts, flags, entry, timeout_ms=None):
        submissions.append(entry)
        owner._close_unsubmitted(native_parts)
        return BACKPRESSURED[0], BACKPRESSURED[1], 71

    loop = asyncio.new_event_loop()

    async def first():
        with patch.object(owner, "_submit_parts", side_effect=submit):
            return owner.submit_request(None, b"payload", 1000)

    submission = loop.run_until_complete(first())
    loop.close()
    entry = submissions[0]
    owner._dispatch_retry(entry)
    assert entry.settled
    assert isinstance(entry._error, RuntimeError)
    assert not owner._entries
    assert len(submissions) == 1
    del submission


@pytest.mark.parametrize(
    "target, timeout_ms, expected",
    (
        (None, "x", ValueError),
        (None, None, TypeError),
        ("not-bytes", 1000, TypeError),
    ),
)
def test_entry_conversion_failure_keeps_the_original_exception(
    completion_runtime, target, timeout_ms, expected  # noqa: F811
):
    owner, _ = _owner(completion_runtime)
    submissions = []

    async def exercise():
        with patch.object(
            owner, "_submit_parts", side_effect=lambda *a, **k: submissions.append(a)
        ):
            owner.submit_request(target, b"payload", timeout_ms)

    with pytest.raises(expected):
        asyncio.run(exercise())
    assert not submissions
    assert not owner._entries
    assert not owner._entries_by_id


def test_token_at_the_top_of_the_uint64_range_is_tracked(completion_runtime):  # noqa: F811
    owner, _ = _owner(completion_runtime)
    token = 2**64 - 1

    def submit(target, native_parts, flags, entry, timeout_ms=None):
        owner._close_unsubmitted(native_parts)
        return OK[0], 0, token

    async def exercise():
        with patch.object(owner, "_submit_parts", side_effect=submit):
            result, admitted, reply = owner.submit_request(None, b"payload", 1000)
            await admitted
            return result, reply

    result, reply = asyncio.run(exercise())
    assert result == zlink.SubmitResult.OK
    assert list(owner._entries_by_id) == [token]
    assert len(owner._entries) == 1
