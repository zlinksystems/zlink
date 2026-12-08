# SPDX-License-Identifier: MPL-2.0

"""Request submit cleanup in the Python completion-owner fallback."""

import subprocess
import sys


_CHILD_SCRIPT = r'''
import asyncio
import sys
from unittest.mock import patch

sys.modules["zlink._native._zlink_native"] = None

import zlink
from zlink._runtime.messaging import routed_async, native_parts

assert routed_async._native_extension is None

async def exercise_attempt_raises():
    with (
        zlink.create_context() as context,
        zlink.create_dealer_socket(context) as dealer,
        zlink.create_poller() as poller,
        zlink.Message.from_(b"staged part" * 64) as part,
    ):
        assert native_parts._native_extension is None
        poller.add_socket(dealer, zlink.PollEventFlag.POLLCOMPLETION, 1)
        owner = dealer._completion_owner
        attempts = []
        failure = RuntimeError("submit attempt failed")

        def fail_after_registration(entry):
            attempts.append(entry)
            assert owner._entries[entry.context] is entry
            assert entry.payload is not None
            raise failure

        references = part.ref_count()
        with patch.object(owner, "_attempt_request", fail_after_registration):
            try:
                dealer.request().message(part).submit()
            except RuntimeError as raised:
                assert raised is failure
            else:
                raise AssertionError("submit did not raise")
        (entry,) = attempts
        assert entry.payload is None
        assert not owner._entries
        assert not owner._entries_by_id
        assert part.ref_count() == references

async def exercise_part_close_fails():
    with (
        zlink.create_context() as context,
        zlink.create_dealer_socket(context) as dealer,
        zlink.create_router_socket(context) as router,
        zlink.create_poller() as poller,
        zlink.Message.from_(b"ping") as part,
    ):
        assert native_parts._native_extension is None
        router.options.linger_ms = dealer.options.linger_ms = 0
        router.bind("inproc://request-lifetime-close-failure-fallback")
        dealer.connect("inproc://request-lifetime-close-failure-fallback")
        poller.add_socket(dealer, zlink.PollEventFlag.POLLCOMPLETION, 1)
        failure = RuntimeError("caller part close failed")

        def fail_close():
            raise failure

        with patch.object(part, "close", fail_close):
            try:
                dealer.request().message(part).timeout(2).submit()
            except RuntimeError as raised:
                assert raised is failure
            else:
                raise AssertionError("submit did not raise")
        owner = dealer._completion_owner
        (entry,) = owner._entries.values()
        assert entry.waiting_native
        assert entry.future.cancelled()
        assert entry.payload is None
        with zlink.create_received() as received:
            async with asyncio.timeout(2):
                while not router.recv_into(received, flags=zlink.RecvFlags.DONT_WAIT):
                    await asyncio.sleep(0)
            received.reply().message(b"pong").submit()
        events = zlink.create_poll_events(1)
        async with asyncio.timeout(2):
            while owner._entries:
                poller.wait(events, 100)
                await asyncio.sleep(0)
        assert not owner._entries_by_id
        assert entry.future.cancelled()

if sys.argv[1] == "attempt-raises":
    asyncio.run(exercise_attempt_raises())
elif sys.argv[1] == "part-close-fails":
    asyncio.run(exercise_part_close_fails())
else:
    raise AssertionError(f"unknown scenario: {sys.argv[1]}")
'''


def test_request_submit_releases_staging_if_attempt_raises_fallback():
    result = subprocess.run(
        [sys.executable, "-c", _CHILD_SCRIPT, "attempt-raises"],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    assert result.stdout == ""
    assert result.stderr == ""


def test_request_submit_discards_reply_if_caller_part_close_fails_fallback():
    result = subprocess.run(
        [sys.executable, "-c", _CHILD_SCRIPT, "part-close-fails"],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    assert result.stdout == ""
    assert result.stderr == ""
