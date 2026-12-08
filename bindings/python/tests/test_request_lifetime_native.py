# SPDX-License-Identifier: MPL-2.0

"""Request lifetime runs natively: completion drain and submit (#5748).

The native drain settles a reply without a Python frame in the owner, and the
registry end state equals the Python fallback owner.
"""

import asyncio
import os
import sys

import pytest
import zlink
from zlink._runtime.messaging import routed_async

pytestmark = pytest.mark.skipif(
    routed_async._native_extension is None, reason="native extension required"
)

_FRAME_FILES = ("routed_async.py", "socket_base.py", "ffi.py")


def _exchange(count):
    """Run count requests; return (python frames during drain, replies, registry sizes)."""

    async def exercise():
        with (
            zlink.create_context() as context,
            zlink.create_dealer_socket(context) as dealer,
            zlink.create_router_socket(context) as router,
            zlink.create_poller() as poller,
        ):
            dealer.options.linger_ms = router.options.linger_ms = 0
            router.bind("inproc://request-lifetime-native")
            dealer.connect("inproc://request-lifetime-native")
            poller.add_socket(dealer, zlink.PollEventFlag.POLLCOMPLETION, 1)
            events = zlink.create_poll_events(1)
            submissions = [
                dealer.request().message(b"ping").timeout(5).submit()
                for _ in range(count)
            ]
            for _ in range(count):
                received = zlink.create_received()
                while not router.recv_into(received, flags=zlink.RecvFlags.DONT_WAIT):
                    await asyncio.sleep(0)
                reply = received.reply().messages(b"pong")
                reply.submit()
                received.close()
            await asyncio.sleep(0.05)
            frames = []

            def profile(frame, event, arg):
                if event == "c_call" and getattr(arg, "__name__", "") == "byref":
                    frames.append("byref")
                if event == "call" and os.path.basename(
                    frame.f_code.co_filename
                ) in _FRAME_FILES:
                    frames.append(frame.f_code.co_name)

            sys.setprofile(profile)
            try:
                while poller.wait(events, 0):
                    pass
            finally:
                sys.setprofile(None)
            replies = []
            for submission in submissions:
                parts = await submission.reply
                replies.append([part.to_bytes() for part in parts])
                for part in parts:
                    part.close()
            owner = dealer._completion_owner
            sizes = (len(owner._entries), len(owner._entries_by_id), len(owner._early_writable))
            return frames, replies, sizes

    return asyncio.run(exercise())


def test_completion_drain_runs_no_python_frames_in_the_owner():
    frames, replies, sizes = _exchange(8)
    more_frames, more_replies, more_sizes = _exchange(32)
    # Per-request work is native: the census of Python frames and ctypes
    # pointers during the drain does not grow with the number of replies
    # (what remains is the poller.wait wrapper, once per wait call).
    assert sorted(frames) == sorted(more_frames), (frames, more_frames)
    for name in ("_unregister", "_release_native_wait_locked", "_handle"):
        assert name not in frames, frames
    assert replies == [[b"pong"]] * 8
    assert more_replies == [[b"pong"]] * 32
    assert sizes == more_sizes == (0, 0, 0)


def _python_timeout_to_ms(timeout):
    """The Python fallback rule the native conversion must equal."""

    limit = 0xFFFFFFFF
    if timeout in (None, 0):
        return 0
    milliseconds = float(timeout) * 1000
    if not 0 <= milliseconds <= limit:
        raise ValueError(f"timeout must be between 0 and {limit / 1000} seconds")
    return max(1, int(milliseconds))


@pytest.mark.parametrize(
    "timeout",
    (
        None, 0, 0.0, False, True, 0.0004, 0.001, 1, 1.5, 2.9999,
        4294967.295, 4294967.296, -1, -0.0001, float("nan"), float("inf"),
        "1.5", "x", [1],
    ),
)
def test_native_timeout_conversion_equals_python_rule(timeout):
    from zlink._runtime.messaging import request_reply

    def outcome(function):
        try:
            return ("ok", function(timeout))
        except (ValueError, TypeError) as error:
            return (type(error).__name__, str(error) if isinstance(error, ValueError) else "")

    assert request_reply._timeout_to_ms is routed_async._native_extension.timeout_to_ms
    assert outcome(request_reply._timeout_to_ms) == outcome(_python_timeout_to_ms)


def _submit_frames(prepare):
    """Names of Python frames run by one RequestOp.submit() on a live socket."""

    async def exercise():
        with (
            zlink.create_context() as context,
            zlink.create_dealer_socket(context) as dealer,
            zlink.create_router_socket(context) as router,
            zlink.create_poller() as poller,
        ):
            dealer.options.linger_ms = router.options.linger_ms = 0
            router.bind("inproc://request-lifetime-submit")
            dealer.connect("inproc://request-lifetime-submit")
            poller.add_socket(dealer, zlink.PollEventFlag.POLLCOMPLETION, 1)
            operation = prepare(dealer)
            frames = []

            def profile(frame, event, arg):
                if event == "call":
                    frames.append(frame.f_code.co_name)
                elif event == "c_call" and getattr(arg, "__name__", "") == "byref":
                    frames.append("byref")

            sys.setprofile(profile)
            try:
                submission = operation.submit()
            finally:
                sys.setprofile(None)
            submission.reply.cancel()
            return frames

    return asyncio.run(exercise())


def test_request_submit_projection_runs_no_python_frames():
    frames = _submit_frames(lambda dealer: dealer.request().message(b"x").timeout(2))
    for name in (
        "submit",
        "submit_request",
        "_finish_initial_submit",
        "_consume_submitted_messages",
        "_payload_parts",
        "_timeout_to_ms",
        "__call__",
        "byref",
    ):
        assert name not in frames, frames


def test_request_submit_checks_match_the_python_builder():
    async def exercise():
        with zlink.create_context() as context, zlink.create_dealer_socket(context) as dealer:
            empty = dealer.request()
            with pytest.raises(zlink.SubmitError) as raised:
                empty.submit()
            assert raised.value.code == zlink.SubmitResult.INVALID_ARGUMENT
            double = dealer.request().message(b"x")
            double._submitted = True
            with pytest.raises(zlink.SubmitError) as raised:
                double.submit()
            assert raised.value.code == zlink.SubmitResult.INVALID_STATE
            bad_timeout = dealer.request().message(b"x").timeout(-1)
            with pytest.raises(ValueError):
                bad_timeout.submit()
            # a failed timeout leaves the builder consumed, like the Python body
            assert bad_timeout._submitted is True

    asyncio.run(exercise())


def test_request_submit_keeps_core_errno_out_of_ctypes():
    import ctypes
    import errno

    async def exercise():
        with (
            zlink.create_context() as context,
            zlink.create_router_socket(context) as router,
            zlink.create_poller() as poller,
            zlink.Message.from_(b"caller owns this on rejection") as part,
        ):
            router.options.linger_ms = 0
            router.router_options.mandatory = True
            poller.add_socket(router, zlink.PollEventFlag.POLLCOMPLETION, 1)
            missing = zlink.RoutingId.from_(b"missing-route")
            previous = ctypes.set_errno(12345)
            try:
                with pytest.raises(zlink.SubmitError) as raised:
                    router.request(missing).message(part).submit()
                assert ctypes.get_errno() == 12345
            finally:
                ctypes.set_errno(previous)
            assert raised.value.result == zlink.SubmitResult.NOT_CONNECTED
            assert raised.value.internal_errno == errno.EHOSTUNREACH
            assert part.to_bytes() == b"caller owns this on rejection"
            assert not router._completion_owner._entries
            assert not router._completion_owner._entries_by_id

    asyncio.run(exercise())


def test_request_submit_releases_staging_if_attempt_raises(monkeypatch):
    async def exercise():
        with (
            zlink.create_context() as context,
            zlink.create_dealer_socket(context) as dealer,
            zlink.create_poller() as poller,
            zlink.Message.from_(b"staged part" * 64) as part,
        ):
            dealer.options.linger_ms = 0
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
            monkeypatch.setattr(owner, "_attempt_request", fail_after_registration)
            with pytest.raises(RuntimeError) as raised:
                dealer.request().message(part).submit()
            assert raised.value is failure
            entry, = attempts
            assert entry.payload is None
            assert not owner._entries
            assert not owner._entries_by_id
            assert part.ref_count() == references

    asyncio.run(exercise())


def test_request_submit_discards_reply_if_caller_part_close_fails(monkeypatch):
    async def exercise():
        with (
            zlink.create_context() as context,
            zlink.create_dealer_socket(context) as dealer,
            zlink.create_router_socket(context) as router,
            zlink.create_poller() as poller,
            zlink.Message.from_(b"ping") as part,
        ):
            dealer.options.linger_ms = router.options.linger_ms = 0
            router.bind("inproc://request-lifetime-close-failure")
            dealer.connect("inproc://request-lifetime-close-failure")
            poller.add_socket(dealer, zlink.PollEventFlag.POLLCOMPLETION, 1)
            failure = RuntimeError("caller part close failed")

            def fail_close():
                raise failure

            with monkeypatch.context() as patch:
                patch.setattr(part, "close", fail_close)
                with pytest.raises(RuntimeError) as raised:
                    dealer.request().message(part).timeout(2).submit()
            assert raised.value is failure
            owner = dealer._completion_owner
            entry, = owner._entries.values()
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

    asyncio.run(exercise())
