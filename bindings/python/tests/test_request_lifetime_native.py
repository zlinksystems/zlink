# SPDX-License-Identifier: MPL-2.0

"""Request lifetime runs natively: completion drain (step A) (#5748).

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
