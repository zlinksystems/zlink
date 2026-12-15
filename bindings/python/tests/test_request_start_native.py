# SPDX-License-Identifier: MPL-2.0

"""Async request submit runs as one native call, like start_send (#5748)."""

import asyncio
import os
import sys

import pytest
import zlink
from zlink._runtime.messaging import routed_async

pytestmark = pytest.mark.skipif(
    routed_async._native_extension is None, reason="native extension required"
)


def test_native_extension_exposes_start_request():
    assert callable(routed_async._native_extension.start_request)


def test_request_submit_runs_few_python_frames_in_the_owner():
    async def exercise():
        with (
            zlink.create_context() as context,
            zlink.create_dealer_socket(context) as dealer,
            zlink.create_router_socket(context) as router,
        ):
            dealer.options.linger_ms = router.options.linger_ms = 0
            router.bind("inproc://request-start-native")
            dealer.connect("inproc://request-start-native")
            counts, names, contexts = [], set(), []
            owner = dealer._completion_owner
            poller = zlink.create_poller()
            poller.add_socket(dealer, zlink.PollEventFlag.POLLCOMPLETION, 1)
            for _ in range(3):
                operation = dealer.request().message(b"x").timeout(2)
                calls = []
                before = set(owner._entries)

                def profile(frame, event, arg):
                    if event == "call" and os.path.basename(
                        frame.f_code.co_filename
                    ) == "routed_async.py":
                        calls.append(frame.f_code.co_name)

                sys.setprofile(profile)
                try:
                    submission = operation.submit()
                finally:
                    sys.setprofile(None)
                counts.append(len(calls))
                names.update(calls)
                (added,) = set(owner._entries) - before
                entry = owner._entries[added]
                assert type(entry) is routed_async._RequestEntry
                assert entry.context == added
                contexts.append(added)
                del entry
                submission.reply.cancel()
            poller.close()
            return counts, names, contexts

    counts, names, contexts = asyncio.run(exercise())
    # One Python frame per request is the entry-side publish; before start_request it was 21.
    assert counts[-1] <= 6, counts
    # The native start builds the _RequestEntry itself, with the next context
    # from the same counter, without the Python __new__ frame (#25).
    assert "__new__" not in names, names
    assert contexts == sorted(contexts) and len(set(contexts)) == 3, contexts


def _request_error(prepare):
    async def exercise():
        with (
            zlink.create_context() as context,
            zlink.create_dealer_socket(context) as dealer,
            zlink.create_poller() as poller,
        ):
            dealer.options.linger_ms = 0
            owner = dealer._completion_owner
            prepare(dealer, poller, owner)
            with pytest.raises(zlink.SubmitError) as raised:
                dealer.request().message(b"x").timeout(1).submit()
            return raised.value, dict(owner._entries)

    return asyncio.run(exercise())


def test_request_without_a_public_owner_is_invalid_state():
    error, entries = _request_error(lambda dealer, poller, owner: None)
    assert error.code == zlink.SubmitResult.INVALID_STATE
    assert error.internal_errno == 0
    assert not entries


def test_request_after_owner_shutdown_registers_nothing():
    def prepare(dealer, poller, owner):
        poller.add_socket(dealer, zlink.PollEventFlag.POLLCOMPLETION, 1)
        owner._shutdown = True

    error, entries = _request_error(prepare)
    assert error.code == zlink.SubmitResult.INVALID_STATE
    assert error.internal_errno != 0
    assert not entries
