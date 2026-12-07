# SPDX-License-Identifier: MPL-2.0

import asyncio
import sys
import uuid
from types import SimpleNamespace

import pytest
import zlink
from zlink._runtime.messaging import routed_async

pytestmark = pytest.mark.skipif(
    routed_async._native_extension is None, reason="CPython native request storage"
)


@pytest.mark.parametrize("sizes", [(64,), (4096, 0, 256, 1, 2, 3, 4, 5, 6)])
def test_request_replays_exact_bytes_after_the_caller_drops_them(sizes):
    async def exercise():
        with (
            zlink.create_context() as context,
            zlink.create_dealer_socket(context) as dealer,
            zlink.create_router_socket(context) as router,
            zlink.create_poller() as poller,
        ):
            dealer.options.linger_ms = router.options.linger_ms = 0
            dealer.options.immediate = True
            router.options.receive_timeout_ms = 5000
            endpoint = f"inproc://request-retained-{uuid.uuid4().hex}"
            dealer.connect(endpoint)
            poller.add_socket(dealer, zlink.PollEventFlag.POLLCOMPLETION, 1)

            parts = [bytes([index + 1]) * size for index, size in enumerate(sizes)]
            observed_part = parts[0]
            original_refs = sys.getrefcount(observed_part)
            submit = dealer.request().messages(*parts).timeout(5).submit()
            assert submit.result == zlink.SubmitResult.BACKPRESSURED
            assert not submit.admitted.done()
            assert not submit.reply.done()
            assert sys.getrefcount(observed_part) == original_refs + 1
            del observed_part, parts

            router.bind(endpoint)
            events = zlink.create_poll_events(1)
            while not submit.admitted.done():
                assert poller.wait(events, 5000) == 1
                await asyncio.sleep(0)
            await submit.admitted
            assert not submit.reply.done()
            with zlink.create_received() as received:
                assert router.recv_into(received)
                assert received.to_bytes_list() == [
                    bytes([index + 1]) * size for index, size in enumerate(sizes)
                ]
                received.reply().message(b"reply").submit()
            while not submit.reply.done():
                assert poller.wait(events, 5000) == 1
                await asyncio.sleep(0)
            reply = await submit.reply
            try:
                assert [part.to_bytes() for part in reply] == [b"reply"]
            finally:
                for part in reply:
                    part.close()
            assert submit.result == zlink.SubmitResult.BACKPRESSURED

    asyncio.run(exercise())


@pytest.mark.parametrize("ending", ["close", "rejected"])
def test_request_releases_retained_bytes(ending, monkeypatch):
    async def exercise():
        with (
            zlink.create_context() as context,
            zlink.create_dealer_socket(context) as dealer,
            zlink.create_poller() as poller,
        ):
            dealer.options.linger_ms = 0
            dealer.options.immediate = True
            dealer.connect(f"inproc://request-release-{uuid.uuid4().hex}")
            poller.add_socket(dealer, zlink.PollEventFlag.POLLCOMPLETION, 1)

            source = bytes(range(64))
            original_refs = sys.getrefcount(source)
            owner = dealer._completion_owner
            during_submit = []
            if ending == "rejected":
                def reject(_target, parts, _flags, _entry, _timeout_ms):
                    during_submit.append(sys.getrefcount(source))
                    owner._close_unsubmitted(parts)
                    return int(zlink.SubmitResult.INVALID_STATE), 0, 0

                monkeypatch.setattr(owner, "_submit_parts", reject)
                with pytest.raises(zlink.SubmitError) as error:
                    dealer.request().message(source).timeout(5).submit()
                assert error.value.result == zlink.SubmitResult.INVALID_STATE
                del error
                assert during_submit == [original_refs + 2]
            else:
                submit = dealer.request().message(source).timeout(5).submit()
                assert submit.result == zlink.SubmitResult.BACKPRESSURED
                assert sys.getrefcount(source) == original_refs + 1
                poller.close()
                dealer.close()
                with pytest.raises(zlink.SubmitError) as admitted_error:
                    await submit.admitted
                with pytest.raises(zlink.SubmitError) as reply_error:
                    await submit.reply
                assert admitted_error.value is reply_error.value
                assert reply_error.value.result == zlink.SubmitResult.TERMINATED
            assert sys.getrefcount(source) == original_refs
            assert not owner._entries
            assert not owner._entries_by_id

    asyncio.run(exercise())


def test_submit_exception_traceback_releases_retained_bytes(monkeypatch):
    async def exercise():
        with (
            zlink.create_context() as context,
            zlink.create_dealer_socket(context) as dealer,
            zlink.create_poller() as poller,
        ):
            poller.add_socket(dealer, zlink.PollEventFlag.POLLCOMPLETION, 1)
            owner = dealer._completion_owner
            source = bytes(range(2))
            original_refs = sys.getrefcount(source)
            with monkeypatch.context() as patches:
                patches.setattr(owner, "_socket", SimpleNamespace(_handle=object()))
                with pytest.raises(TypeError) as error:
                    owner.submit_request(None, source, 5000)
            assert error.value.__traceback__ is not None
            assert sys.getrefcount(source) == original_refs
            assert not owner._entries
            assert not owner._entries_by_id

    asyncio.run(exercise())
