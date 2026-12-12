# SPDX-License-Identifier: MPL-2.0

"""Public asyncio guarantees of routed request submissions."""

import asyncio
import threading

import zlink


def test_request_submission_exposes_future_behavior():
    async def exercise():
        with (
            zlink.create_context() as context,
            zlink.create_dealer_socket(context) as dealer,
            zlink.create_router_socket(context) as router,
            zlink.create_poller() as poller,
            zlink.create_received() as received,
        ):
            dealer.options.linger_ms = router.options.linger_ms = 0
            router.bind("inproc://request-submission-future-contract")
            dealer.connect("inproc://request-submission-future-contract")
            poller.add_socket(dealer, zlink.PollEventFlag.POLLCOMPLETION, 1)

            submission = dealer.request().message(b"request").timeout(5).submit()
            loop = asyncio.get_running_loop()
            assert isinstance(submission.admitted, asyncio.Future)
            assert isinstance(submission.reply, asyncio.Future)
            assert submission.admitted.get_loop() is loop
            assert submission.reply.get_loop() is loop
            assert not submission.reply.done()
            assert not submission.reply.cancelled()

            callback_called = loop.create_future()
            submission.reply.add_done_callback(
                lambda future: callback_called.set_result(future.result())
            )
            await submission.admitted
            assert router.recv_into(received)
            received.reply().message(b"reply").submit()
            events = zlink.create_poll_events(1)
            assert await asyncio.to_thread(poller.wait, events, 5000) == 1
            parts = await callback_called
            try:
                assert [part.to_bytes() for part in parts] == [b"reply"]
                assert submission.reply.done()
                assert not submission.reply.cancelled()
                assert submission.reply.result() is parts
            finally:
                for part in parts:
                    part.close()

    asyncio.run(exercise())


def test_request_future_callback_runs_on_loop_thread_when_other_thread_waits():
    async def exercise():
        with (
            zlink.create_context() as context,
            zlink.create_dealer_socket(context) as dealer,
            zlink.create_router_socket(context) as router,
            zlink.create_poller() as poller,
            zlink.create_received() as received,
        ):
            dealer.options.linger_ms = router.options.linger_ms = 0
            router.bind("inproc://request-submission-thread-contract")
            dealer.connect("inproc://request-submission-thread-contract")
            poller.add_socket(dealer, zlink.PollEventFlag.POLLCOMPLETION, 1)
            loop_thread = threading.get_ident()
            submission = dealer.request().message(b"request").timeout(5).submit()
            await submission.admitted
            assert router.recv_into(received)
            received.reply().message(b"reply").submit()

            loop = asyncio.get_running_loop()
            callback_thread = loop.create_future()
            submission.reply.add_done_callback(
                lambda _future: callback_thread.set_result(threading.get_ident())
            )
            events = zlink.create_poll_events(1)
            assert await asyncio.to_thread(poller.wait, events, 5000) == 1
            assert await asyncio.wait_for(callback_thread, 5) == loop_thread
            parts = submission.reply.result()
            for part in parts:
                part.close()

    asyncio.run(exercise())
