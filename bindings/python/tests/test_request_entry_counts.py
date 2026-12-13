# SPDX-License-Identifier: MPL-2.0

"""Count native request retirement and reply closes on a real DEALER/ROUTER link."""

import asyncio
from collections import Counter

import zlink
from zlink._runtime.messaging import routed_async


def test_request_entries_and_reply_closes_after_ten_thousand_requests(monkeypatch):
    closed = Counter()

    class CountedReply(routed_async.Message):
        def close(self):
            closed[self.to_bytes()] += 1
            super().close()

    monkeypatch.setattr(routed_async, "Message", CountedReply)

    async def exercise():
        assert routed_async._native_extension is not None
        outcomes = Counter()
        expected_closes = Counter()
        entries = []
        with (
            zlink.create_context() as context,
            zlink.create_dealer_socket(context) as dealer,
            zlink.create_router_socket(context) as router,
            zlink.create_poller() as poller,
            zlink.create_received() as received,
        ):
            dealer.options.linger_ms = router.options.linger_ms = 0
            router.options.receive_timeout_ms = 5000
            router.router_options.mandatory = True
            router.bind("inproc://request-entry-counts")
            dealer.connect("inproc://request-entry-counts")
            dealer.send().message(b"ready").submit_sync()
            assert router.recv_into(received)
            assert received.parts[0].to_bytes() == b"ready"

            poller.add_socket(dealer, zlink.PollEventFlag.POLLCOMPLETION, 1)
            events = zlink.create_poll_events(1)
            owner = dealer._completion_owner
            batch_size = 500

            for start in range(0, 10_000, batch_size):
                requests = []
                for index in range(start, start + batch_size):
                    # Every 20 submissions include one caller cancel and one timeout.
                    kind = index % 20
                    request = index.to_bytes(4, "big")
                    reply = b"reply" * 16 + request
                    future = (
                        dealer.request()
                        .message(request)
                        .timeout(0.1 if kind == 19 else 10)
                        .submit()
                        .reply
                    )
                    if kind == 18:
                        assert future.cancel()
                    requests.append((kind, request, reply, future))

                batch_entries = tuple(owner._entries.values())
                assert {entry.future for entry in batch_entries} == {
                    future for _, _, _, future in requests
                }
                assert sum(entry.waiting_native for entry in batch_entries) == batch_size
                entries.extend(batch_entries)

                for kind, request, reply, _ in requests:
                    assert router.recv_into(received)
                    assert received.parts[0].to_bytes() == request
                    if kind != 19:
                        received.reply().message(reply).submit()
                        expected_closes[reply] = 1

                # Poller.wait drains the real completion queue. In particular,
                # a cancelled Future can be done while its native wait is live.
                while any(entry.waiting_native for entry in batch_entries):
                    assert poller.wait(events, 5000), "request completion did not arrive"

                replies = await asyncio.wait_for(
                    asyncio.gather(
                        *(future for _, _, _, future in requests),
                        return_exceptions=True,
                    ),
                    timeout=5,
                )
                assert len(replies) == len(requests)
                for (kind, _, reply, _), result in zip(requests, replies):
                    if kind == 18:
                        assert isinstance(result, asyncio.CancelledError)
                        outcomes["cancelled"] += 1
                    elif kind == 19:
                        assert isinstance(result, zlink.RequestError)
                        assert result.result == zlink.RequestResult.TIMED_OUT
                        outcomes["timed_out"] += 1
                    else:
                        part, = result
                        assert part.to_bytes() == reply
                        assert closed[reply] == 0
                        part.close()
                        outcomes["replied"] += 1

            # Check before the socket's close can clear anything. Keep the entry
            # references so this also checks entries removed from both registries.
            assert len(owner._entries) == len(owner._entries_by_id) == 0
            assert len(entries) == 10_000
            assert sum(entry.waiting_native for entry in entries) == 0
            assert outcomes == {"replied": 9000, "cancelled": 500, "timed_out": 500}
            assert len(expected_closes) == 9500
            assert closed == expected_closes

    asyncio.run(exercise())
