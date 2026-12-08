# SPDX-License-Identifier: MPL-2.0

"""A request keeps the bytes it was submitted with, whatever the payload size (#6740)."""

import asyncio

import pytest
import zlink


@pytest.mark.parametrize("size", [64, 256, 1024, 4096, 16384, 65536])
@pytest.mark.parametrize("kind", [bytearray, bytes])
def test_request_delivers_the_submitted_payload_after_source_mutation(size, kind):
    async def exercise():
        with (
            zlink.create_context() as context,
            zlink.create_dealer_socket(context) as dealer,
            zlink.create_router_socket(context) as router,
        ):
            dealer.options.linger_ms = router.options.linger_ms = 0
            endpoint = f"inproc://request-snapshot-{kind.__name__}-{size}"
            router.bind(endpoint)
            dealer.connect(endpoint)
            completions = zlink.create_poller()
            completions.add_socket(dealer, zlink.PollEventFlag.POLLCOMPLETION, 1)
            expected = bytes((index * 7 + 3) & 0xFF for index in range(size))
            payload = kind(expected)
            submission = dealer.request().message(payload).timeout(5).submit()
            if kind is bytearray:
                payload[:] = b"\xff" * size
            received = zlink.create_received()
            try:
                poller = zlink.create_poller()
                events = zlink.create_poll_events(1)
                poller.add_socket(router, zlink.PollEventFlag.POLLIN, 1)
                assert poller.wait(events, 5000) == 1
                assert router.recv_into(received)
                parts = received.to_bytes_list()
                poller.close()
            finally:
                received.close()
            submission.reply.cancel()
            completions.close()
            return parts, expected

    parts, expected = asyncio.run(exercise())
    assert parts[-1] == expected
