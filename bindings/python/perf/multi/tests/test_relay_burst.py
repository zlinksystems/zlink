# SPDX-License-Identifier: MPL-2.0

import asyncio
import threading
import time
import unittest

import zlink

from perf_multi_common import RoutedReplySender, drain_relay_recv_burst, recv_nonblocking, safe_poll
from perf_multi_measurement import MAX_BURST_PER_SENDER


class RelayBurstTest(unittest.IsolatedAsyncioTestCase):
    async def test_recv_burst_yields_at_max_burst_so_writable_completes(self):
        stop = threading.Event()
        with zlink.create_context() as ctx:
            ctx.options.auto_hwm_enabled = False
            with zlink.create_router_socket(ctx) as router, \
                 zlink.create_dealer_socket(ctx) as blocked, \
                 zlink.create_dealer_socket(ctx) as burst, \
                 zlink.create_poller() as poller:
                endpoint = f"inproc://perf-python-routed-relay-burst-{time.time_ns()}"
                router.options.linger_ms = 0
                router.options.send_high_water_mark = 1
                router.options.receive_high_water_mark = 65536
                router.options.receive_timeout_ms = 2000
                router.options.mandatory = True
                blocked.options.linger_ms = 0
                blocked.options.receive_high_water_mark = 1
                blocked.options.send_high_water_mark = 65536
                blocked.options.receive_timeout_ms = 2000
                blocked.set_routing_id(b"blocked-peer")
                burst.options.linger_ms = 0
                burst.options.receive_high_water_mark = 65536
                burst.options.send_high_water_mark = 65536
                burst.options.receive_timeout_ms = 2000
                burst.set_routing_id(b"burst-peer")

                router.bind(endpoint)
                blocked.connect(endpoint)
                burst.connect(endpoint)
                flags = zlink.PollEventFlag
                poller.add_socket(router, flags.POLLIN | flags.POLLCOMPLETION, 0)
                events = zlink.create_poll_events(1)
                replies = RoutedReplySender(poller, events)
                storage = zlink.create_received()
                echoed = zlink.create_received()
                try:
                    for i in range(4):
                        blocked.send().message(f"b{i}".encode()).message(b"").submit_sync()
                    self.assertGreater(safe_poll(poller, events, 1000), 0)
                    storage, drained = drain_relay_recv_burst(router, replies, storage, stop)
                    self.assertTrue(drained)
                    self.assertGreater(len(replies._pending), 0)

                    for i in range(MAX_BURST_PER_SENDER + 5):
                        burst.send().message(f"q{i}".encode()).message(b"").submit_sync()
                    self.assertGreater(safe_poll(poller, events, 1000), 0)
                    # Must yield after MAX_BURST_PER_SENDER so completions run before draining more.
                    storage, drained = drain_relay_recv_burst(router, replies, storage, stop)
                    self.assertFalse(drained)
                    self.assertGreater(len(replies._pending), 0)

                    received_blocked = 0
                    for _ in range(16):
                        while True:
                            msg = recv_nonblocking(blocked, storage=echoed)
                            if msg is None:
                                break
                            msg.close()
                            received_blocked += 1
                        if received_blocked == 4:
                            break
                        safe_poll(poller, events, 1000)
                        await asyncio.sleep(0)
                        replies.raise_if_failed()
                    self.assertEqual(received_blocked, 4)
                    self.assertEqual(len(replies._pending), 0)

                    storage, drained = drain_relay_recv_burst(router, replies, storage, stop)
                    self.assertTrue(drained)
                    replies.raise_if_failed()
                finally:
                    echoed.close()
                    storage.close()
