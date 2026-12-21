/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.perf.PerfSocketPollSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PerfMultiRoutedRelayContractTest {
    @Test
    void receivedPartsAreConsumedByDirectRelayAndEnvelopeCloseIsRepeatSafe()
        throws Exception {
        try (Context context = Zlink.createContext();
             DealerSocket dealer = context.createDealerSocket();
             RouterSocket router = context.createRouterSocket();
             Received routed = new Received();
             Received echoed = new Received()) {
            String endpoint = "inproc://perf-java-routed-relay-"
                + System.nanoTime();
            dealer.options().recvTimeout(Duration.ofSeconds(2));
            router.options().recvTimeout(Duration.ofSeconds(2));
            router.bind(endpoint);
            dealer.connect(endpoint);

            dealer.send()
                .message(Message.from("payload"))
                .message(new Message(0))
                .submit_sync();
            assertTrue(router.recv(routed, RecvFlags.NONE));

            RoutingId source = routed.getRoutingId().orElseThrow();
            List<Message> sourceParts = routed.parts();
            var admission = PerfMultiRoutedRelay.submitReply(
                router, source, sourceParts);

            assertEquals(0, sourceParts.get(0).size());
            assertEquals(0, sourceParts.get(1).size());
            routed.close();
            routed.close();
            if (admission.result() == SubmitResult.BACKPRESSURED) {
                admission.admitted().toCompletableFuture()
                    .get(2, TimeUnit.SECONDS);
            } else {
                assertEquals(SubmitResult.OK, admission.result());
            }

            assertTrue(dealer.recv(echoed, RecvFlags.NONE));
            assertEquals(2, echoed.parts().size());
            assertEquals("payload", echoed.parts().get(0).toUtf8String());
            assertEquals(0, echoed.parts().get(1).size());
        }
    }

    @Test
    void burstDrainYieldsAfterMaxBurstSoPendingWritableCompletes() throws Exception {
        try (Context context = Zlink.createContext();
             RouterSocket router = context.createRouterSocket();
             DealerSocket blocked = context.createDealerSocket();
             DealerSocket burst = context.createDealerSocket()) {
            context.options().autoHwmEnabled(false);
            router.options().sendHwm(1);
            router.options().recvHwm(65536);
            router.options().recvTimeout(Duration.ofSeconds(2));
            blocked.options().recvHwm(1);
            blocked.options().sendHwm(65536);
            blocked.options().recvTimeout(Duration.ofSeconds(2));
            burst.options().recvHwm(65536);
            burst.options().sendHwm(65536);
            burst.options().recvTimeout(Duration.ofSeconds(2));
            String endpoint = "inproc://perf-java-routed-relay-burst-" + System.nanoTime();
            router.bind(endpoint);
            blocked.setRoutingId(RoutingId.from("blocked-peer"));
            burst.setRoutingId(RoutingId.from("burst-peer"));
            blocked.connect(endpoint);
            burst.connect(endpoint);

            var stopRequested = new AtomicBoolean(false);
            var replies = new PerfMultiRoutedReplyQueue<Received>(reply -> {
                var submission = PerfMultiRoutedRelay.submitReply(
                    router, reply.getRoutingId().orElseThrow(), reply.parts());
                reply.close();
                return submission;
            }, Received::close, cause -> PerfMultiRoutedRelay.isStaleRoute(cause) || stopRequested.get());
            Received[] slot = { new Received() };
            try (replies;
                 PerfSocketPollSet pollSet = PerfSocketPollSet.fromSockets(
                     List.of(router), PollEventFlags.POLLIN, PollEventFlags.POLLCOMPLETION);
                 Received echoed = new Received()) {
                for (int i = 0; i < 4; i++) {
                    blocked.send().message(Message.from("b" + i)).message(new Message(0)).submit_sync();
                }
                assertTrue(pollSet.poll(1000) > 0);
                assertTrue(PerfMultiRoutedRelay.drainBurst(router, slot, replies, stopRequested));
                assertTrue(replies.pendingCount() > 0);

                int burstTotal = PerfMultiPacing.MAX_BURST_PER_SENDER + 5;
                for (int i = 0; i < burstTotal; i++) {
                    burst.send().message(Message.from("q" + i)).message(new Message(0)).submit_sync();
                }
                assertTrue(pollSet.poll(1000) > 0);
                // Must yield after MAX_BURST_PER_SENDER without draining the whole queue.
                assertFalse(PerfMultiRoutedRelay.drainBurst(router, slot, replies, stopRequested));
                assertTrue(replies.pendingCount() > 0);

                int receivedBlocked = 0;
                long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                pollSet.setEvents(0, PollEventFlags.POLLCOMPLETION);
                while (receivedBlocked < 4 || replies.pendingCount() > 0) {
                    while (blocked.recv(echoed, RecvFlags.DONT_WAIT)) {
                        receivedBlocked++;
                    }
                    if (receivedBlocked == 4 && replies.pendingCount() == 0) {
                        break;
                    }
                    long remainingMillis = TimeUnit.NANOSECONDS.toMillis(
                        deadlineNanos - System.nanoTime());
                    assertTrue(remainingMillis > 0,
                        "timed out waiting for blocked replies: received="
                            + receivedBlocked + ", pending=" + replies.pendingCount());
                    if (replies.pendingCount() > 0) {
                        pollSet.poll((int) Math.min(remainingMillis, 1000L));
                        replies.resume();
                    } else if (blocked.recv(echoed, RecvFlags.NONE)) {
                        receivedBlocked++;
                    }
                }
                assertEquals(4, receivedBlocked);
                assertEquals(0, replies.pendingCount());

                pollSet.setEvents(0, PollEventFlags.POLLIN, PollEventFlags.POLLCOMPLETION);
                assertTrue(PerfMultiRoutedRelay.drainBurst(router, slot, replies, stopRequested));
            } finally {
                slot[0].close();
            }
        }
    }
}
