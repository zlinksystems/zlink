/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.RequestSubmission;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.perf.PerfSocketPollSet;
import systems.zlink.perf.PerfUtil;

class PerfMultiSocketReqRepReplyProgressTest {
    @Test
    void backpressuredReplyDoesNotStopAnotherRouteButFailsDrainWhenStillBlocked() throws Exception {
        String endpoint = "inproc://reqrep-reply-progress";
        RoutingId blockedRoute = RoutingId.from("blocked");
        try (var context = Zlink.createContext();
             var server = context.createRouterSocket();
             var blocked = context.createDealerSocket();
             var writable = context.createDealerSocket()) {
            server.options().mandatory(true);
            server.options().sendHwm(65_536);
            server.options().recvHwm(4 * 1024 * 1024);
            server.options().sendTimeout(Duration.ZERO);
            blocked.options().recvHwm(1);
            blocked.options().sendHwm(4 * 1024 * 1024);
            blocked.setRoutingId(blockedRoute);
            writable.options().recvHwm(4 * 1024 * 1024);
            writable.options().sendHwm(4 * 1024 * 1024);
            writable.setRoutingId(RoutingId.from("writable"));
            server.bind(endpoint);
            blocked.connect(endpoint);
            writable.connect(endpoint);

            try (var blockedPoller = completionPoller(blocked);
                 var writablePoller = completionPoller(writable)) {
                request(blocked);
                try (var ballast = Message.allocate(65_536)) {
                    server.send(blockedRoute).message(ballast).submit_sync();
                }
                RequestSubmission writableReply = request(writable);
                AtomicBoolean stop = new AtomicBoolean();
                try (var executor = Executors.newSingleThreadExecutor()) {
                    Future<?> serverLoop = executor.submit(
                        () -> PerfMultiSocketReqRep.runServerLoop(server, stop));
                    try {
                        awaitReply(writablePoller, writableReply, serverLoop);
                    } finally {
                        stop.set(true);
                    }
                    // The first peer never reads. STOP must not discard its queued reply.
                    long start = System.nanoTime();
                    var failure = assertThrows(ExecutionException.class,
                        () -> serverLoop.get(15, TimeUnit.SECONDS));
                    assertEquals("reqrep_server_drain_timeout", failure.getCause().getMessage());
                    assertTrue(System.nanoTime() - start >= TimeUnit.SECONDS.toNanos(9));
                }
            }
        }
    }

    private static PerfSocketPollSet completionPoller(DealerSocket client) {
        return PerfSocketPollSet.fromSockets(List.of(client), PollEventFlags.POLLCOMPLETION);
    }

    private static RequestSubmission request(DealerSocket client) {
        try (var payload = PerfUtil.payloadTemplate(64);
             var tail = PerfUtil.measurementPartCount() == 2
                 ? PerfUtil.measurementTail() : null) {
            PerfUtil.writePayload(payload, payload.size(), (byte) PerfUtil.PHASE_ACTIVE,
                System.nanoTime());
            var request = client.request().message(payload);
            if (tail != null) {
                request.message(tail);
            }
            var submission = request.timeout(Duration.ofSeconds(5)).submit();
            assertEquals(SubmitResult.OK, submission.result());
            return submission;
        }
    }

    private static void awaitReply(PerfSocketPollSet poller, RequestSubmission submission,
                                   Future<?> serverLoop) throws Exception {
        var reply = submission.reply().toCompletableFuture();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!reply.isDone() && !serverLoop.isDone() && System.nanoTime() < deadline) {
            poller.poll(50);
        }
        if (serverLoop.isDone()) {
            serverLoop.get();
        }
        var parts = reply.get(0, TimeUnit.MILLISECONDS);
        try {
            assertEquals(64, parts.getFirst().size());
        } finally {
            Message.closeAll(parts);
        }
    }
}
