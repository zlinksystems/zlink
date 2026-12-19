package systems.zlink.framework.perf.servers.channel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.channels.ZLinkRequestCall;
import systems.zlink.framework.channels.ZLinkRequestStage;
import systems.zlink.framework.channels.ZLinkRouteClient;
import systems.zlink.framework.channels.ZLinkSendCall;
import systems.zlink.framework.monitoring.ZLinkClientServerRole;
import systems.zlink.framework.monitoring.ZLinkClientServerRuntime;
import systems.zlink.framework.monitoring.ZLinkClientServerStatus;
import systems.zlink.framework.monitoring.ZLinkObservedStatus;
import systems.zlink.framework.monitoring.ZLinkTopologyState;
import systems.zlink.framework.perf.DecimalText;
import systems.zlink.framework.perf.Measurement;
import systems.zlink.framework.perf.ObjectsReadiness;
import systems.zlink.framework.perf.PerfClock;
import systems.zlink.framework.perf.PerfEchoReply;
import systems.zlink.framework.perf.PerfEchoRequest;
import systems.zlink.framework.perf.PerfSnapshot;
import systems.zlink.framework.perf.PerfTriggerRequest;
import systems.zlink.framework.perf.ResetRequest;
import systems.zlink.framework.perf.RoleConfig;
import systems.zlink.framework.spots.ZLinkSpotRequestCall;
import systems.zlink.framework.spots.ZLinkSpotSendCall;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

final class ChannelEchoOnlyScenarioTest {
    private static final String CHANNEL = "ch";

    @Test
    void comparisonOutOfOrderRepliesValidateCapturedIdentity() throws Exception {
        Measurement measurement = new Measurement(comparisonConfig(0.5), true);
        FakeRouteClient client = new FakeRouteClient();
        ChannelEchoOnlyScenario scenario = createScenario(measurement, client);
        scenario.prepare().toCompletableFuture().get(5, TimeUnit.SECONDS);

        CompletableFuture<Void> firstAdmitted = new CompletableFuture<>();
        CompletableFuture<Void> secondAdmitted = new CompletableFuture<>();
        CompletableFuture<PerfEchoReply> firstReply = new CompletableFuture<>();
        CompletableFuture<PerfEchoReply> secondReply = new CompletableFuture<>();
        CountDownLatch firstIssued = new CountDownLatch(1);
        CountDownLatch secondIssued = new CountDownLatch(1);
        client.onSubmit =
                (callIndex, snapshot) -> {
                    if (callIndex == 1) {
                        firstIssued.countDown();
                        return new TestRequestStage<>(firstAdmitted, firstReply);
                    }
                    secondIssued.countDown();
                    return new TestRequestStage<>(secondAdmitted, secondReply);
                };

        assertTrue(
                measurement
                        .start(trigger(measurement, "warmup", "0"), scenario::run)
                        .accepted());
        try {
            assertTrue(firstIssued.await(2, TimeUnit.SECONDS), "first request was not issued");
            firstAdmitted.complete(null);
            assertTrue(
                    secondIssued.await(200, TimeUnit.MILLISECONDS),
                    "comparison stream waited for reply before issuing second request");
            CapturedRequest first = client.captured.get(1);
            CapturedRequest second = client.captured.get(2);
            // Complete out of order after the reused DTO has already moved to the second sequence.
            secondReply.complete(replyFor(second, second.sequence, second.correlationId));
            firstReply.complete(replyFor(first, first.sequence, first.correlationId));
        } finally {
            // Release after the window so that a failed assertion above is not followed by new requests.
            waitUntilPast(measurement.endTicks());
            firstAdmitted.complete(null);
            secondAdmitted.complete(null);
            if (client.captured.size() > 1) {
                CapturedRequest first = client.captured.get(1);
                firstReply.complete(replyFor(first, first.sequence, first.correlationId));
            }
            if (client.captured.size() > 2) {
                CapturedRequest second = client.captured.get(2);
                secondReply.complete(replyFor(second, second.sequence, second.correlationId));
            }
            measurement.phaseTask().get(5, TimeUnit.SECONDS);
        }

        PerfSnapshot snapshot = measurement.snapshot(null);
        assertFalse(measurement.hasErrors(), () -> "unexpected errors: " + measurement.errorEvidence());
        assertEquals("2", snapshot.metrics.get("messages.completed"));
        assertEquals("0", snapshot.metrics.get("messages.failed"));
    }

    @Test
    void comparisonWrongSequenceReplyCountsAsFailure() throws Exception {
        Measurement measurement = new Measurement(comparisonConfig(0.5), true);
        FakeRouteClient client = new FakeRouteClient();
        ChannelEchoOnlyScenario scenario = createScenario(measurement, client);
        scenario.prepare().toCompletableFuture().get(5, TimeUnit.SECONDS);

        CompletableFuture<Void> admitted = new CompletableFuture<>();
        CompletableFuture<PerfEchoReply> reply = new CompletableFuture<>();
        CountDownLatch issued = new CountDownLatch(1);
        client.onSubmit =
                (callIndex, snapshot) -> {
                    issued.countDown();
                    return new TestRequestStage<>(admitted, reply);
                };

        assertTrue(
                measurement
                        .start(trigger(measurement, "warmup", "0"), scenario::run)
                        .accepted());
        try {
            assertTrue(issued.await(2, TimeUnit.SECONDS), "first request was not issued");
            CapturedRequest first = client.captured.get(1);
            reply.complete(replyFor(first, "999", first.correlationId));
            // The admission stays pending, so the stream issues nothing more in the window.
            waitUntilPast(measurement.endTicks());
        } finally {
            admitted.complete(null);
            if (!reply.isDone() && client.captured.size() > 1) {
                CapturedRequest first = client.captured.get(1);
                reply.complete(replyFor(first, "999", first.correlationId));
            }
            measurement.phaseTask().get(5, TimeUnit.SECONDS);
        }

        PerfSnapshot snapshot = measurement.snapshot(null);
        assertTrue(measurement.hasErrors(), "wrong-sequence reply was not counted as failure");
        assertEquals("1", snapshot.metrics.get("messages.failed"));
        assertEquals("0", snapshot.metrics.get("messages.completed"));
    }

    @Test
    void comparisonWarmupWaitsForRemainingRepliesBeforeReset() throws Exception {
        Measurement measurement = new Measurement(comparisonConfig(0.05), true);
        FakeRouteClient client = new FakeRouteClient();
        ChannelEchoOnlyScenario scenario = createScenario(measurement, client);
        scenario.prepare().toCompletableFuture().get(5, TimeUnit.SECONDS);

        CompletableFuture<Void> admitted = new CompletableFuture<>();
        CompletableFuture<PerfEchoReply> reply = new CompletableFuture<>();
        CountDownLatch issued = new CountDownLatch(1);
        client.onSubmit =
                (callIndex, snapshot) -> {
                    issued.countDown();
                    return new TestRequestStage<>(admitted, reply);
                };

        assertTrue(
                measurement
                        .start(trigger(measurement, "warmup", "0"), scenario::run)
                        .accepted());
        try {
            assertTrue(issued.await(2, TimeUnit.SECONDS), "warmup request was not issued");
            waitUntilPast(measurement.endTicks());
            assertFalse(
                    measurement.phaseTask().isDone(),
                    "warmup finished while an echo reply was still pending");
            assertFalse(
                    measurement
                            .reset(
                                    new ResetRequest(
                                            measurement.config().runId(),
                                            measurement.config().cellId(),
                                            "1"),
                                    null)
                            .ok(),
                    "reset succeeded while warmup reply was still pending");
        } finally {
            admitted.complete(null);
            if (client.captured.size() > 1) {
                CapturedRequest first = client.captured.get(1);
                reply.complete(replyFor(first, first.sequence, first.correlationId));
            }
            measurement.phaseTask().get(5, TimeUnit.SECONDS);
        }

        assertTrue(
                measurement
                        .reset(
                                new ResetRequest(
                                        measurement.config().runId(),
                                        measurement.config().cellId(),
                                        "1"),
                                null)
                        .ok());
    }

    private static void waitUntilPast(long endTicks) {
        while (true) {
            long remaining = endTicks - PerfClock.now();
            if (remaining <= 0) {
                return;
            }
            LockSupport.parkNanos(remaining);
        }
    }

    private static RoleConfig comparisonConfig(double seconds) {
        return new RoleConfig(
                "run",
                "stream-clientserver-comparison/1024/test",
                "a".repeat(64),
                "java",
                "channel",
                0,
                "stream-clientserver-comparison",
                "request",
                "ordinary",
                "clientserver",
                CHANNEL,
                null,
                Map.of(),
                "tcp://127.0.0.1:1",
                "",
                "",
                true,
                "None",
                true,
                null,
                List.of(),
                List.of(),
                null,
                null,
                null,
                "Immediate",
                new RoleConfig.Workload(
                        1024,
                        seconds,
                        seconds,
                        null,
                        1,
                        1,
                        null,
                        5000,
                        5000,
                        5000,
                        5000),
                null,
                Map.of());
    }

    private static PerfTriggerRequest trigger(Measurement measurement, String phase, String seq) {
        return new PerfTriggerRequest(
                measurement.config().runId(), measurement.config().cellId(), seq, phase);
    }

    private static ChannelEchoOnlyScenario createScenario(
            Measurement measurement, FakeRouteClient client) {
        ZLinkClientServerRuntime runtime =
                new ZLinkClientServerRuntime() {
                    @Override
                    public ZLinkClientServerStatus snapshot(String channelName) {
                        return new ZLinkClientServerStatus(
                                channelName,
                                ZLinkClientServerRole.CLIENT,
                                ZLinkTopologyState.READY,
                                true,
                                1,
                                List.of(),
                                1L,
                                Instant.EPOCH);
                    }

                    @Override
                    public Flow.Publisher<ZLinkObservedStatus<ZLinkClientServerStatus>> observe(
                            String channelName, int capacity) {
                        return subscriber -> {};
                    }

                    @Override
                    public boolean isReady(String channelName) {
                        return true;
                    }
                };
        return new ChannelEchoOnlyScenario(
                client,
                measurement,
                null,
                runtime,
                new ObjectsReadiness(false, "pending"));
    }

    private static PerfEchoReply replyFor(
            CapturedRequest request, String sequence, String correlationId) {
        return new PerfEchoReply(
                request.runId,
                request.cellId,
                request.resetSeq,
                request.phase,
                request.clientId,
                sequence,
                correlationId,
                DecimalText.of(PerfClock.now()),
                PerfClock.DOMAIN,
                request.payload);
    }

    private record CapturedRequest(
            String runId,
            String cellId,
            String resetSeq,
            String phase,
            int clientId,
            String sequence,
            String correlationId,
            String payload) {
        static CapturedRequest from(PerfEchoRequest request) {
            return new CapturedRequest(
                    request.runId(),
                    request.cellId(),
                    request.resetSeq(),
                    request.phase(),
                    request.clientId(),
                    request.sequence(),
                    request.correlationId(),
                    request.payload());
        }
    }

    @FunctionalInterface
    private interface SubmitHook {
        TestRequestStage<PerfEchoReply> submit(int callIndex, CapturedRequest snapshot);
    }

    private static final class TestRequestStage<T> extends CompletableFuture<T>
            implements ZLinkRequestStage<T> {
        private final CompletableFuture<Void> admitted;

        TestRequestStage(CompletableFuture<Void> admitted, CompletableFuture<T> reply) {
            this.admitted = admitted;
            reply.whenComplete(
                    (value, error) -> {
                        if (error == null) complete(value);
                        else completeExceptionally(error);
                    });
        }

        @Override
        public CompletionStage<Void> admitted() {
            return admitted;
        }
    }

    private static final class FakeRouteClient implements ZLinkRouteClient {
        final List<CapturedRequest> captured = new CopyOnWriteArrayList<>();
        volatile SubmitHook onSubmit;

        @Override
        public ZLinkSendCall sendToChannel(String channelName, Object message) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkRequestCall requestToChannel(String channelName, Object request) {
            // Mirror ZLinkChannelCalls: snapshot the mutable DTO before submit returns.
            CapturedRequest snapshot = CapturedRequest.from((PerfEchoRequest) request);
            int index = captured.size();
            captured.add(snapshot);
            return new ZLinkRequestCall() {
                @Override
                public ZLinkRequestCall timeout(Duration timeout) {
                    return this;
                }

                @Override
                @SuppressWarnings("unchecked")
                public <TReply> ZLinkRequestStage<TReply> submit(Class<TReply> replyType) {
                    if (index == 0) {
                        return (ZLinkRequestStage<TReply>)
                                new TestRequestStage<>(
                                        CompletableFuture.completedFuture(null),
                                        CompletableFuture.completedFuture(
                                                replyFor(
                                                        snapshot,
                                                        snapshot.sequence,
                                                        snapshot.correlationId)));
                    }
                    return (ZLinkRequestStage<TReply>) onSubmit.submit(index, snapshot);
                }

                @Override
                public <TReply> CompletionStage<TReply> yield(Class<TReply> replyType) {
                    throw new UnsupportedOperationException();
                }
            };
        }

        @Override
        public ZLinkSendCall sendToNode(String meshName, RoutingId target, Object message) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkSpotSendCall sendToSpot(String spotId, Object message) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkRequestCall requestToNode(String meshName, RoutingId target, Object request) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkSpotRequestCall requestToSpot(String spotId, Object request) {
            throw new UnsupportedOperationException();
        }
    }
}
