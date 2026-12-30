package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;

import zlink.framework.service.v1.ServiceWireV1;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkStreamRuntimeBoundSessionSendDemuxTest {
    private static final RoutingId TARGET = RoutingId.from("target-node");
    private static final long TARGET_GENERATION = 17;
    private static final int CHANNEL = 4;
    private static final int UDP_GENERATION = 7;
    private static final ZLinkServiceM6BWireCodec.BoundSessionSend COMMAND =
            new ZLinkServiceM6BWireCodec.BoundSessionSend(
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            new ZLinkBackendActorRef(TARGET, "actor-a", 3),
                            TARGET_GENERATION,
                            29,
                            31),
                    37,
                    CHANNEL);
    private static final ZLinkServiceM6AWireCodec.ApplicationPayload PAYLOAD = payload();

    @Test
    void pendingBindDefersOnlyItsOwnSealAndMatchingAbortRemovesItWithoutInstalling() {
        for (boolean abort : List.of(false, true)) {
            var lane = new ZLinkStateLane();
            var index = new ZLinkStreamBindingIndex(lane);
            var session = RoutingId.from("incoming");
            var stream = new ZLinkStreamRuntimeIngressTest.FakeStream();
            var owner = new ZLinkSessionActorsRuntime(stream, session, null, null, ignored -> {});
            var routes = index.forSession(owner, () -> true, stream, session);
            var attempt = routes.attempt();
            attempt.prepare(COMMAND.actor().actor(), 37).toCompletableFuture().join();
            var command =
                    new ZLinkServiceM6BWireCodec.SessionRelocationSeal(
                            new ZLinkServiceM6BWireCodec.RelocationIdentity(3, 5),
                            new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                                    "source", 3, TARGET, TARGET_GENERATION, "v9"),
                            ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                            COMMAND.actor(),
                            new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                                    RoutingId.from("owner"), 7, "owner", 3, session, 37),
                            RoutingId.from("destination"),
                            11);
            var installed = new AtomicInteger();
            var sealed =
                    ZLinkServiceM6BWireCodec.SessionRelocationSealed.replyTo(
                            command, ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_SEALED);
            var waiting =
                    lane.runNowOrQueue(
                                    () ->
                                            index.deferSeal(
                                                    command,
                                                    () -> {
                                                        installed.incrementAndGet();
                                                        return CompletableFuture.completedFuture(
                                                                sealed);
                                                    }))
                            .toCompletableFuture()
                            .join()
                            .toCompletableFuture();
            assertFalse(waiting.isDone());
            routes.publish("independent", 2, 38, 3, 9).toCompletableFuture().join();
            assertEquals(owner, index.currentOwner("independent"));
            assertFalse(waiting.isDone());
            if (abort) {
                var cancel =
                        new ZLinkServiceM6BWireCodec.SessionRelocationRoute(
                                command.relocation(),
                                command.coordinator(),
                                ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                                new ZLinkServiceM6BWireCodec.ActorIdentity("actor-a", 3),
                                command.session(),
                                ZLinkServiceM6BWireCodec.SessionRelocationRouteAction.ABORT,
                                0,
                                29,
                                null,
                                0,
                                0);
                assertTrue(
                        lane.runNowOrQueue(() -> index.withdrawSeal(cancel))
                                .toCompletableFuture()
                                .join());
                assertTrue(waiting.isDone());
            }
            attempt.publish("actor-a", 3, 37, 1, 17).toCompletableFuture().join();
            if (abort) {
                assertEquals(null, waiting.join());
                assertEquals(0, installed.get());
            } else {
                assertTrue(waiting.join().echoes(command));
                assertEquals(1, installed.get());
            }
        }
    }

    @Test
    void rawCommand36RequiresExactlyOneSessionOwner() {
        AtomicInteger accepted = new AtomicInteger();
        try (var routes = new Routes()) {
            assertFalse(routes.dispatch());
            assertEquals(0, accepted.get());

            routes.publish("first", 37, accepted, SubmitResult.OK);
            assertTrue(routes.dispatch());
            assertEquals(1, accepted.get());

            routes.publish("second", 37, accepted, SubmitResult.OK);
            assertFalse(routes.dispatch());
            assertEquals(
                    1, accepted.get(), "an ambiguous command 36 must not enter either owner FIFO");
        }
    }

    @Test
    void staleCommand36IsTracedOnceAndCurrentCommand36IsAdmitted() {
        AtomicInteger accepted = new AtomicInteger();
        try (var routes = new Routes()) {
            var flow = routes.fixture.flow;
            routes.publish("stale", 36, accepted, SubmitResult.OK);
            assertFalse(routes.dispatch());
            assertEquals(0, accepted.get());
            assertEquals(1, flow.tracedCount(), "a push refused as not current is traced");

            routes.publish("current", 37, accepted, SubmitResult.OK);
            assertTrue(routes.dispatch());
            assertEquals(1, accepted.get());
            assertEquals(1, flow.tracedCount(), "an admitted push adds no rejection trace");
        }
    }

    @Test
    void udpCommand36UsesTheCurrentOwnersSlotAndUdpGeneration() {
        var index = new ZLinkStreamBindingIndex(new ZLinkStateLane());
        var deliveries = new java.util.ArrayList<List<Integer>>();
        RoutingId sessionRid = RoutingId.from("udp-session");
        var stream =
                new ZLinkStreamRuntimeIngressTest.FakeStream() {
                    @Override
                    public CompletionStage<Void> sendBoundSessionPushAsync(
                            RoutingId peer,
                            int actorSlot,
                            List<Message> parts,
                            int channel,
                            int udpGeneration) {
                        assertEquals(sessionRid, peer);
                        assertEquals(1, parts.size());
                        deliveries.add(List.of(actorSlot, channel, udpGeneration));
                        return CompletableFuture.completedFuture(null);
                    }
                };
        var owner = new ZLinkSessionActorsRuntime(stream, sessionRid, null, null, ignored -> {});
        var routes = index.forSession(owner, () -> true, stream, sessionRid);
        routes.publish("actor-a", 3, 37, 1, 17).toCompletableFuture().join();
        assertTrue(
                index.submit(
                                new ZLinkServiceM6BWireCodec.BoundSessionSend(
                                        COMMAND.actor(), 37, 0),
                                PAYLOAD)
                        .toCompletableFuture()
                        .join());

        routes.publish("actor-a", 3, 38, 2, 23).toCompletableFuture().join();
        assertFalse(
                index.submit(
                                new ZLinkServiceM6BWireCodec.BoundSessionSend(
                                        COMMAND.actor(), 37, 255),
                                PAYLOAD)
                        .toCompletableFuture()
                        .join());
        assertTrue(
                index.submit(
                                new ZLinkServiceM6BWireCodec.BoundSessionSend(
                                        COMMAND.actor(), 38, 255),
                                PAYLOAD)
                        .toCompletableFuture()
                        .join());

        assertEquals(List.of(List.of(1, 0, 17), List.of(2, 255, 23)), deliveries);
    }

    @Test
    void staleObjectGenerationIsTracedOnceWithoutPhysicalSubmission() {
        var accepted = new AtomicInteger();
        try (var routes = new Routes()) {
            routes.publish("session", 37, accepted, SubmitResult.OK);
            var current = COMMAND.actor();
            var stale =
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            new ZLinkBackendActorRef(
                                    TARGET, "actor-a", current.actor().generation() + 1),
                            current.targetNodeGeneration(),
                            current.authorityOwnerGeneration(),
                            current.ownerLeaseGeneration());
            assertFalse(
                    routes.dispatch(
                            new ZLinkServiceM6BWireCodec.BoundSessionSend(stale, 37, CHANNEL)));
            assertEquals(0, accepted.get());
            assertEquals(1, routes.fixture.flow.tracedCount());
            assertTrue(routes.dispatch());
            assertEquals(1, accepted.get());
            assertEquals(1, routes.fixture.flow.tracedCount());
        }
    }

    @Test
    void rejectedCommand36IsTracedOnceAtErrorsWithOnlyTheMatchedSessionId() throws Exception {
        AtomicInteger accepted = new AtomicInteger();
        var actorId = "actor-trace-identifiers";
        var lines = new LinkedBlockingQueue<String>();
        var logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        Handler observer =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (record.getMessage().contains("actor=" + actorId)) {
                            lines.add(record.getMessage());
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(observer);
        try (var routes = new Routes(actorId)) {
            var flow = routes.fixture.flow;
            routes.publish("stale", 36, accepted, SubmitResult.OK);
            assertFalse(routes.dispatch());
            assertEquals(0, accepted.get(), "a stale binding must not reach the backend");
            assertEquals(1, flow.tracedCount(), "a push refused as not current is traced");

            routes.publish("session", 37, accepted, SubmitResult.NOT_CONNECTED);
            assertFalse(routes.dispatch());
            assertEquals(2, flow.tracedCount(), "a physical rejection adds one trace");

            routes.publish("current", 38, accepted, SubmitResult.OK);
            assertTrue(
                    routes.dispatch(
                            new ZLinkServiceM6BWireCodec.BoundSessionSend(
                                    routes.command.actor(), 38, CHANNEL)));
            assertEquals(2, accepted.get());
            assertEquals(2, flow.tracedCount(), "an admitted push adds no rejection trace");

            String unmatched = lines.poll(5, TimeUnit.SECONDS);
            String matched = lines.poll(5, TimeUnit.SECONDS);
            assertNotNull(unmatched);
            assertNotNull(matched);
            assertFalse(unmatched.contains("session="));
            assertTrue(matched.contains("session=" + RoutingId.from("session").toHex()));
            assertFalse(unmatched.contains("packet="));
            assertFalse(matched.contains("packet="));
        } finally {
            logger.removeHandler(observer);
        }
    }

    @Test
    void command36PreservesBackendShutdownAndUnreliableCapabilityResults() {
        for (SubmitResult result : List.of(SubmitResult.TERMINATED, SubmitResult.NOT_SUPPORTED)) {
            AtomicInteger submitted = new AtomicInteger();
            try (var routes = new Routes()) {
                routes.publish("session", 37, submitted, result);

                var failure = assertThrows(CompletionException.class, routes::dispatch);
                assertEquals(result, ((ZlinkSubmitException) failure.getCause()).getResult());
                assertEquals(1, submitted.get());
            }
        }
    }

    private static ZLinkServiceM6AWireCodec.ApplicationPayload payload() {
        try (var part = Message.from("callback")) {
            return ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(List.of(part));
        }
    }

    private static final class Routes implements AutoCloseable {
        private final ZLinkStreamBoundPushTestFixture fixture =
                new ZLinkStreamBoundPushTestFixture();
        private final ZLinkServiceM6BWireCodec.BoundSessionSend command;

        Routes() {
            command = COMMAND;
        }

        Routes(String actorId) {
            var fence = COMMAND.actor();
            command =
                    new ZLinkServiceM6BWireCodec.BoundSessionSend(
                            new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                    new ZLinkBackendActorRef(
                                            TARGET, actorId, fence.actor().generation()),
                                    fence.targetNodeGeneration(),
                                    fence.authorityOwnerGeneration(),
                                    fence.ownerLeaseGeneration()),
                            COMMAND.expectedBindingGeneration(),
                            CHANNEL);
        }

        boolean dispatch() {
            return dispatch(command);
        }

        boolean dispatch(ZLinkServiceM6BWireCodec.BoundSessionSend command) {
            return fixture.runtime
                    .handleBoundSessionSend(TARGET, TARGET_GENERATION, command, PAYLOAD, true)
                    .toCompletableFuture()
                    .join();
        }

        @Override
        public void close() {
            fixture.close();
        }

        void publish(String session, long generation, AtomicInteger accepted, SubmitResult result) {
            RoutingId sessionRid = RoutingId.from(session);
            var stream =
                    new ZLinkStreamRuntimeIngressTest.FakeStream() {
                        @Override
                        public CompletionStage<Void> sendBoundSessionPushAsync(
                                RoutingId peer,
                                int actorSlot,
                                List<Message> parts,
                                int channel,
                                int udpGeneration) {
                            assertEquals(sessionRid, peer);
                            assertEquals(1, actorSlot);
                            assertEquals(CHANNEL, channel);
                            assertEquals(UDP_GENERATION, udpGeneration);
                            accepted.incrementAndGet();
                            return result == SubmitResult.OK
                                    ? CompletableFuture.completedFuture(null)
                                    : CompletableFuture.failedFuture(
                                            new ZlinkSubmitException(result));
                        }
                    };
            var owner =
                    new ZLinkSessionActorsRuntime(stream, sessionRid, null, null, ignored -> {});
            fixture.index
                    .forSession(owner, () -> true, stream, sessionRid)
                    .publish(command.actor().actor().actorId(), 3, generation, 1, UDP_GENERATION)
                    .toCompletableFuture()
                    .join();
        }
    }
}
