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
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime;
import systems.zlink.framework.runtime.configuration.ZLinkDispatchOptionsRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.service.ZLinkBoundSessionPushCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;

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
    private static final ZLinkBoundSessionPushCodec.Header COMMAND =
            new ZLinkBoundSessionPushCodec.Header(
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            new ZLinkBackendActorRef(TARGET, "actor-a", 3),
                            TARGET_GENERATION,
                            29,
                            31),
                    37,
                    CHANNEL);
    private static final ZLinkServiceM6AWireCodec.ApplicationPayload PAYLOAD = payload();

    @Test
    void rawCommand36RequiresExactlyOneSessionOwner() {
        AtomicInteger accepted = new AtomicInteger();
        var routes = new Routes();
        assertFalse(routes.dispatch(null));
        assertEquals(0, accepted.get());

        routes.publish("first", 37, accepted, SubmitResult.OK);
        assertTrue(routes.dispatch(null));
        assertEquals(1, accepted.get());

        routes.publish("second", 37, accepted, SubmitResult.OK);
        assertFalse(routes.dispatch(null));
        assertEquals(1, accepted.get(), "an ambiguous command 36 must not enter either owner FIFO");
    }

    @Test
    void staleCommand36IsTracedOnceAndCurrentCommand36IsAdmitted() {
        AtomicInteger accepted = new AtomicInteger();
        ZLinkMessageFlowTracer flow = flow();
        var routes = new Routes();
        try {
            routes.publish("stale", 36, accepted, SubmitResult.OK);
            assertFalse(routes.dispatch(flow));
            assertEquals(0, accepted.get());
            assertEquals(1, flow.tracedCount(), "a push refused as not current is traced");

            routes.publish("current", 37, accepted, SubmitResult.OK);
            assertTrue(routes.dispatch(flow));
            assertEquals(1, accepted.get());
            assertEquals(1, flow.tracedCount(), "an admitted push adds no rejection trace");
        } finally {
            flow.telemetryHost().close();
        }
    }

    @Test
    void rejectedCommand36IsTracedOnceAtErrorsWithOnlyTheMatchedSessionId() throws Exception {
        AtomicInteger accepted = new AtomicInteger();
        ZLinkMessageFlowTracer flow = flow();
        var lines = new LinkedBlockingQueue<String>();
        var logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        Handler observer =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (record.getMessage().contains("actor=actor-a")) {
                            lines.add(record.getMessage());
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(observer);
        try {
            var routes = new Routes();
            routes.publish("stale", 36, accepted, SubmitResult.OK);
            assertFalse(routes.dispatch(flow));
            assertEquals(0, accepted.get(), "a stale binding must not reach the backend");
            assertEquals(1, flow.tracedCount(), "a push refused as not current is traced");

            routes.publish("session", 37, accepted, SubmitResult.NOT_CONNECTED);
            assertFalse(routes.dispatch(flow));
            assertEquals(2, flow.tracedCount(), "a physical rejection adds one trace");

            routes.publish("current", 38, accepted, SubmitResult.OK);
            assertTrue(routes.dispatch(
                    new ZLinkBoundSessionPushCodec.Header(COMMAND.actor(), 38, CHANNEL), flow));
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
            flow.telemetryHost().close();
        }
    }

    @Test
    void command36PreservesBackendShutdownAndUnreliableCapabilityResults() {
        for (SubmitResult result : List.of(SubmitResult.TERMINATED, SubmitResult.NOT_SUPPORTED)) {
            AtomicInteger submitted = new AtomicInteger();
            var routes = new Routes();
            routes.publish("session", 37, submitted, result);

            var failure = assertThrows(CompletionException.class, () -> routes.dispatch(null));
            assertEquals(result, ((ZlinkSubmitException) failure.getCause()).getResult());
            assertEquals(1, submitted.get());
        }
    }

    private static ZLinkServiceM6AWireCodec.ApplicationPayload payload() {
        try (var part = Message.from("callback")) {
            return ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(List.of(part));
        }
    }

    private static ZLinkMessageFlowTracer flow() {
        ZLinkDispatchOptionsRegistration options = new ZLinkDispatchOptionsRegistration();
        options.messageFlow(ZLinkMessageFlowLogMode.ERRORS);
        return new ZLinkMessageFlowTracer(
                options, ZLinkHandlerActivator.reflection(), Runnable::run);
    }

    private static final class Routes {
        private final ZLinkStateLane lane = new ZLinkStateLane();
        private final ZLinkStreamBindingIndex index = new ZLinkStreamBindingIndex(lane);

        boolean dispatch(ZLinkMessageFlowTracer flow) {
            return dispatch(COMMAND, flow);
        }

        boolean dispatch(
                ZLinkBoundSessionPushCodec.Header command, ZLinkMessageFlowTracer flow) {
            return lane.runNowOrQueue(() -> index.submitOnLane(command, PAYLOAD, flow, TARGET))
                    .thenCompose(terminal -> terminal)
                    .toCompletableFuture()
                    .join();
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
            var owner = new ZLinkSessionActorsRuntime(stream, sessionRid, null, null);
            index.forSession(owner, () -> true, stream, sessionRid)
                    .publish("actor-a", 3, generation, 1, UDP_GENERATION)
                    .toCompletableFuture()
                    .join();
        }
    }
}
