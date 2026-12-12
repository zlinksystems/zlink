package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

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
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkStreamRuntimeBoundSessionSendDemuxTest {
    private static final RoutingId TARGET = RoutingId.from("target-node");
    private static final long TARGET_GENERATION = 17;
    private static final ZLinkBoundSessionPushCodec.Header COMMAND =
            new ZLinkBoundSessionPushCodec.Header(
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            new ZLinkBackendActorRef(TARGET, "actor-a", 3),
                            TARGET_GENERATION,
                            29,
                            31),
                    37);
    private static final ZLinkServiceM6AWireCodec.ApplicationPayload PAYLOAD = payload();

    @Test
    void rawCommand36RequiresExactlyOneSessionOwner() {
        AtomicInteger accepted = new AtomicInteger();
        var index = new ZLinkStreamBindingIndex(new ZLinkStateLane());

        assertFalse(dispatch(index, null));
        assertEquals(0, accepted.get());

        publish(index, "first", 37, accepted, new AtomicBoolean());
        assertTrue(dispatch(index, null));
        assertEquals(1, accepted.get());

        publish(index, "second", 37, accepted, new AtomicBoolean());
        assertFalse(dispatch(index, null));
        assertEquals(1, accepted.get(), "an ambiguous command 36 must not enter either owner FIFO");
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
            var index = new ZLinkStreamBindingIndex(new ZLinkStateLane());
            publish(index, "stale", 36, accepted, new AtomicBoolean());
            assertFalse(dispatch(index, flow));
            var refuse = new AtomicBoolean(true);
            publish(index, "session", 37, accepted, refuse);
            assertFalse(dispatch(index, flow));
            refuse.set(false);
            assertTrue(dispatch(index, flow));
            assertEquals(2, flow.tracedCount());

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

    @ParameterizedTest
    @ValueSource(ints = {0, 255})
    void indexedRelayPreservesChannelAndUsesTheCurrentPhysicalBinding(int channel) {
        var index = new ZLinkStreamBindingIndex(new ZLinkStateLane());
        var reliable = new AtomicInteger();
        var actual = new CompletableFuture<List<Integer>>();
        var sessionRid = RoutingId.from("current");
        var stream =
                new ZLinkStreamRuntimeIngressTest.FakeStream() {
                    @Override
                    public CompletionStage<Void> sendBoundSessionPushAsync(
                            RoutingId peer, int slot, List<Message> parts) {
                        reliable.incrementAndGet();
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public CompletionStage<Void> sendBoundSessionPushAsync(
                            RoutingId peer,
                            int slot,
                            List<Message> parts,
                            int channel,
                            int generation) {
                        assertEquals(sessionRid, peer);
                        actual.complete(List.of(slot, channel, generation));
                        return CompletableFuture.completedFuture(null);
                    }
                };
        var owner = new ZLinkSessionActorsRuntime(stream, sessionRid, null, null);
        index.forSession(owner, () -> true, stream, sessionRid)
                .publish("actor-a", 3, 37, 9, 7)
                .toCompletableFuture()
                .join();
        var command = new ZLinkBoundSessionPushCodec.Header(COMMAND.actor(), 37, channel);

        assertTrue(
                ZLinkStreamRuntime.dispatchBoundSessionSend(index, null, TARGET, command, PAYLOAD)
                        .toCompletableFuture()
                        .join());
        assertEquals(0, reliable.get(), "an unreliable relay must not reach reliable STREAM");
        assertEquals(List.of(9, channel, 7), actual.join());
    }

    private static boolean dispatch(ZLinkStreamBindingIndex index, ZLinkMessageFlowTracer flow) {
        return ZLinkStreamRuntime.dispatchBoundSessionSend(index, flow, TARGET, COMMAND, PAYLOAD)
                .toCompletableFuture()
                .join();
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

    private static void publish(
            ZLinkStreamBindingIndex index,
            String session,
            long generation,
            AtomicInteger accepted,
            AtomicBoolean refuse) {
        RoutingId sessionRid = RoutingId.from(session);
        var stream =
                new ZLinkStreamRuntimeIngressTest.FakeStream() {
                    @Override
                    public CompletionStage<Void> sendBoundSessionPushAsync(
                            RoutingId peer, int actorSlot, List<Message> parts) {
                        if (refuse.get()) {
                            return CompletableFuture.failedFuture(
                                    new ZlinkSubmitException(SubmitResult.NOT_FOUND));
                        }
                        accepted.incrementAndGet();
                        return CompletableFuture.completedFuture(null);
                    }
                };
        var owner = new ZLinkSessionActorsRuntime(stream, sessionRid, null, null);
        index.forSession(owner, () -> true, stream, sessionRid)
                .publish("actor-a", 3, generation, 1, 1)
                .toCompletableFuture()
                .join();
    }
}
