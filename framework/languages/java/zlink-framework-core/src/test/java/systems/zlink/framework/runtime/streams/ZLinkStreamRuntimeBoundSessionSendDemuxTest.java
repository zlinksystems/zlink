package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.runtime.configuration.ZLinkDispatchOptionsRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.service.ZLinkBoundSessionPushCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;

import java.util.List;
import java.util.concurrent.CompletableFuture;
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
    private static final ZLinkBoundSessionPushCodec.Header COMMAND =
            new ZLinkBoundSessionPushCodec.Header(
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            new ZLinkBackendActorRef(TARGET, "actor-a", 3),
                            TARGET_GENERATION,
                            29,
                            31),
                    37);
    private static final ZLinkServiceM6AWireCodec.ApplicationPayload PAYLOAD =
            new ZLinkServiceM6AWireCodec.ApplicationPayload(
                    "callback", "application/octet-stream", new byte[] {1});

    @Test
    void rawCommand36RequiresExactlyOneSessionOwner() {
        AtomicInteger accepted = new AtomicInteger();
        ZLinkStreamRuntime.BoundSessionSendOwner first = owner(true, accepted);
        ZLinkStreamRuntime.BoundSessionSendOwner second = owner(true, accepted);

        assertFalse(dispatch(List.of(), null));
        assertEquals(0, accepted.get());

        assertTrue(dispatch(List.of(first), null));
        assertEquals(1, accepted.get());

        assertFalse(dispatch(List.of(first, second), null));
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
            assertFalse(dispatch(List.of(owner(false, accepted)), flow));
            assertFalse(dispatch(List.of(owner(true, false, accepted)), flow));
            assertTrue(dispatch(List.of(owner(true, accepted)), flow));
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

    private static boolean dispatch(
            List<? extends ZLinkStreamRuntime.BoundSessionSendOwner> owners,
            ZLinkMessageFlowTracer flow) {
        return ZLinkStreamRuntime.dispatchBoundSessionSend(owners, flow, TARGET, COMMAND, PAYLOAD)
                .toCompletableFuture()
                .join();
    }

    private static ZLinkMessageFlowTracer flow() {
        ZLinkDispatchOptionsRegistration options = new ZLinkDispatchOptionsRegistration();
        options.messageFlow(ZLinkMessageFlowLogMode.ERRORS);
        return new ZLinkMessageFlowTracer(
                options, ZLinkHandlerActivator.reflection(), Runnable::run);
    }

    private static ZLinkStreamRuntime.BoundSessionSendOwner owner(
            boolean current, AtomicInteger accepted) {
        return owner(current, true, accepted);
    }

    private static ZLinkStreamRuntime.BoundSessionSendOwner owner(
            boolean current, boolean result, AtomicInteger accepted) {
        return new ZLinkStreamRuntime.BoundSessionSendOwner() {
            @Override
            public RoutingId sessionRid() {
                return RoutingId.from("session");
            }

            @Override
            public boolean matches(ZLinkBoundSessionPushCodec.Header command) {
                return current;
            }

            @Override
            public CompletionStage<Boolean> acceptAsync(
                    ZLinkBoundSessionPushCodec.Header command,
                    ZLinkServiceM6AWireCodec.ApplicationPayload payload) {
                accepted.incrementAndGet();
                return CompletableFuture.completedFuture(result);
            }
        };
    }
}
