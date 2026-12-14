package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime;
import systems.zlink.framework.runtime.configuration.ZLinkDispatchOptionsRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkStreamRuntimeBoundSessionSendDemuxTest {
    private static final RoutingId TARGET = RoutingId.from("target-node");
    private static final long TARGET_GENERATION = 17;
    private static final ZLinkServiceM6BWireCodec.BoundSessionSend COMMAND =
            new ZLinkServiceM6BWireCodec.BoundSessionSend(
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

        publish(index, "first", 37, accepted);
        assertTrue(dispatch(index, null));
        assertEquals(1, accepted.get());

        publish(index, "second", 37, accepted);
        assertFalse(dispatch(index, null));
        assertEquals(1, accepted.get(), "an ambiguous command 36 must not enter either owner FIFO");
    }

    @Test
    void rejectedCommand36IsTracedAndAdmittedOneIsNot() {
        AtomicInteger accepted = new AtomicInteger();
        ZLinkMessageFlowTracer flow = flow();
        var index = new ZLinkStreamBindingIndex(new ZLinkStateLane());

        publish(index, "stale", 36, accepted);
        assertFalse(dispatch(index, flow));
        assertEquals(1, flow.tracedCount(), "a push refused as not current is traced");

        publish(index, "current", 37, accepted);
        assertTrue(dispatch(index, flow));
        assertEquals(1, flow.tracedCount(), "an admitted push adds no rejection trace");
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
        var owner = new ZLinkSessionActorsRuntime(stream, sessionRid, null, null);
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
        options.messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        return new ZLinkMessageFlowTracer(
                options, ZLinkHandlerActivator.reflection(), Runnable::run);
    }

    private static void publish(
            ZLinkStreamBindingIndex index,
            String session,
            long generation,
            AtomicInteger accepted) {
        RoutingId sessionRid = RoutingId.from(session);
        var stream =
                new ZLinkStreamRuntimeIngressTest.FakeStream() {
                    @Override
                    public CompletionStage<Void> sendBoundSessionPushAsync(
                            RoutingId peer, int actorSlot, List<Message> parts) {
                        accepted.incrementAndGet();
                        return CompletableFuture.completedFuture(null);
                    }
                };
        var owner = new ZLinkSessionActorsRuntime(stream, sessionRid, null, null);
        index.forSession(owner, () -> true, stream, sessionRid)
                .publish("actor-a", 3, generation, 1, 0)
                .toCompletableFuture()
                .join();
    }
}
