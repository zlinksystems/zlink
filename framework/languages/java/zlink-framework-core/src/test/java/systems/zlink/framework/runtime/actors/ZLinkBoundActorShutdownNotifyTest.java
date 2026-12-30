package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket;
import systems.zlink.framework.runtime.internal.execution.ZLinkShutdownDrainSignal;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;

final class ZLinkBoundActorShutdownNotifyTest {
    @Test
    void shutdownDisconnectWaitsForNotificationAcceptanceAndReleasesSessionSlot() throws Exception {
        var events = new CopyOnWriteArrayList<String>();
        var drainSignal = new ZLinkShutdownDrainSignal();
        drainSignal.beginDrain();
        var disconnectReply = new CompletableFuture<List<Message>>();
        var slotRelease = CompletableFuture.<Void>completedFuture(null);
        var unboundListener = new AtomicBoolean();
        var stream = stream(events, disconnectReply, true, null, slotRelease);
        var actor = actor(stream, drainSignal, unboundListener);

        actor.notifyDisconnected(Duration.ofSeconds(30))
                .toCompletableFuture()
                .get(2, TimeUnit.SECONDS);

        assertEquals(List.of("disconnect:submit", "slot:release"), events);
        assertTrue(unboundListener.get());
        assertFalse(disconnectReply.isDone() && !disconnectReply.isCancelled());
        assertTrue(disconnectReply.isCancelled());
        assertFalse(slotRelease.isCancelled());
    }

    @Test
    void inFlightDisconnectNotificationEndsWhenShutdownBegins() throws Exception {
        var events = new CopyOnWriteArrayList<String>();
        var drainSignal = new ZLinkShutdownDrainSignal();
        var disconnectReply = new CompletableFuture<List<Message>>();
        var slotRelease = CompletableFuture.<Void>completedFuture(null);
        var unboundListener = new AtomicBoolean();
        var stream = stream(events, disconnectReply, true, null, slotRelease);
        var actor = actor(stream, drainSignal, unboundListener);

        CompletableFuture<Void> disconnect =
                actor.notifyDisconnected(Duration.ofSeconds(30)).toCompletableFuture();
        assertFalse(disconnect.isDone());
        assertEquals(List.of("disconnect:submit"), events);

        drainSignal.beginDrain();
        disconnect.get(2, TimeUnit.SECONDS);

        assertEquals(List.of("disconnect:submit", "slot:release"), events);
        assertTrue(unboundListener.get());
        assertTrue(disconnectReply.isCancelled());
        assertFalse(slotRelease.isCancelled());
    }

    @Test
    void inFlightDisconnectWaitsForTransportAcceptanceAfterShutdownBegins() throws Exception {
        var events = new CopyOnWriteArrayList<String>();
        var drainSignal = new ZLinkShutdownDrainSignal();
        var disconnectAccepted = new CompletableFuture<Void>();
        var disconnectReply = new CompletableFuture<List<Message>>();
        var slotRelease = CompletableFuture.<Void>completedFuture(null);
        var unboundListener = new AtomicBoolean();
        var stream = stream(events, disconnectReply, false, disconnectAccepted, slotRelease);
        var actor = actor(stream, drainSignal, unboundListener);

        CompletableFuture<Void> disconnect =
                actor.notifyDisconnected(Duration.ofSeconds(30)).toCompletableFuture();
        drainSignal.beginDrain();
        assertFalse(disconnect.isDone());
        assertEquals(List.of("disconnect:submit"), events);

        disconnectAccepted.complete(null);
        disconnect.get(2, TimeUnit.SECONDS);
        assertEquals(List.of("disconnect:submit", "slot:release"), events);
        assertTrue(unboundListener.get());
    }

    @Test
    void disconnectOutsideShutdownWaitsForReplyBeforeSessionSlotRelease() throws Exception {
        var events = new CopyOnWriteArrayList<String>();
        var drainSignal = new ZLinkShutdownDrainSignal();
        var disconnectReply = new CompletableFuture<List<Message>>();
        var slotRelease = new CompletableFuture<Void>();
        var unboundListener = new AtomicBoolean();
        var stream = stream(events, disconnectReply, true, null, slotRelease);
        var actor = actor(stream, drainSignal, unboundListener);

        CompletableFuture<Void> disconnect =
                actor.notifyDisconnected(Duration.ofSeconds(30)).toCompletableFuture();
        assertFalse(disconnect.isDone());
        assertEquals(List.of("disconnect:submit"), events);
        assertEquals(1, drainSignal.registeredCount());

        ZLinkStreamHeader responseHeader =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.RESPONSE,
                        ZLinkStreamCodec.RAW,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.of(1L),
                        "",
                        Map.of());
        disconnectReply.complete(
                List.of(Message.from(ZLinkStreamFrameCodec.encode(responseHeader, new byte[0]))));
        awaitEvent(events, "slot:release");
        assertFalse(disconnect.isDone());

        slotRelease.complete(null);
        disconnect.get(2, TimeUnit.SECONDS);
        assertTrue(unboundListener.get());
        assertEquals(0, drainSignal.registeredCount());
    }

    @Test
    void completedDisconnectUnregistersDrainListenerAndIsNotReinvokedOnLaterDrain()
            throws Exception {
        var drainSignal = new ZLinkShutdownDrainSignal();
        var events = new CopyOnWriteArrayList<String>();
        var disconnectReply = new CompletableFuture<List<Message>>();
        var slotRelease = new CompletableFuture<Void>();
        var unboundListener = new AtomicBoolean();
        var stream = stream(events, disconnectReply, true, null, slotRelease);
        var actor = actor(stream, drainSignal, unboundListener);

        var disconnect = actor.notifyDisconnected(Duration.ofSeconds(30)).toCompletableFuture();
        awaitEvent(events, "disconnect:submit");
        assertEquals(1, drainSignal.registeredCount());

        var responseHeader =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.RESPONSE,
                        ZLinkStreamCodec.RAW,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.of(1L),
                        "",
                        Map.of());
        disconnectReply.complete(
                List.of(Message.from(ZLinkStreamFrameCodec.encode(responseHeader, new byte[0]))));
        awaitEvent(events, "slot:release");
        slotRelease.complete(null);
        disconnect.get(2, TimeUnit.SECONDS);

        assertEquals(0, drainSignal.registeredCount());
        assertFalse(disconnectReply.isCancelled());
        assertFalse(slotRelease.isCancelled());

        var cancelCalls = new java.util.concurrent.atomic.AtomicInteger();
        var acceptedAfter = new CompletableFuture<Void>();
        var trackedReply =
                new CompletableFuture<List<Message>>() {
                    @Override
                    public boolean cancel(boolean mayInterruptIfRunning) {
                        cancelCalls.incrementAndGet();
                        return super.cancel(mayInterruptIfRunning);
                    }
                };
        var trackedResult =
                ZLinkBoundActor.awaitReplyOrAcceptOnDrain(trackedReply, acceptedAfter, drainSignal);
        assertEquals(1, drainSignal.registeredCount());
        trackedReply.complete(List.of());
        assertEquals(List.of(), trackedResult.get(2, TimeUnit.SECONDS));
        assertEquals(0, drainSignal.registeredCount());

        // Starting drain later must not touch completed past requests.
        acceptedAfter.complete(null);
        drainSignal.beginDrain();
        assertEquals(0, drainSignal.registeredCount());
        assertEquals(0, cancelCalls.get());
        assertFalse(trackedReply.isCancelled());
    }

    @Test
    void replyCompletionReleasesDrainListener() {
        var drainSignal = new ZLinkShutdownDrainSignal();
        var accepted = new CompletableFuture<Void>();
        var reply =
                new CompletableFuture<List<Message>>() {
                    int listenersAtRegistration;

                    @Override
                    public CompletableFuture<List<Message>> whenComplete(
                            BiConsumer<? super List<Message>, ? super Throwable> action) {
                        listenersAtRegistration = drainSignal.registeredCount();
                        return super.whenComplete(action);
                    }
                };
        var result = ZLinkBoundActor.awaitReplyOrAcceptOnDrain(reply, accepted, drainSignal);
        var countAtCompletion = result.thenApply(value -> drainSignal.registeredCount());

        reply.complete(List.of());

        assertEquals(1, reply.listenersAtRegistration);
        assertEquals(0, countAtCompletion.getNow(-1));
        assertEquals(List.of(), result.getNow(null));
    }

    @Test
    void drainAcceptanceReleasesListenerBeforeCompletion() {
        var drainSignal = new ZLinkShutdownDrainSignal();
        var accepted = new CompletableFuture<Void>();
        var reply = new CompletableFuture<List<Message>>();
        var result = ZLinkBoundActor.awaitReplyOrAcceptOnDrain(reply, accepted, drainSignal);
        var countAtCompletion = result.thenApply(value -> drainSignal.registeredCount());

        accepted.complete(null);
        assertFalse(result.isDone());
        drainSignal.beginDrain();

        assertEquals(0, countAtCompletion.getNow(-1));
        assertTrue(reply.isCancelled());
    }

    private static void awaitEvent(List<String> events, String expected) {
        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        while (System.nanoTime() < deadline) {
            if (events.contains(expected)) {
                return;
            }
            Thread.onSpinWait();
        }
        throw new AssertionError("missing event " + expected + " in " + events);
    }

    private static ZLinkBoundActor actor(
            ZLinkBackendStreamSocket stream,
            ZLinkShutdownDrainSignal drainSignal,
            AtomicBoolean unboundListener) {
        var actor =
                new ZLinkBoundActor(
                        stream,
                        RoutingId.from("session"),
                        new ZLinkBackendActorRef(RoutingId.from("actor-node-a"), "actor-1", 7),
                        "game",
                        Optional.empty(),
                        null,
                        new UnusedSerializer(),
                        0,
                        new ZLinkSessionDisconnected(RoutingId.from("session-owner-node"), 1L, 1),
                        new ZLinkSessionActorsRuntime.ActorSlot(1, 1),
                        null,
                        true,
                        ZLinkStreamCodec.RAW,
                        new ZLinkSessionRelayHeaders(),
                        null,
                        () -> true,
                        operation -> operation.apply(1),
                        ZLinkRelayMetadataPolicy.EMPTY);
        actor.setDrainSignal(drainSignal);
        actor.setUnbindListener(
                () -> {
                    unboundListener.set(true);
                    return CompletableFuture.completedFuture(null);
                });
        return actor;
    }

    private static ZLinkBackendStreamSocket stream(
            List<String> events,
            CompletableFuture<List<Message>> disconnectReply,
            boolean acceptDisconnectImmediately,
            CompletableFuture<Void> disconnectAcceptedSignal,
            CompletableFuture<Void> slotRelease) {
        return (ZLinkBackendStreamSocket)
                Proxy.newProxyInstance(
                        ZLinkBackendStreamSocket.class.getClassLoader(),
                        new Class<?>[] {ZLinkBackendStreamSocket.class},
                        (proxy, method, args) -> {
                            if ("requestExactActor".equals(method.getName())) {
                                events.add("disconnect:submit");
                                CompletableFuture<Void> admission = findAdmission(args);
                                if (admission != null) {
                                    if (acceptDisconnectImmediately) {
                                        admission.complete(null);
                                    } else if (disconnectAcceptedSignal != null) {
                                        disconnectAcceptedSignal.whenComplete(
                                                (ignored, failure) -> {
                                                    if (failure == null) {
                                                        admission.complete(null);
                                                    } else {
                                                        admission.completeExceptionally(failure);
                                                    }
                                                });
                                    }
                                }
                                return disconnectReply;
                            }
                            if ("releaseDisconnectedActor".equals(method.getName())) {
                                events.add("slot:release");
                                return slotRelease;
                            }
                            throw new UnsupportedOperationException(method.getName());
                        });
    }

    @SuppressWarnings("unchecked")
    private static CompletableFuture<Void> findAdmission(Object[] arguments) {
        return (CompletableFuture<Void>)
                Arrays.stream(arguments)
                        .filter(CompletableFuture.class::isInstance)
                        .findFirst()
                        .orElse(null);
    }

    private static final class UnusedSerializer implements ZLinkMessageSerializer {
        @Override
        public <T> ZLinkEncodedPayload serialize(T value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> T deserialize(ZLinkEncodedPayload payload, Class<T> type) {
            throw new UnsupportedOperationException();
        }
    }
}
