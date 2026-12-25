package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess;
import systems.zlink.framework.runtime.actors.ZLinkActorSpotRoutePackets;
import systems.zlink.framework.runtime.actors.ZLinkSessionDisconnected;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMutation;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/** The disconnect notification of an Actor that is being destroyed, or whose runtime closes. */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
final class ZLinkActorDisconnectDuringDestroyTest {
    private static final String ACTOR_ID = "disconnect-during-destroy";
    private static final String ACTOR_TYPE = "player";

    /**
     * A failed Closing CAS returns the Actor to its state before the destroy (Actor model §6.8), so
     * the disconnect that arrived during the CAS still belongs to it (Session-Actor binding §7),
     * also when the Session has stopped waiting for it.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void actorKeptByFailedClosingCasReceivesTheDisconnect(boolean sessionDeadlinePassed)
            throws Exception {
        try (var host = new Host()) {
            host.entry.release.complete(null);
            var destroying = host.destroy();
            await(host.closingReached);
            var disconnect = host.actors.notifyDisconnected(host.actor, identity());
            var observed = disconnect.toCompletableFuture();
            assertFalse(observed.isDone(), "the Closing CAS decides the notification");
            if (sessionDeadlinePassed) observed.completeExceptionally(new TimeoutException());

            host.failClosing(destroying);

            await(host.entry.entered);
            if (!sessionDeadlinePassed) await(observed);
            await(host.idle());
            assertEquals(1, host.entry.callbacks.get());
        }
    }

    @Test
    void endedActorReceivesNoDisconnectAndNoErrorIsReported() throws Exception {
        try (var host = new Host();
                var errors = new DispatchErrors()) {
            var running = host.actors.submitActorDispatch(ACTOR_ID, () -> host.turn);
            var destroying = host.destroy();
            await(host.closingReached);
            var held = host.receiveDisconnect();
            assertFalse(held.isDone(), "the Closing CAS decides the notification");

            host.closingResult.complete(null);
            assertTrue(await(destroying));
            var ended = ZLinkActorRuntimeTestAccess.awaitTeardown(host.actors, ACTOR_ID);
            // The rest of the destroy waits for the running turn, so the Actor is still registered.
            await(host.receiveDisconnect());
            host.turn.complete(null);
            await(running);
            await(held);
            await(ended);

            assertEquals(0, host.entry.callbacks.get());
            assertEquals(List.of(), errors.lines());
        }
    }

    @Test
    void heldDisconnectKeepsItsPlaceBetweenEarlierAndLaterMessages() throws Exception {
        try (var host = new Host()) {
            host.entry.release.complete(null);
            var order = new CopyOnWriteArrayList<String>();
            host.entry.entered.thenRun(() -> order.add("disconnect"));
            host.actors.submitActorDispatch(ACTOR_ID, () -> host.turn);
            var earlier = host.message(order, "earlier");
            var destroying = host.destroy();
            await(host.closingReached);
            var disconnect = host.actors.notifyDisconnected(host.actor, identity());

            host.failClosing(destroying);
            var later = host.message(order, "later");
            assertEquals(List.of(), order, "the running turn holds the whole queue");
            host.turn.complete(null);

            await(earlier);
            await(disconnect);
            await(later);
            assertEquals(List.of("earlier", "disconnect", "later"), order);
        }
    }

    /** The queue admits messages again before the callers of the destroy see its failure. */
    @Test
    void messageAdmittedBeforeTheDestroyFailureIsVisibleFollowsTheHeldDisconnect()
            throws Exception {
        var queue =
                new ZLinkSerialExecutionQueue(
                        Runnable::run, ZLinkExecutionLanePolicy.actorDelivery());
        var order = new CopyOnWriteArrayList<String>();
        var closing = new CompletableFuture<Void>();
        assertTrue(ZLinkSpotCloseCallAccess.sealActorDestroyAdmission(queue, closing));
        var disconnect =
                ZLinkSpotCloseCallAccess.enqueueActorDisconnect(
                        queue, () -> record(order, "disconnect"));

        ZLinkSpotCloseCallAccess.reopenActorDestroyAdmission(queue, closing);
        var message =
                ZLinkSpotCloseCallAccess.enqueueApplication(
                        queue, () -> record(order, "message"), null);
        closing.completeExceptionally(new IllegalStateException("Closing CAS failure"));

        await(disconnect);
        await(message);
        assertEquals(List.of("disconnect", "message"), order);
    }

    @Test
    void closingRuntimeReportsNoRefusedDisconnectButKeepsTheFailureOfAStartedOne()
            throws Exception {
        try (var host = new Host();
                var errors = new DispatchErrors()) {
            host.actors.submitActorDispatch(ACTOR_ID, () -> host.turn);
            var started = host.receiveDisconnect();

            var closed = host.actors.closeAsync();
            assertFalse(host.queue().steady(), "the closing runtime has sealed the Actor queue");
            await(host.receiveDisconnect());
            assertEquals(List.of(), errors.lines());

            host.turn.complete(null);
            await(host.entry.entered);
            host.entry.release.completeExceptionally(new IllegalStateException("callback failed"));
            await(started);
            await(closed);
            assertTrue(host.spots.actorSessions().localActor(ACTOR_ID).isEmpty());
            await(host.receiveDisconnect());
            await(host.receiveDisconnectRequest());
            try (var reply = await(host.reply)) {
                var frame = ZLinkStreamFrameCodec.tryDecode(reply.toByteArray()).orElseThrow();
                assertEquals(
                        ZLinkStreamMessageKind.RESPONSE,
                        ZLinkStreamHeaderCodec.decodeOrPlain(frame.header()).kind());
                assertEquals(0, frame.body().length);
            }
            await(host.actors.notifyDisconnected(host.actor, identity()));

            assertEquals(1, host.entry.callbacks.get());
            var reported = errors.lines();
            assertEquals(1, reported.size(), reported::toString);
            assertTrue(reported.getFirst().contains("callback failed"), reported::toString);
        }
    }

    private static CompletionStage<Void> record(List<String> order, String name) {
        order.add(name);
        return CompletableFuture.completedFuture(null);
    }

    private static ZLinkSessionDisconnected identity() {
        return new ZLinkSessionDisconnected(RoutingId.from("session-owner-node"), 1L, 7L);
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    /** One Host with one Actor in its Entry Spot; the Closing CAS waits for its result. */
    private static final class Host implements AutoCloseable {
        final CompletableFuture<Void> closingReached = new CompletableFuture<>();
        final CompletableFuture<Void> closingResult = new CompletableFuture<>();

        /** Ends the Actor turn of a test that holds one. */
        final CompletableFuture<Void> turn = new CompletableFuture<>();

        /** The reply to a disconnect that another node requested. */
        final CompletableFuture<Message> reply = new CompletableFuture<>();

        final ZLinkFrameworkRuntime runtime;
        final ZLinkSpotRuntime spots;
        final ZLinkActorRuntime actors;
        final ActorRef created;
        final ZLinkActor actor;
        final ZLinkBackendActorRef ref;
        final ZLinkActorDisconnectIngressTest.Entry entry;

        Host() throws Exception {
            var locations = new ZLinkInMemoryLocationStore();
            var repository = holdClosing(new ZLinkProviderLocationRepository(locations));
            var options = new DefaultZLinkFrameworkOptions();
            options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
            options.addLocationStore(locations);
            var objects =
                    options.addRouteMesh("mesh")
                            .listen("inproc://disconnect-during-destroy-" + UUID.randomUUID())
                            .objects()
                            .server();
            objects.addEntrySpot(ZLinkActorDisconnectIngressTest.Entry.class);
            objects.addActorFactory(
                    ACTOR_TYPE,
                    ZLinkActorDisconnectIngressTest.Player.class,
                    ZLinkActorDisconnectIngressTest.Factory.class,
                    factory -> factory.disableRelocation());
            runtime =
                    ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                            options,
                            ZLinkActorDisconnectIngressTest.captureActorReply(reply),
                            ZLinkHandlerActivator.reflection(),
                            null,
                            new ZLinkFrameworkRuntimeTestAccess.Construction()
                                    .locationStores(
                                            ZLinkRegisteredLocationStores.fromUnified(repository)));
            try {
                await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
                assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
                created =
                        assertInstanceOf(
                                        ZLinkActorCreateResult.Created.class,
                                        await(
                                                runtime.actorManager()
                                                        .create(ACTOR_ID, ACTOR_TYPE)
                                                        .submit()))
                                .actor();
                spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
                actors = spots.actorSessions().runtime();
                actor = spots.actorSessions().localActor(ACTOR_ID).orElseThrow();
                ref = actors.currentRef(actor);
                entry = (ZLinkActorDisconnectIngressTest.Entry) spots.localActorSpotSurface(actor);
            } catch (Exception | Error failure) {
                runtime.close();
                throw failure;
            }
        }

        CompletableFuture<Boolean> destroy() {
            return runtime.actorManager().destroy(created).toCompletableFuture();
        }

        /** Fails the held Closing CAS; the destroy fails with it and the Actor stays. */
        void failClosing(CompletableFuture<Boolean> destroying) {
            var closingFailure = new IllegalStateException("injected Actor Closing CAS failure");
            closingResult.completeExceptionally(closingFailure);
            var failure = assertThrows(CompletionException.class, destroying::join);
            assertSame(closingFailure, failure.getCause());
            assertSame(actor, spots.actorSessions().localActor(ACTOR_ID).orElseThrow());
        }

        CompletionStage<Void> message(List<String> order, String name) {
            return actors.submitActorDispatch(ACTOR_ID, () -> record(order, name));
        }

        /** Dispatches the packet that another node sends for the disconnect. */
        CompletableFuture<Void> receiveDisconnect() {
            return receiveDisconnect(Optional.empty());
        }

        CompletableFuture<Void> receiveDisconnectRequest() {
            return receiveDisconnect(Optional.of(42L));
        }

        private CompletableFuture<Void> receiveDisconnect(Optional<Long> request) {
            var header =
                    ZLinkStreamHeaderCodec.encode(
                            new ZLinkStreamHeader(
                                    request.isPresent()
                                            ? ZLinkStreamMessageKind.REQUEST
                                            : ZLinkStreamMessageKind.SEND,
                                    ZLinkStreamCodec.RAW,
                                    EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                    request,
                                    ZLinkActorSpotRoutePackets.SESSION_DISCONNECTED_PACKET_NAME,
                                    Map.of()));
            return spots.entrySpotActivationFor(entry.context().spotId())
                    .admitActor(
                            List.of(
                                    received(request, Message.from(header), true),
                                    received(request, Message.from(identity().encode()), false)))
                    .toCompletableFuture();
        }

        private ZLinkBackendActorReceived received(
                Optional<Long> request, Message part, boolean more) {
            return new ZLinkBackendActorReceived(
                    ref,
                    RoutingId.from("session-owner-node"),
                    null,
                    request,
                    request.orElse(0L),
                    request.isPresent() ? 1 : 0,
                    part,
                    more);
        }

        ZLinkSerialExecutionQueue queue() {
            return ((DefaultEntrySpotContext) entry.context())
                    .actorDispatchTarget()
                    .actorRelocationLane(ACTOR_ID);
        }

        CompletionStage<Void> idle() {
            return queue().awaitQuiescence();
        }

        private ZLinkLocationRepository holdClosing(ZLinkLocationRepository delegate) {
            return (ZLinkLocationRepository)
                    Proxy.newProxyInstance(
                            ZLinkLocationRepository.class.getClassLoader(),
                            new Class<?>[] {ZLinkLocationRepository.class},
                            (proxy, method, arguments) -> {
                                if (method.getName().equals("compareExchange")
                                        && ZLinkActorDestroyContractTest.isClosingPut(
                                                (ZLinkAuthorityMutation) arguments[2])) {
                                    closingReached.complete(null);
                                    return closingResult.thenCompose(
                                            ignored -> stage(delegate, method, arguments));
                                }
                                return invoke(delegate, method, arguments);
                            });
        }

        private static CompletionStage<Object> stage(
                Object target, java.lang.reflect.Method method, Object[] arguments) {
            try {
                @SuppressWarnings("unchecked")
                var result = (CompletionStage<Object>) invoke(target, method, arguments);
                return result;
            } catch (Throwable failure) {
                return CompletableFuture.failedFuture(failure);
            }
        }

        private static Object invoke(
                Object target, java.lang.reflect.Method method, Object[] arguments)
                throws Throwable {
            try {
                return method.invoke(target, arguments);
            } catch (InvocationTargetException invocationFailure) {
                throw invocationFailure.getCause();
            }
        }

        @Override
        public void close() {
            // The runtime close waits for the CAS and the Actor turns.
            closingResult.complete(null);
            turn.complete(null);
            entry.release.complete(null);
            runtime.close();
        }
    }

    /** The dispatch errors that name the Actor of these tests. */
    private static final class DispatchErrors extends Handler implements AutoCloseable {
        private final List<String> lines = new CopyOnWriteArrayList<>();
        private final Logger logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());

        DispatchErrors() {
            ZLinkTelemetryTestFence.awaitIdle();
            logger.addHandler(this);
        }

        List<String> lines() {
            ZLinkTelemetryTestFence.awaitIdle();
            return List.copyOf(lines);
        }

        @Override
        public void publish(LogRecord record) {
            String line = record.getMessage();
            if (line != null
                    && line.contains("event_id=zlink.dispatch_error")
                    && line.contains(ACTOR_ID)) lines.add(line);
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }
}
