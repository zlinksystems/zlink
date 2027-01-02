package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.*;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationOutcome;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationReason;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation.Admission;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.spots.*;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkDeferredRemoteJoinStopDeadlineTest {
    private static final String ACTOR_ID = "deadline-player";
    private static final String TELEMETRY_FENCE_ACTOR_ID = "deadline-telemetry-fence";
    private static final RoutingId SOURCE = RoutingId.from("deadline-source");
    private static final RoutingId TARGET = RoutingId.from("deadline-target");
    private static final String MESH = "join-deadline";
    private static final ZLinkStoreKey AUTHORITY =
            new ZLinkStoreKey("authority\0actor\0" + ACTOR_ID);
    private static final ZLinkStoreCancellation OPEN = () -> false;
    private static final Duration STOP_BUDGET = Duration.ofMillis(400);
    private static Observations observations;

    @Test
    void unsettledRemoteJoinReportsOneDiagnosticWithoutNotifyingTheSourceActor() throws Exception {
        var evidence = new Observations();
        observations = evidence;
        var locations = new ZLinkInMemoryLocationRepository();
        var sourceStore = new SettlementStore(locations);
        var sourceBackend =
                ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                        new ZLinkJavaBackendAdapterFactory(),
                        node -> holdSettlementAfterPrepare(node, sourceStore, evidence));

        var records = new CopyOnWriteArrayList<String>();
        var telemetryFence = new CompletableFuture<Void>();
        var deliveryEntered = new CountDownLatch(1);
        var releaseDelivery = new CountDownLatch(1);
        var logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        var listener =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        String line = record.getMessage();
                        if (line.contains("phase=completed")
                                && line.contains("actor=" + TELEMETRY_FENCE_ACTOR_ID)) {
                            telemetryFence.complete(null);
                        }
                        if (!line.contains("packet=JoinSpot")
                                || !line.contains("actor=" + ACTOR_ID)) {
                            return;
                        }
                        if (line.contains("phase=sent")) {
                            deliveryEntered.countDown();
                            try {
                                releaseDelivery.await();
                            } catch (InterruptedException failure) {
                                Thread.currentThread().interrupt();
                                throw new AssertionError(failure);
                            }
                        } else if (line.contains("event_id=zlink.dispatch_error")) {
                            records.add(line);
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(listener);
        try (var source =
                ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                        options(SOURCE, sourceStore),
                        sourceBackend,
                        ZLinkHandlerActivator.reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .locationStores(sourceStore.recordAdmissions()))) {
            ready(source);
            var actor =
                    assertInstanceOf(
                            ZLinkActorCreateResult.Created.class,
                            await(source.actorManager().create(ACTOR_ID, "player").submit()));
            assertEquals(SOURCE, actor.actor().nodeRid());
            var sourceActors = ZLinkFrameworkRuntimeTestAccess.actors(source);
            evidence.sourceActor = (Player) sourceActors.localActor(ACTOR_ID).orElseThrow();
            try (var target = ZLinkFrameworkRuntimeTestAccess.start(options(TARGET, locations));
                    AutoCloseable releaseGate =
                            () -> {
                                source.shutdown(STOP_BUDGET);
                                sourceStore.releaseForPreserve();
                            }) {
                ready(target);
                await(target.spotManager().getOrCreate("room", "room").submit());
                awaitPeer(source);
                evidence.sourceLane = await(sourceActors.actorRelocationLaneAsync(ACTOR_ID));

                assertEquals(
                        "scheduled",
                        await(
                                source.actorClient()
                                        .requestToActor(ACTOR_ID, new Join())
                                        .submit(String.class)));
                await(sourceStore.settlementRead);
                var accepted =
                        assertInstanceOf(
                                ZLinkActorJoinCompletion.Accepted.class, await(evidence.target));
                assertEquals(TARGET, accepted.actor().nodeRid());
                assertInstanceOf(
                        ZLinkStoreWriteApplied.class,
                        await(
                                locations.write(
                                        new ZLinkStoreWriteRequest(
                                                List.of(),
                                                List.of(new ZLinkStoreDelete(AUTHORITY))),
                                        OPEN)));
                assertInstanceOf(
                        ZLinkStoreReadMissing.class, await(locations.read(AUTHORITY, OPEN)));
                assertTrue(evidence.source.isEmpty(), "source callback before shutdown");

                assertFalse(
                        evidence.backlog.isDone(), "source backlog held by the relocation seal");

                assertTrue(deliveryEntered.await(5, TimeUnit.SECONDS));
                var stopping = source.shutdown(STOP_BUDGET);
                assertTrue(source.status().deadline().isPresent());
                long deadline = ZLinkFrameworkRuntimeTestAccess.stopDeadlineNanos(source);
                sourceStore.releaseForPreserve();
                await(sourceStore.drainingRead);
                assertTrue(sourceStore.admissions.size() >= 2, "settlement and Preserve admitted");
                assertTrue(
                        deadline - sourceStore.admissions.get(1) > 0,
                        "Preserve admitted before the deadline");

                var stopped = await(stopping);
                releaseDelivery.countDown();
                // A later record from the live target marks when the worker has passed the source's
                // shutdown records in the shared FIFO.
                var fence =
                        target.actorClient()
                                .requestToActor(TELEMETRY_FENCE_ACTOR_ID, new Join())
                                .submit(String.class);
                assertThrows(ExecutionException.class, () -> await(fence));
                await(telemetryFence);
                assertAll(
                        () ->
                                assertEquals(
                                        ZLinkFrameworkTerminationOutcome.FORCE_STOPPED,
                                        stopped.outcome()),
                        () ->
                                assertEquals(
                                        ZLinkFrameworkTerminationReason.DEADLINE_EXCEEDED,
                                        stopped.reason()),
                        () ->
                                assertEquals(
                                        0,
                                        evidence.source.size(),
                                        "unsettled source must not receive Join completion (membership"
                                                + " §4 & §11)"),
                        () -> {
                            assertEquals(
                                    1,
                                    evidence.targetCount.get(),
                                    "one accepted target completion");
                            assertEquals(1, records.size(), "stop deadline Join diagnostics");
                            String record = records.getFirst();
                            assertTrue(record.contains("error_type=UNAVAILABLE"), record);
                            assertTrue(record.contains("source_rid=" + SOURCE), record);
                            assertTrue(
                                    record.contains("corr=")
                                            && record.contains("/attempt/")
                                            && record.contains(
                                                    "/join/"
                                                            + Long.toUnsignedString(
                                                                    accepted.operationId().high())
                                                            + ":"
                                                            + Long.toUnsignedString(
                                                                    accepted.operationId().low())),
                                    record);
                            assertTrue(
                                    record.contains(
                                            "Relocation unit is unsettled at the host stop deadline"),
                                    record);
                        },
                        () -> {
                            // Host relocation §14: the undecided unit's backlog neither fails nor
                            // runs.
                            await(evidence.backlog);
                            assertFalse(
                                    evidence.backlogRan.get(), "source backlog during shutdown");
                        },
                        () ->
                                assertEquals(
                                        List.of(),
                                        sourceStore.admissions.stream()
                                                .filter(at -> at - deadline >= 0)
                                                .toList(),
                                        "source Actor Store admissions at or after the stop deadline"),
                        () ->
                                assertEquals(
                                        java.util.Collections.nCopies(
                                                sourceStore.admissions.size(), "read"),
                                        sourceStore.actorCalls,
                                        "one Actor Store read per admission and no writes"),
                        () ->
                                assertInstanceOf(
                                        ZLinkStoreReadMissing.class,
                                        await(locations.read(AUTHORITY, OPEN))));
            }
        } finally {
            releaseDelivery.countDown();
            logger.removeHandler(listener);
        }
    }

    private static ZLinkInternalMeshNode holdSettlementAfterPrepare(
            ZLinkInternalMeshNode node, SettlementStore store, Observations evidence) {
        return (ZLinkInternalMeshNode)
                Proxy.newProxyInstance(
                        ZLinkInternalMeshNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalMeshNode.class},
                        (proxy, method, arguments) -> {
                            try {
                                Object result = method.invoke(node, arguments);
                                if (method.getName().equals("requestCanonicalRelocationPrepare")) {
                                    return ((CompletionStage<?>) result)
                                            .thenApply(
                                                    ready -> {
                                                        evidence.holdBacklog();
                                                        store.holdSettlement.set(true);
                                                        return ready;
                                                    });
                                }
                                return result;
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
    }

    private static void awaitPeer(ZLinkFrameworkRuntime source) throws Exception {
        var mesh = ZLinkFrameworkRuntimeTestAccess.meshNode(source, MESH);
        var ready = new CompletableFuture<Void>();
        Runnable observe =
                () -> {
                    if (mesh.observePeerRoute(TARGET).ready()) {
                        ready.complete(null);
                    }
                };
        try (var subscription = mesh.onPeerStateChanged(TARGET, observe, () -> {})) {
            observe.run();
            await(ready);
        }
    }

    private static void ready(ZLinkFrameworkRuntime runtime) throws Exception {
        await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
        assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private static DefaultZLinkFrameworkOptions options(RoutingId rid, ZLinkLocationStore store) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        var mesh =
                options.addRouteMesh(MESH)
                        .setRoutingId(rid)
                        .listen("tcp://127.0.0.1:0")
                        .setPlacementWeight(SOURCE.equals(rid) ? 100 : 1);
        mesh.channelName(MESH).server();
        var objects = mesh.objects().server();
        objects.addEntrySpot(Entry.class);
        objects.addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
        objects.addActorFactory(
                "player", Player.class, Factory.class, factory -> factory.recreateOnRelocation());
        return options;
    }

    private static final class Observations {
        volatile Player sourceActor;
        final java.util.concurrent.atomic.AtomicInteger targetCount =
                new java.util.concurrent.atomic.AtomicInteger();
        final CompletableFuture<ZLinkActorJoinCompletion> target = new CompletableFuture<>();
        final List<SourceCompletion> source = new CopyOnWriteArrayList<>();
        final AtomicBoolean backlogRan = new AtomicBoolean();
        volatile ZLinkSerialExecutionQueue sourceLane;
        volatile CompletableFuture<Void> backlog;

        void holdBacklog() {
            backlog =
                    sourceLane
                            .enqueuePreviouslyAccepted(
                                    () -> {
                                        backlogRan.set(true);
                                        return CompletableFuture.completedFuture(null);
                                    })
                            .toCompletableFuture();
        }
    }

    private record SourceCompletion(
            ZLinkActorJoinCompletion completion, long atNanos, boolean backlogFailed) {}

    private static final class SettlementStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        final AtomicBoolean holdSettlement = new AtomicBoolean();
        final CompletableFuture<Void> settlementRead = new CompletableFuture<>();
        final CompletableFuture<ZLinkStoreReadResult> settlementGate = new CompletableFuture<>();
        final CompletableFuture<Void> drainingRead = new CompletableFuture<>();
        final List<Long> admissions = new CopyOnWriteArrayList<>();
        final List<String> actorCalls = new CopyOnWriteArrayList<>();

        SettlementStore(ZLinkLocationStore delegate) {
            this.delegate = delegate;
        }

        ZLinkRegisteredLocationStores recordAdmissions() {
            var repository = new ZLinkProviderLocationRepository(this);
            var observed =
                    (ZLinkLocationRepository)
                            Proxy.newProxyInstance(
                                    ZLinkLocationRepository.class.getClassLoader(),
                                    new Class<?>[] {ZLinkLocationRepository.class},
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("read")
                                                && holdSettlement.get()
                                                && args[1] instanceof Admission signal
                                                && AUTHORITY.equals(
                                                        ZLinkAuthorityKeyCodec.storeKey(
                                                                (String) args[0]))) {
                                            args[1] = observeAdmission(signal);
                                        }
                                        try {
                                            return method.invoke(repository, args);
                                        } catch (InvocationTargetException failure) {
                                            throw failure.getCause();
                                        }
                                    });
            return ZLinkRegisteredLocationStores.fromUnified(observed);
        }

        private Admission observeAdmission(Admission signal) {
            // The first check admits the read. Failure classification consults the signal again.
            var checked = new AtomicBoolean();
            return () -> {
                long at = System.nanoTime();
                boolean cancelled = signal.isCancellationRequested();
                if (!cancelled && checked.compareAndSet(false, true)) admissions.add(at);
                return cancelled;
            };
        }

        void releaseForPreserve() {
            settlementGate.completeExceptionally(
                    new IllegalStateException("settlement read failed"));
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            if (!key.equals(AUTHORITY) || !holdSettlement.get()) {
                return delegate.read(key, cancellation);
            }
            actorCalls.add("read");
            if (settlementRead.complete(null)) {
                return settlementGate;
            }
            drainingRead.complete(null);
            return CompletableFuture.failedFuture(
                    new IllegalStateException("settlement read failed"));
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            if (holdSettlement.get()
                    && (request.mutations().stream()
                                    .anyMatch(mutation -> mutation.key().equals(AUTHORITY))
                            || request.conditions().stream()
                                    .anyMatch(condition -> condition.keys().contains(AUTHORITY)))) {
                actorCalls.add("write");
            }
            return delegate.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }

    public record Join() {}

    public record Player(ZLinkActorContext context) implements ZLinkActor {
        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            if (this == observations.sourceActor) {
                var backlog = observations.backlog;
                observations.source.add(
                        new SourceCompletion(
                                completion,
                                System.nanoTime(),
                                backlog != null && backlog.isCompletedExceptionally()));
            } else {
                observations.targetCount.incrementAndGet();
                observations.target.complete(completion);
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Factory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public record Entry(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void configure() {
            context.handlers().addHandler(EntryJoin.class);
        }
    }

    public static final class EntryJoin
            implements ZLinkEntrySpotActorRequestHandler<Entry, Player, Join, String> {
        @Override
        public CompletionStage<String> handle(
                Entry entry, Player actor, ZLinkMessageContext context, Join request) {
            actor.context().joinSpot("room", request).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<Player> {
        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }
    }
}
