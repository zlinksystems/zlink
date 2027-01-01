package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.monitoring.ZLinkMeshNodeSnapshot;
import systems.zlink.framework.monitoring.ZLinkObservedStatus;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotClosingContext;
import systems.zlink.framework.spots.ZLinkSpotContext;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Host relocation §13: applied descriptor writes require confirmed Serving rollback. */
final class ZLinkRelocationPublicationFailureTest {
    private static final List<String> MESHES = List.of("publication-a", "publication-b");
    private static final Duration WAIT = Duration.ofSeconds(15);

    enum Fault {
        STORE_REPLY_LOST,
        STORE_REPLY_LOST_WITH_RECONCILIATION_TIMEOUT,
        TYPED_VALIDATION,
        ROLLBACK_REPLY_LOST,
        EXTERNAL_SHUTDOWN_WINS
    }

    @ParameterizedTest
    @EnumSource(Fault.class)
    void publicationFailureWaitsForRollbackAndNeverReopensAnUnconfirmedHost(Fault fault)
            throws Exception {
        var store =
                new AppliedWriteStore(fault == Fault.STORE_REPLY_LOST_WITH_RECONCILIATION_TIMEOUT);
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        if (fault == Fault.STORE_REPLY_LOST_WITH_RECONCILIATION_TIMEOUT) {
            // The held reconciliation read ends at this timeout.
            options.configureLocations().setOwnerLeaseRenewTimeout(Duration.ofSeconds(2));
        }
        for (String mesh : MESHES) {
            options.addRouteMesh(mesh)
                    .listen("tcp://127.0.0.1:0")
                    .setRoutingId(RoutingId.from(mesh));
        }
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);
            assertTrue(
                    ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                            .toCompletableFuture()
                            .join());
            assertEquals(2, store.descriptors().size());
            store.armed.set(true);
            var relocation =
                    runtime.relocate(
                                    new ZLinkFrameworkRelocationOptions(
                                            ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                            null,
                                            WAIT))
                            .toCompletableFuture();
            try {
                store.relocatingApplied.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                assertTrue(
                        store.descriptors().stream()
                                .allMatch(d -> d.state() == ZLinkFrameworkRuntimeState.RELOCATING));
                store.publicationReply.completeExceptionally(
                        fault == Fault.TYPED_VALIDATION
                                ? new IllegalArgumentException("injected provider validation")
                                : new IOException("descriptor applied but reply lost"));
                CompletableFuture.anyOf(store.servingApplied, relocation)
                        .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                assertTrue(
                        store.servingApplied.isDone(), "all attempted descriptors need rollback");
                if (fault != Fault.ROLLBACK_REPLY_LOST && fault != Fault.EXTERNAL_SHUTDOWN_WINS) {
                    assertEquals(
                            ZLinkFrameworkRuntimeState.RELOCATING,
                            runtime.status().state(),
                            "source admission must stay closed until rollback replies confirm");
                    assertFalse(relocation.isDone(), "rollback submission is not confirmation");
                    store.rollbackReply.complete(null);
                    var result = relocation.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome());
                    assertEquals(
                            fault == Fault.TYPED_VALIDATION
                                    ? ZLinkFrameworkRelocationReason.RELOCATION_FAILED
                                    : ZLinkFrameworkRelocationReason.STORE_UNAVAILABLE,
                            result.reason());
                    assertEquals(ZLinkFrameworkRuntimeState.SERVING, runtime.status().state());
                    assertTrue(
                            store.descriptors().stream()
                                    .allMatch(
                                            d -> d.state() == ZLinkFrameworkRuntimeState.SERVING));
                } else if (fault == Fault.EXTERNAL_SHUTDOWN_WINS) {
                    // Later descriptor writes belong to Shutdown, not the held rollback.
                    store.armed.set(false);
                    var shutdown = runtime.shutdown(Duration.ofMillis(250)).toCompletableFuture();
                    var shutdownResult = shutdown.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    assertEquals(
                            ZLinkFrameworkTerminationOutcome.FORCE_STOPPED,
                            shutdownResult.outcome());
                    assertEquals(
                            ZLinkFrameworkTerminationReason.TEARDOWN_FAILED,
                            shutdownResult.reason());
                    assertFalse(store.rollbackReply.isDone());
                    store.rollbackReply.completeExceptionally(
                            new IOException("rollback failed after Shutdown took admission"));
                    var result = relocation.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    assertEquals(
                            ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED, result.reason());
                    assertEquals(
                            shutdownResult, runtime.status().terminationResult().orElseThrow());
                    assertEquals(
                            shutdownResult, runtime.shutdown(WAIT).toCompletableFuture().join());
                    assertEquals(ZLinkFrameworkRuntimeState.STOPPED, runtime.status().state());
                } else {
                    store.armed.set(false);
                    store.rollbackReply.completeExceptionally(
                            new IOException("Serving rollback reply lost"));
                    relocation.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    var terminal = runtime.status().terminationResult().orElseThrow();
                    assertEquals(
                            ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, terminal.outcome());
                    assertEquals(
                            ZLinkFrameworkTerminationReason.TEARDOWN_FAILED, terminal.reason());
                    assertEquals(ZLinkFrameworkRuntimeState.STOPPED, runtime.status().state());
                    assertFalse(runtime.status().acceptingWork());
                }
            } finally {
                // Every held provider operation is released even when an assertion fails.
                store.armed.set(false);
                store.publicationReply.complete(null);
                store.rollbackReply.complete(null);
                store.delayedReconciliation.completeExceptionally(
                        new IOException("descriptor reconciliation unavailable"));
            }
        }
    }

    @Test
    void publicShutdownStillRejectsZeroBudget() {
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(new DefaultZLinkFrameworkOptions())) {
            assertThrows(IllegalArgumentException.class, () -> runtime.shutdown(Duration.ZERO));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void expiredInternalBudgetSealsAdmissionAndUsesBoundedTeardown() throws Exception {
        var runtime = ZLinkFrameworkRuntimeTestAccess.start(new DefaultZLinkFrameworkOptions());
        try {
            var completion =
                    (CompletionStage<ZLinkTerminationResult>)
                            runtime.beginTermination(
                                    Duration.ZERO, ZLinkTerminationReason.TEARDOWN_FAILED);
            assertFalse(runtime.status().acceptingWork());
            var terminal = completion.toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);
            assertEquals(ZLinkTerminationOutcome.FORCE_STOPPED, terminal.outcome());
            assertEquals(ZLinkTerminationReason.TEARDOWN_FAILED, terminal.reason());
            assertEquals(ZLinkFrameworkRuntimeState.STOPPED, runtime.status().state());
        } finally {
            var terminal = runtime.status().terminationResult().orElseThrow();
            assertDoesNotThrow(runtime::close);
            assertEquals(terminal, runtime.status().terminationResult().orElseThrow());
        }
    }

    @ParameterizedTest
    @EnumSource(BlockedRollbackOutcome.class)
    void blockedRelocationAfterConfirmedPublicationRequiresConfirmedServingRollback(
            BlockedRollbackOutcome outcome) throws Exception {
        var store = new AppliedWriteStore(false);
        var authority = ZLinkAuthorityKeyCodec.decode(ZLinkAuthorityKeyCodec.spot("room"));
        var roomAuthority =
                new ZLinkStoreKey("authority\0" + authority.kind() + "\0" + authority.id());
        store.failReadKey = roomAuthority;
        try (var source =
                ZLinkFrameworkRuntimeTestAccess.start(
                        relocationHostOptions("source", store, List.of()))) {
            awaitReady(source);
            source.spotManager()
                    .getOrCreate("room", "room")
                    .inMesh(MESHES.get(0))
                    .submit()
                    .toCompletableFuture()
                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);
            List<String> endpoints =
                    MESHES.stream()
                            .map(
                                    mesh ->
                                            source.listenerStatus(
                                                            ZLinkListenerKind.ROUTE_MESH, mesh)
                                                    .endpoint())
                            .toList();
            try (var target =
                            ZLinkFrameworkRuntimeTestAccess.start(
                                    relocationHostOptions("target", store.inner, endpoints));
                    var sourceReadyA =
                            new PeerReady(source.routeMeshRuntime().observe(MESHES.get(0), 8));
                    var targetReadyA =
                            new PeerReady(target.routeMeshRuntime().observe(MESHES.get(0), 8));
                    var sourceReadyB =
                            new PeerReady(source.routeMeshRuntime().observe(MESHES.get(1), 8));
                    var targetReadyB =
                            new PeerReady(target.routeMeshRuntime().observe(MESHES.get(1), 8))) {
                awaitReady(target);
                sourceReadyA.result.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                targetReadyA.result.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                sourceReadyB.result.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                targetReadyB.result.get(WAIT.toSeconds(), TimeUnit.SECONDS);

                store.armed.set(true);
                var relocation =
                        source.relocate(
                                        new ZLinkFrameworkRelocationOptions(
                                                ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                                null,
                                                WAIT))
                                .toCompletableFuture();
                try {
                    CompletableFuture.anyOf(store.relocatingApplied, relocation)
                            .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    assertTrue(
                            store.relocatingApplied.isDone(),
                            () ->
                                    "expected Relocating publication, keys="
                                            + store.relocatingKeys
                                            + ", relocation="
                                            + (relocation.isDone()
                                                    ? relocation.join()
                                                    : "pending"));
                    store.failConfiguredRead.set(true);
                    store.publicationReply.complete(null);

                    CompletableFuture.anyOf(store.servingApplied, relocation)
                            .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    assertTrue(
                            store.servingApplied.isDone(),
                            "confirmed Relocating write must roll back to Serving on Blocked");

                    if (outcome == BlockedRollbackOutcome.CONFIRMED) {
                        assertEquals(
                                ZLinkFrameworkRuntimeState.RELOCATING,
                                source.status().state(),
                                "source must stay Relocating until Serving rollback confirms");
                        assertFalse(relocation.isDone(), "rollback submission is not confirmation");
                        store.rollbackReply.complete(null);

                        var result = relocation.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                        assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome());
                        assertEquals(
                                ZLinkFrameworkRelocationReason.STORE_UNAVAILABLE, result.reason());
                        assertEquals(ZLinkFrameworkRuntimeState.SERVING, source.status().state());
                        var sourceDescriptors =
                                store.descriptors().stream()
                                        .filter(d -> d.rid().equals(RoutingId.from("source")))
                                        .toList();
                        assertEquals(MESHES.size(), sourceDescriptors.size());
                        assertTrue(
                                sourceDescriptors.stream()
                                        .allMatch(
                                                d ->
                                                        d.state()
                                                                == ZLinkFrameworkRuntimeState
                                                                        .SERVING));
                    } else if (outcome == BlockedRollbackOutcome.SHUTDOWN_DURING_ROLLBACK) {
                        store.armed.set(false);
                        var shutdown =
                                source.shutdown(Duration.ofSeconds(30)).toCompletableFuture();
                        long startedNanos = System.nanoTime();
                        store.rollbackReply.completeExceptionally(
                                new IOException("Serving rollback reply lost during shutdown"));
                        var result = relocation.get(2, TimeUnit.SECONDS);
                        var terminal = shutdown.get(2, TimeUnit.SECONDS);
                        long elapsedMs =
                                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos);
                        assertTrue(
                                elapsedMs < 1_500,
                                "shutdown during rollback must not wait on relocation deadline, elapsedMs="
                                        + elapsedMs);
                        assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome());
                        assertEquals(
                                ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED, result.reason());
                        assertEquals(ZLinkFrameworkRuntimeState.STOPPED, source.status().state());
                        assertNotNull(terminal);
                    } else {
                        Room.CLOSING_CALLED.set(false);
                        store.armed.set(false);
                        long startedNanos = System.nanoTime();
                        store.rollbackReply.completeExceptionally(
                                new IOException("Serving rollback reply lost"));
                        relocation.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                        long elapsedMs =
                                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos);
                        assertTrue(
                                elapsedMs < 1_200,
                                "rollback failure teardown must not block on source_relocation until 2s budget expires, elapsedMs="
                                        + elapsedMs);
                        assertTrue(
                                Room.CLOSING_CALLED.get(),
                                "spot closing stage after source_relocation must run during rollback failure teardown");
                        var terminal = source.status().terminationResult().orElseThrow();
                        assertEquals(
                                ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, terminal.outcome());
                        assertEquals(
                                ZLinkFrameworkTerminationReason.TEARDOWN_FAILED, terminal.reason());
                        assertEquals(ZLinkFrameworkRuntimeState.STOPPED, source.status().state());
                        assertFalse(source.status().acceptingWork());
                    }
                } finally {
                    store.armed.set(false);
                    store.failConfiguredRead.set(false);
                    store.publicationReply.complete(null);
                    store.rollbackReply.complete(null);
                }
            }
            if (outcome == BlockedRollbackOutcome.CONFIRMED) {
                source.spotManager()
                        .getOrCreate("room-after-blocked", "room")
                        .inMesh(MESHES.get(0))
                        .submit()
                        .toCompletableFuture()
                        .get(WAIT.toSeconds(), TimeUnit.SECONDS);
            }
        }
    }

    enum BlockedRollbackOutcome {
        CONFIRMED,
        ROLLBACK_FAILED,
        SHUTDOWN_DURING_ROLLBACK
    }

    private static DefaultZLinkFrameworkOptions relocationHostOptions(
            String rid, ZLinkLocationStore locations, List<String> peers) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        for (int i = 0; i < MESHES.size(); i++) {
            String mesh = MESHES.get(i);
            var node =
                    options.addRouteMesh(mesh)
                            .listen("tcp://127.0.0.1:0")
                            .setRoutingId(RoutingId.from(rid));
            if (i < peers.size()) {
                node.peerConnections().connect(peers.get(i));
            }
            var server = node.objects().server();
            if (i == 0) {
                server.addSpotFactory("room", Room.class, f -> f.recreateOnRelocation());
            }
        }
        return options;
    }

    private static void awaitReady(ZLinkFrameworkRuntime runtime) {
        ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime).toCompletableFuture().join();
        if (!runtime.isReady()) {
            assertTrue(
                    ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                            .toCompletableFuture()
                            .join());
        }
        assertTrue(runtime.isReady());
    }

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<ZLinkActor> {
        static final AtomicBoolean CLOSING_CALLED = new AtomicBoolean();

        @Override
        public CompletionStage<Void> onClosing(ZLinkSpotClosingContext closingContext) {
            CLOSING_CALLED.set(true);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void configure() {}
    }

    private static final class PeerReady
            implements Flow.Subscriber<ZLinkObservedStatus<ZLinkMeshNodeSnapshot>>, AutoCloseable {
        final CompletableFuture<Void> result = new CompletableFuture<>();
        private Flow.Subscription subscription;

        PeerReady(Flow.Publisher<ZLinkObservedStatus<ZLinkMeshNodeSnapshot>> publisher) {
            publisher.subscribe(this);
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            subscription.request(Long.MAX_VALUE);
        }

        @Override
        public void onNext(ZLinkObservedStatus<ZLinkMeshNodeSnapshot> value) {
            if (value.status().isReady() && value.status().readyPeerCount() > 0) {
                result.complete(null);
            }
        }

        @Override
        public void onError(Throwable throwable) {
            result.completeExceptionally(throwable);
        }

        @Override
        public void onComplete() {}

        @Override
        public void close() {
            if (subscription != null) subscription.cancel();
        }
    }

    private static final class AppliedWriteStore implements ZLinkLocationStore {
        private static final String DESCRIPTOR_PREFIX = "mesh-node\0";
        final ZLinkInMemoryLocationStore inner = new ZLinkInMemoryLocationStore();
        final ZLinkProviderLocationRepository repository =
                new ZLinkProviderLocationRepository(inner);
        final AtomicBoolean armed = new AtomicBoolean();
        final CompletableFuture<Void> publicationReply = new CompletableFuture<>();
        final CompletableFuture<Void> rollbackReply = new CompletableFuture<>();
        final CompletableFuture<Void> relocatingApplied = new CompletableFuture<>();
        final CompletableFuture<Void> servingApplied = new CompletableFuture<>();
        final CompletableFuture<ZLinkStoreReadResult> delayedReconciliation =
                new CompletableFuture<>();
        final Set<ZLinkStoreKey> relocatingKeys = ConcurrentHashMap.newKeySet();
        final Set<ZLinkStoreKey> servingKeys = ConcurrentHashMap.newKeySet();
        final Set<ZLinkStoreKey> failedReconciliationReads = ConcurrentHashMap.newKeySet();
        final boolean delayReconciliation;
        volatile ZLinkStoreKey failReadKey;
        final AtomicBoolean failConfiguredRead = new AtomicBoolean();

        AppliedWriteStore(boolean delayReconciliation) {
            this.delayReconciliation = delayReconciliation;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            if (failConfiguredRead.get() && key.equals(failReadKey)) {
                return CompletableFuture.failedFuture(new IOException("injected read failure"));
            }
            if (!failedReconciliationReads.remove(key)) return inner.read(key, cancellation);
            if (delayReconciliation
                    && key.value().startsWith(DESCRIPTOR_PREFIX + MESHES.getLast() + "\0")) {
                return delayedReconciliation;
            }
            return CompletableFuture.failedFuture(
                    new IOException("descriptor reconciliation unavailable"));
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            if (!armed.get()) return inner.write(request, cancellation);
            var descriptorKey =
                    request.mutations().stream()
                            .filter(ZLinkStorePut.class::isInstance)
                            .map(ZLinkStorePut.class::cast)
                            .map(ZLinkStorePut::key)
                            .filter(key -> key.value().startsWith(DESCRIPTOR_PREFIX))
                            .findFirst();
            if (descriptorKey.isEmpty()) return inner.write(request, cancellation);

            // Select the reply before making the write visible to another fixture thread.
            ZLinkStoreKey key = descriptorKey.orElseThrow();
            boolean rollback = publicationReply.isDone();
            var reply = rollback ? rollbackReply : publicationReply;
            var applied = rollback ? servingApplied : relocatingApplied;
            var keys = rollback ? servingKeys : relocatingKeys;
            return inner.write(request, cancellation)
                    .thenCompose(
                            result -> {
                                if (!(result instanceof ZLinkStoreWriteApplied)) {
                                    return CompletableFuture.completedFuture(result);
                                }
                                var confirmation =
                                        reply.handle(
                                                (ignored, failure) -> {
                                                    if (failure != null) {
                                                        // A lost write reply is followed by a
                                                        // read of the same descriptor.
                                                        failedReconciliationReads.add(key);
                                                        throw new CompletionException(failure);
                                                    }
                                                    return result;
                                                });
                                keys.add(key);
                                if (keys.size() == MESHES.size()) applied.complete(null);
                                return confirmation;
                            });
        }

        List<ZLinkMeshNodeDescriptor> descriptors() {
            return MESHES.stream()
                    .flatMap(
                            mesh ->
                                    repository
                                            .listMeshNodes(mesh, ZLinkPageRequest.firstPage())
                                            .toCompletableFuture()
                                            .join()
                                            .items()
                                            .stream())
                    .toList();
        }
    }
}
