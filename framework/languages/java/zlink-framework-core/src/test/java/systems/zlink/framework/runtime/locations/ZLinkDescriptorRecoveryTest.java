package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.internal.locations.ZLinkDescriptorWriteIntent.FixedRidNewClaim.FIXED_RID_NEW_CLAIM;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreMissingCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkDescriptorWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.testing.ZLinkMonotonicClock;
import systems.zlink.framework.testsupport.ZLinkTestRepeat;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;
import java.util.stream.Stream;

final class ZLinkDescriptorRecoveryTest {
    private static final Duration RELEASE_WAIT = Duration.ofSeconds(35);

    @org.junit.jupiter.api.Test
    void aStuckDescriptorRemovalTimesOutAndTheNextRenewalRecovers() throws Exception {
        var backend = new Backend(false);
        var failUpdate = new AtomicBoolean(true);
        var holdRemove = new AtomicBoolean();
        var removeStarted = new CompletableFuture<Void>();
        var heldRemove = new CompletableFuture<ZLinkLocationWriteStatus>();
        ZLinkLocationRepository proxy =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (ignored, method, arguments) -> {
                                    if (method.getName().equals("updateMeshNode")
                                            && failUpdate.compareAndSet(true, false)) {
                                        return CompletableFuture.failedFuture(
                                                new ZLinkFrameworkException(
                                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                        "Store unavailable"));
                                    }
                                    if (method.getName().equals("removeMeshNode")
                                            && holdRemove.compareAndSet(true, false)) {
                                        removeStarted.complete(null);
                                        return heldRemove;
                                    }
                                    try {
                                        return method.invoke(backend.repository, arguments);
                                    } catch (InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        try (var host = backend.start(proxy, false, Duration.ofMillis(150))) {
            assertEquals(
                    ZLinkFrameworkRuntimeState.PREPARING,
                    ZLinkFrameworkRuntimeTestAccess.state(host));
            var firstToken =
                    ZLinkFrameworkRuntimeTestAccess.locationRuntime(host)
                            .descriptorPublicationOwnerToken();
            await(backend.repository.releaseOwnerLease(firstToken));
            holdRemove.set(true);
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(host)));
            assertTrue(removeStarted.isDone());
            assertEquals(
                    ZLinkFrameworkRuntimeState.PREPARING,
                    ZLinkFrameworkRuntimeTestAccess.state(host));
            assertFalse(ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(host));

            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(host)));
            assertEquals(
                    ZLinkFrameworkRuntimeState.SERVING,
                    ZLinkFrameworkRuntimeTestAccess.state(host));
            assertTrue(ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(host));
        } finally {
            heldRemove.complete(ZLinkLocationWriteStatus.STORED);
        }
    }

    @ParameterizedTest(name = "{displayName}, provider={0}, repetition={1}")
    @MethodSource("backends")
    void recoveryCannotReplaceAnotherExpiredOwnerBeforeFixedRidReleaseWait(
            boolean provider, int repetition) throws Exception {
        var backend = new Backend(provider);
        try (var first = backend.start(backend.publisherRepository)) {
            backend.serve(first);
            var original = backend.descriptor();
            backend.elapse(Duration.ofHours(1));
            try (var second = backend.start(backend.repository)) {
                backend.serveAfterReleaseWait(second);
                var competing = backend.descriptor();
                assertFalse(original.ownerId().equals(competing.ownerId()));
                backend.elapse(Duration.ofHours(1));
                backend.intents.clear();

                assertFalse(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(first)));
                // The rejection ended this host, and its end removes each row that names it. The
                // row that this test writes for it below has to come after that.
                await(first.shutdown());
                assertEquals(competing, backend.descriptor());
                assertEquals(List.of(ZLinkLocationWriteIntent.RENEW), backend.intents);
                var newOwner =
                        assertInstanceOf(
                                        ZLinkOwnerLeaseFound.class,
                                        await(
                                                backend.repository.readOwnerLease(
                                                        original.ownerId())))
                                .token();
                assertTrue(newOwner.leaseGeneration() > original.leaseGeneration());
                var replacement = withOwner(original, newOwner);
                long observedAt = backend.monotonicNanos.get();

                assertReleaseWait(backend.repository, replacement);
                assertEquals(competing, backend.descriptor());
                backend.monotonicNanos.set(observedAt + RELEASE_WAIT.toNanos() - 1);
                assertReleaseWait(backend.repository, replacement);
                assertEquals(competing, backend.descriptor());
                backend.monotonicNanos.incrementAndGet();
                assertEquals(
                        ZLinkLocationWriteStatus.STORED,
                        await(backend.repository.updateMeshNode(replacement, FIXED_RID_NEW_CLAIM))
                                .status());
                assertEquals(newOwner.ownerId(), backend.descriptor().ownerId());
                // Install a live token for shutdown after the expired-owner assertions.
                assertFalse(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(second)));
            }
        }
    }

    @ParameterizedTest(name = "{displayName}, provider={0}, repetition={1}")
    @MethodSource("backends")
    void missingRecoveryCannotOverwriteAnOwnerCreatedBeforeItsConditionalWrite(
            boolean provider, int repetition) throws Exception {
        var backend = new Backend(provider);
        try (var first = backend.start(backend.publisherRepository)) {
            backend.serve(first);
            var original = backend.descriptor();
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    await(
                            backend.repository.removeMeshNode(
                                    new ZLinkMeshNodeDescriptorKey(
                                            original.meshName(), original.rid()),
                                    new ZLinkLocationOwnerToken(
                                            original.ownerId(), original.leaseGeneration()))));
            assertTrue(
                    await(backend.repository.listMeshNodes("game", ZLinkPageRequest.firstPage()))
                            .items()
                            .isEmpty());
            backend.elapse(Duration.ofHours(1));
            backend.intents.clear();
            backend.pause.set(true);
            var recovery = ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(first);
            try {
                await(backend.paused);
                try (var second = backend.start(backend.repository)) {
                    backend.serve(second);
                    var competing = backend.descriptor();
                    var recoveringOwner =
                            assertInstanceOf(
                                    ZLinkOwnerLeaseFound.class,
                                    await(backend.repository.readOwnerLease(original.ownerId())));
                    assertTrue(
                            recoveringOwner.leaseExpiresAt().isAfter(recoveringOwner.storeNow()));
                    assertTrue(
                            recoveringOwner.token().leaseGeneration() > original.leaseGeneration());
                    backend.resume.complete(null);

                    assertFalse(await(recovery));
                    await(first.shutdown());
                    assertEquals(competing, backend.descriptor());
                    assertEquals(List.of(ZLinkLocationWriteIntent.RENEW), backend.intents);
                }
            } finally {
                backend.resume.complete(null);
            }
        }
    }

    @ParameterizedTest(name = "{displayName}, provider={0}, repetition={1}")
    @MethodSource("backends")
    void confirmedRecoveryRejectionStopsHostBeforeCompetingRowDisappears(
            boolean provider, int repetition) throws Exception {
        var backend = new Backend(provider);
        try (var first = backend.start(backend.publisherRepository)) {
            backend.serve(first);
            backend.elapse(Duration.ofHours(1));
            try (var second = backend.start(backend.repository)) {
                backend.serveAfterReleaseWait(second);
                var competing = backend.descriptor();
                backend.intents.clear();
                assertFalse(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(first)));
                assertEquals(competing, backend.descriptor());
                assertEquals(List.of(ZLinkLocationWriteIntent.RENEW), backend.intents);
                assertFalse(first.isReady());
                var state = ZLinkFrameworkRuntimeTestAccess.state(first);
                assertTrue(
                        state == ZLinkFrameworkRuntimeState.DRAINING
                                || state == ZLinkFrameworkRuntimeState.STOPPED);
                // Shutdown returns the completion of the cleanup already requested by recovery.
                await(first.shutdown());
                assertEquals(
                        ZLinkFrameworkRuntimeState.STOPPED,
                        ZLinkFrameworkRuntimeTestAccess.state(first));
                assertEquals(competing, backend.descriptor());
                await(second.shutdown());
                assertTrue(
                        await(
                                        backend.repository.listMeshNodes(
                                                "game", ZLinkPageRequest.firstPage()))
                                .items()
                                .isEmpty());
                assertFalse(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(first)));
                assertTrue(
                        await(
                                        backend.repository.listMeshNodes(
                                                "game", ZLinkPageRequest.firstPage()))
                                .items()
                                .isEmpty());
            }
        }
    }

    @ParameterizedTest(name = "{displayName}, provider={0}, repetition={1}")
    @MethodSource("backends")
    void shutdownObservesDrainingPublicationBeforeDeletingDescriptor(
            boolean provider, int repetition) throws Exception {
        var backend = new Backend(provider);
        try (var runtime = backend.start(backend.publisherRepository)) {
            backend.serve(runtime);
            var deleted = new CompletableFuture<Void>();
            var finished = new CompletableFuture<Void>();
            var drainingPublications = new java.util.concurrent.atomic.AtomicInteger();
            backend.afterRemove = () -> deleted.complete(null);
            backend.publication =
                    (descriptor, intent) -> {
                        if (descriptor.state() != ZLinkFrameworkRuntimeState.DRAINING
                                || drainingPublications.incrementAndGet() == 1) return null;
                        // Hold a later Draining publication until this shutdown has deleted its
                        // row.
                        return deleted.thenCompose(
                                        v -> backend.repository.updateMeshNode(descriptor, intent))
                                .whenComplete(
                                        (result, failure) -> {
                                            if (failure == null) finished.complete(null);
                                            else finished.completeExceptionally(failure);
                                        });
                    };
            await(runtime.shutdown());
            if (drainingPublications.get() > 1) await(finished);
            assertTrue(
                    await(backend.repository.listMeshNodes("game", ZLinkPageRequest.firstPage()))
                            .items()
                            .isEmpty());
        }
    }

    @ParameterizedTest(name = "{displayName}, provider={0}, repetition={1}")
    @MethodSource("backends")
    void partialPreparingPublicationKeepsFirstClaimDecisionPerMeshAcrossLeaseChange(
            boolean provider, int repetition) throws Exception {
        var backend = new Backend(provider);
        var unavailable = new AtomicBoolean(true);
        var gameIntents = new CopyOnWriteArrayList<ZLinkDescriptorWriteIntent>();
        var otherIntents = new CopyOnWriteArrayList<ZLinkDescriptorWriteIntent>();
        backend.publication =
                (descriptor, intent) -> {
                    (descriptor.meshName().equals("game") ? gameIntents : otherIntents).add(intent);
                    return descriptor.meshName().equals("other") && unavailable.get()
                            ? CompletableFuture.failedFuture(
                                    new ZLinkFrameworkException(
                                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                                            "other publication unavailable",
                                            null))
                            : null;
                };
        try (var runtime = backend.start(backend.publisherRepository, true)) {
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
            assertEquals(
                    ZLinkFrameworkRuntimeState.PREPARING,
                    ZLinkFrameworkRuntimeTestAccess.state(runtime));
            var original = backend.descriptor();
            assertTrue(
                    await(backend.repository.listMeshNodes("other", ZLinkPageRequest.firstPage()))
                            .items()
                            .isEmpty());
            backend.elapse(Duration.ofHours(1));
            gameIntents.clear();
            otherIntents.clear();
            unavailable.set(false);
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
            // Without a release wait one renewal publishes Preparing and then Serving.
            assertEquals(
                    List.of(ZLinkLocationWriteIntent.RENEW, ZLinkLocationWriteIntent.RENEW),
                    gameIntents);
            assertEquals(
                    List.of(FIXED_RID_NEW_CLAIM, ZLinkLocationWriteIntent.RENEW), otherIntents);
            var recovered = backend.descriptor();
            assertEquals(original.ownerId(), recovered.ownerId());
            assertTrue(recovered.leaseGeneration() > original.leaseGeneration());
            assertEquals(
                    ZLinkFrameworkRuntimeState.SERVING,
                    ZLinkFrameworkRuntimeTestAccess.state(runtime));
            assertEquals(
                    1,
                    await(backend.repository.listMeshNodes("other", ZLinkPageRequest.firstPage()))
                            .items()
                            .size());
        }
    }

    private static Stream<Arguments> backends() {
        return IntStream.rangeClosed(1, ZLinkTestRepeat.count(100))
                .boxed()
                .flatMap(
                        repetition ->
                                Stream.of(
                                        Arguments.of(false, repetition),
                                        Arguments.of(true, repetition)));
    }

    private static void assertReleaseWait(
            ZLinkLocationRepository repository, ZLinkMeshNodeDescriptor descriptor) {
        var failure =
                assertThrows(
                        Exception.class,
                        () -> await(repository.updateMeshNode(descriptor, FIXED_RID_NEW_CLAIM)));
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                assertInstanceOf(
                                ZLinkFrameworkException.class,
                                failure instanceof ExecutionException
                                        ? failure.getCause()
                                        : failure)
                        .kind());
    }

    private static ZLinkMeshNodeDescriptor withOwner(
            ZLinkMeshNodeDescriptor original, ZLinkLocationOwnerToken owner) {
        return new ZLinkMeshNodeDescriptor(
                original.meshName(),
                original.rid(),
                original.lifecycleGeneration(),
                original.descriptorRevision() + 1,
                original.endpoint(),
                original.channelWeights(),
                original.applicationVersion(),
                original.objectCapabilities(),
                original.objectRole(),
                original.entrySpotId(),
                original.placementWeight(),
                original.capacity(),
                original.activationConcurrency(),
                original.maintenanceWave(),
                original.state(),
                original.securityIdentity(),
                owner.ownerId(),
                owner.leaseGeneration(),
                original.updatedAt());
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(30, TimeUnit.SECONDS);
    }

    private static final class Backend {
        final AtomicLong monotonicNanos = new AtomicLong();
        final ZLinkMonotonicClock clock =
                new ZLinkMonotonicClock(Instant.parse("2026-11-06T00:00:00Z"), monotonicNanos::get);
        final AtomicBoolean pause = new AtomicBoolean();
        final CompletableFuture<Void> paused = new CompletableFuture<>();
        final CompletableFuture<Void> resume = new CompletableFuture<>();
        final List<ZLinkDescriptorWriteIntent> intents = new CopyOnWriteArrayList<>();
        final ZLinkLocationStore store;
        final ZLinkLocationRepository repository;
        final ZLinkLocationRepository publisherRepository;

        java.util.function.BiFunction<
                        ZLinkMeshNodeDescriptor,
                        ZLinkDescriptorWriteIntent,
                        CompletionStage<
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkLocationWriteResult>>
                publication;
        Runnable afterRemove;

        Backend(boolean provider) {
            if (provider) {
                var inner =
                        systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                                .create(clock);
                store =
                        new ZLinkLocationStore() {
                            @Override
                            public CompletionStage<ZLinkStoreReadResult> read(
                                    ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
                                return inner.read(key, cancellation);
                            }

                            @Override
                            public CompletionStage<ZLinkStoreWriteResult> write(
                                    ZLinkStoreWriteRequest request,
                                    ZLinkStoreCancellation cancellation) {
                                if (request.conditions().stream()
                                                .anyMatch(
                                                        condition ->
                                                                condition
                                                                                instanceof
                                                                                ZLinkStoreMissingCondition
                                                                                        missing
                                                                        && missing.key()
                                                                                .value()
                                                                                .startsWith(
                                                                                        "mesh-node\0"))
                                        && pause.compareAndSet(true, false)) {
                                    paused.complete(null);
                                    return resume.thenCompose(
                                            ignored -> inner.write(request, cancellation));
                                }
                                return inner.write(request, cancellation);
                            }

                            @Override
                            public CompletionStage<ZLinkStoreScanResult> scan(
                                    ZLinkStoreScanRequest request,
                                    ZLinkStoreCancellation cancellation) {
                                return inner.scan(request, cancellation);
                            }
                        };
                repository =
                        new ZLinkProviderLocationRepository(
                                store, monotonicNanos::get, RELEASE_WAIT);
            } else {
                var memory =
                        new ZLinkInMemoryLocationRepository(
                                clock, monotonicNanos::get, RELEASE_WAIT);
                store = memory;
                repository = memory;
            }
            publisherRepository =
                    (ZLinkLocationRepository)
                            Proxy.newProxyInstance(
                                    ZLinkLocationRepository.class.getClassLoader(),
                                    new Class<?>[] {ZLinkLocationRepository.class},
                                    (proxy, method, arguments) -> {
                                        if (method.getName().equals("updateMeshNode")) {
                                            if (publication != null) {
                                                var overridden =
                                                        publication.apply(
                                                                (ZLinkMeshNodeDescriptor)
                                                                        arguments[0],
                                                                (ZLinkDescriptorWriteIntent)
                                                                        arguments[1]);
                                                if (overridden != null) return overridden;
                                            }
                                            intents.add((ZLinkDescriptorWriteIntent) arguments[1]);
                                            // The in-memory read and mutation share one lane turn.
                                            // Pause before
                                            // that turn; the provider can pause at the actual
                                            // Missing CAS.
                                            if (!provider && pause.compareAndSet(true, false)) {
                                                paused.complete(null);
                                                return resume.thenCompose(
                                                        ignored ->
                                                                repository.updateMeshNode(
                                                                        (ZLinkMeshNodeDescriptor)
                                                                                arguments[0],
                                                                        (ZLinkDescriptorWriteIntent)
                                                                                arguments[1]));
                                            }
                                        }
                                        try {
                                            var result = method.invoke(repository, arguments);
                                            if (method.getName().equals("removeMeshNode")
                                                    && afterRemove != null) {
                                                return ((CompletionStage<?>) result)
                                                        .whenComplete(
                                                                (v, failure) -> afterRemove.run());
                                            }
                                            return result;
                                        } catch (InvocationTargetException failure) {
                                            throw failure.getCause();
                                        }
                                    });
        }

        ZLinkFrameworkRuntime start(ZLinkLocationRepository target) throws Exception {
            return start(target, false);
        }

        ZLinkFrameworkRuntime start(ZLinkLocationRepository target, boolean otherMesh)
                throws Exception {
            return start(target, otherMesh, Duration.ofSeconds(2));
        }

        ZLinkFrameworkRuntime start(
                ZLinkLocationRepository target, boolean otherMesh, Duration renewTimeout)
                throws Exception {
            var options = new DefaultZLinkFrameworkOptions();
            options.addLocationStore(store);
            options.configureLocations().setOwnerLeaseTtl(Duration.ofHours(1));
            options.configureLocations().setOwnerLeaseRenewInterval(Duration.ofMinutes(10));
            options.configureLocations().setOwnerLeaseRenewTimeout(renewTimeout);
            options.configureLocations().setOwnerIsolationTimeout(Duration.ofHours(2));
            options.configureLocations().setPollingInterval(Duration.ofHours(1));
            options.addRouteMesh("game")
                    .listen("inproc://recovery-" + UUID.randomUUID())
                    .setRoutingId(RoutingId.from("recovery"));
            if (otherMesh)
                options.addRouteMesh("other")
                        .listen("inproc://other-" + UUID.randomUUID())
                        .setRoutingId(RoutingId.from("other"));
            var runtime =
                    ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                            options,
                            new ZLinkJavaBackendAdapterFactory(),
                            ZLinkHandlerActivator.reflection(),
                            null,
                            new ZLinkFrameworkRuntimeTestAccess.Construction()
                                    .locationStores(
                                            ZLinkRegisteredLocationStores.fromUnified(target)));
            await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
            return runtime;
        }

        void elapse(Duration duration) {
            monotonicNanos.addAndGet(duration.toNanos());
        }

        /** Serves a host whose RID still has the descriptor of an owner with an ended lease. */
        void serveAfterReleaseWait(ZLinkFrameworkRuntime runtime) throws Exception {
            assertEquals(
                    ZLinkFrameworkRuntimeState.PREPARING,
                    ZLinkFrameworkRuntimeTestAccess.state(runtime));
            elapse(RELEASE_WAIT);
            serve(runtime);
        }

        void serve(ZLinkFrameworkRuntime runtime) throws Exception {
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
            assertEquals(
                    ZLinkFrameworkRuntimeState.SERVING,
                    ZLinkFrameworkRuntimeTestAccess.state(runtime));
        }

        ZLinkMeshNodeDescriptor descriptor() throws Exception {
            var rows =
                    await(repository.listMeshNodes("game", ZLinkPageRequest.firstPage())).items();
            assertEquals(1, rows.size());
            return rows.getFirst();
        }
    }
}
