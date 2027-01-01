/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreValue;
import systems.zlink.framework.locationprovider.ZLinkStoreVersion;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteConflict;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservationRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserved;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimStoreChanged;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRecordCodec;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreId;
import systems.zlink.framework.testing.ZLinkReplaceableStore;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/** A running host publishes its nodes again after its Store was replaced (§5.1). */
final class ZLinkStoreRejoinTest {
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void theSameNodeIsPublishedUnderTheNewOwnerId(boolean fixedRid) {
        var store = new ZLinkReplaceableStore();
        try (var host = start(store, fixedRid)) {
            var original = descriptors(store).getFirst();
            assertEquals(
                    original.ownerId(),
                    ZLinkFrameworkRuntimeTestAccess.meshNode(host, "game")
                            .localSessionOwner()
                            .orElseThrow()
                            .ownerId());
            store.empty();
            assertTrue(renew(host));

            var published = descriptors(store).getFirst();
            assertEquals(original.rid(), published.rid());
            assertEquals(original.lifecycleGeneration(), published.lifecycleGeneration());
            assertNotEquals(original.ownerId(), published.ownerId());
            assertEquals(
                    published.ownerId(),
                    ZLinkFrameworkRuntimeTestAccess.meshNode(host, "game")
                            .localSessionOwner()
                            .orElseThrow()
                            .ownerId());
            assertEquals(
                    ZLinkFrameworkRuntimeState.SERVING,
                    ZLinkFrameworkRuntimeTestAccess.state(host));
            assertTrue(ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(host));
        }
    }

    /** The own row names an OwnerId that this process gave up, so its lease is not waited for. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aStoreThatWentBackKeepsTheOwnRowUntilTheNodeReplacesIt(boolean fixedRid) {
        var store = new ZLinkReplaceableStore();
        var repository = new ZLinkProviderLocationRepository(store);
        try (var host = start(store, repository, fixedRid)) {
            var original = descriptors(store).getFirst();
            var counter =
                    new ZLinkStorePut(
                            new ZLinkStoreKey("zlink:v11:owner-counter"),
                            "1".getBytes(StandardCharsets.UTF_8),
                            null);
            await(
                    store.write(
                            new ZLinkStoreWriteRequest(List.of(), List.of(counter)), () -> false));
            // This process learns of it the next time it reads the counter.
            await(repository.claimOwnerLease("somebody", Duration.ofHours(1)));
            awaitAdmissionUnderAnotherOwnerId(host, original.ownerId());

            assertEquals(1, descriptors(store).size());
            var published = descriptors(store).getFirst();
            assertEquals(original.rid(), published.rid());
            assertNotEquals(original.ownerId(), published.ownerId());
            assertTrue(ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(host));
        }
    }

    /** A rejoin while an earlier owner's publication finishes must publish the new owner. */
    @Test
    void aRejoinWhileAnEarlierPublicationRunsPublishesTheNewOwner() {
        var store = new ZLinkReplaceableStore();
        var repository = new ZLinkProviderLocationRepository(store);
        var firstEntered = new CompletableFuture<Void>();
        var releaseFirst = new CompletableFuture<Void>();
        var publications = new java.util.concurrent.atomic.AtomicInteger();
        var publishedOwners = new java.util.ArrayList<String>();
        var now = new AtomicLong(100);
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(repository),
                        "initial-owner",
                        Duration.ofHours(1),
                        Duration.ofMinutes(10),
                        Duration.ofSeconds(30),
                        now::get,
                        new ZLinkLocationFirstHeartbeatTest.RecordingScheduler(),
                        new ZLinkStateLane(Runnable::run))) {
            runtime.awaitDescriptorPublication();
            runtime.setOwnerLeaseRecoveryListener(
                    published -> {
                        var owner = runtime.descriptorPublicationOwnerToken();
                        int call = publications.incrementAndGet();
                        if (call == 1) {
                            firstEntered.complete(null);
                            return releaseFirst;
                        }
                        publishedOwners.add(owner.ownerId());
                        runtime.descriptorPublished(owner);
                        return CompletableFuture.completedFuture(null);
                    });
            await(runtime.start(RoutingId.from("node")));
            var firstOwner = runtime.ownerId();

            var first = runtime.publishWithStartupOwnerLease();
            await(firstEntered);

            regressOwnerCounter(store, repository);
            var secondOwner = runtime.ownerId();
            assertNotEquals(firstOwner, secondOwner);
            assertFalse(runtime.isOwnerAdmissionOpen());

            var rejoined = runtime.renewOwnerLeaseOnce();
            releaseFirst.complete(null);
            await(first);
            assertTrue(await(rejoined));
            assertEquals(2, publications.get());
            assertEquals(List.of(secondOwner), publishedOwners);
            assertTrue(runtime.isOwnerAdmissionOpen());
        } finally {
            releaseFirst.complete(null);
        }
    }

    /** A counter that went back issues its generations again, so that claim takes no lease. */
    @Test
    void aClaimThatSeesTheStoreGoBackWritesNoLease() {
        var store = new ZLinkReplaceableStore();
        var repository = new ZLinkProviderLocationRepository(store);
        await(repository.readOrCreateStoreId(() -> false));
        assertInstanceOf(
                ZLinkOwnerLeaseClaimed.class,
                await(repository.claimOwnerLease("first", Duration.ofHours(1))));
        var counter =
                new ZLinkStorePut(
                        new ZLinkStoreKey("zlink:v11:owner-counter"),
                        "1".getBytes(StandardCharsets.UTF_8),
                        null);
        await(store.write(new ZLinkStoreWriteRequest(List.of(), List.of(counter)), () -> false));

        assertInstanceOf(
                ZLinkOwnerLeaseClaimStoreChanged.class,
                await(repository.claimOwnerLease("second", Duration.ofHours(1))));
        assertInstanceOf(
                ZLinkOwnerLeaseMissing.class,
                await(new ZLinkProviderLocationRepository(store).readOwnerLease("second")));
    }

    /** An automatic RID is not worth a wait, so the host does not take over an ended node. */
    @Test
    void anAutomaticRidIsNotTakenBackFromAnEndedNode() {
        var store = new ZLinkReplaceableStore();
        try (var host = start(store, false)) {
            var original = descriptors(store).getFirst();
            store.empty();
            var others = new ZLinkProviderLocationRepository(store);
            var other = publishOtherNode(others, original);
            await(
                    others.releaseOwnerLease(
                            new ZLinkLocationOwnerToken(other.ownerId(), other.leaseGeneration())));

            renew(host);
            assertEquals(List.of(other), descriptors(store));
            assertEquals(
                    ZLinkFrameworkRuntimeState.ERROR, ZLinkFrameworkRuntimeTestAccess.state(host));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aRidThatAnotherNodeTookKeepsAdmissionClosed(boolean fixedRid) {
        var store = new ZLinkReplaceableStore();
        try (var host = start(store, fixedRid)) {
            var original = descriptors(store).getFirst();
            store.empty();
            var others = new ZLinkProviderLocationRepository(store);
            var other = publishOtherNode(others, original);

            renew(host);
            assertEquals(List.of(other), descriptors(store));
            assertFalse(ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(host));
            assertEquals(
                    fixedRid
                            ? ZLinkFrameworkRuntimeState.SERVING
                            : ZLinkFrameworkRuntimeState.ERROR,
                    ZLinkFrameworkRuntimeTestAccess.state(host));

            // The other node ends. Only a host that owns a fixed RID may take it back.
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    await(
                            others.removeMeshNode(
                                    new ZLinkMeshNodeDescriptorKey(other.meshName(), other.rid()),
                                    new ZLinkLocationOwnerToken(
                                            other.ownerId(), other.leaseGeneration()))));
            renew(host);
            assertEquals(fixedRid ? 1 : 0, descriptors(store).size());
            assertEquals(fixedRid, ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(host));
        }
    }

    /** The host renews after a format Put committed whose reply arrived after renew timeout. */
    @Test
    void aDelayedFormatReplyTimesOutAndTheNextAttemptContinues() {
        var backing = new ZLinkReplaceableStore();
        var holdFormat = new java.util.concurrent.atomic.AtomicBoolean();
        var formatCommitted = new CompletableFuture<Void>();
        var releaseFormat = new CompletableFuture<Void>();
        var formatKey = new ZLinkStoreKey("zlink:v12:format");
        var store =
                new systems.zlink.framework.locationprovider.ZLinkLocationStore() {
                    @Override
                    public CompletionStage<
                                    systems.zlink.framework.locationprovider.ZLinkStoreReadResult>
                            read(
                                    ZLinkStoreKey key,
                                    systems.zlink.framework.locationprovider.ZLinkStoreCancellation
                                            cancellation) {
                        return backing.read(key, cancellation);
                    }

                    @Override
                    public CompletionStage<
                                    systems.zlink.framework.locationprovider.ZLinkStoreWriteResult>
                            write(
                                    ZLinkStoreWriteRequest request,
                                    systems.zlink.framework.locationprovider.ZLinkStoreCancellation
                                            cancellation) {
                        boolean isFormat =
                                request.mutations().stream()
                                        .anyMatch(
                                                mutation ->
                                                        mutation instanceof ZLinkStorePut put
                                                                && put.key().equals(formatKey));
                        var result = backing.write(request, cancellation);
                        if (isFormat && holdFormat.get()) {
                            return result.thenCompose(
                                    written -> {
                                        if (written instanceof ZLinkStoreWriteApplied
                                                && holdFormat.compareAndSet(true, false)) {
                                            formatCommitted.complete(null);
                                            return releaseFormat.thenApply(ignored -> written);
                                        }
                                        return CompletableFuture.completedFuture(written);
                                    });
                        }
                        return result;
                    }

                    @Override
                    public CompletionStage<
                                    systems.zlink.framework.locationprovider.ZLinkStoreScanResult>
                            scan(
                                    systems.zlink.framework.locationprovider.ZLinkStoreScanRequest
                                            request,
                                    systems.zlink.framework.locationprovider.ZLinkStoreCancellation
                                            cancellation) {
                        return backing.scan(request, cancellation);
                    }
                };
        var repository = new ZLinkProviderLocationRepository(store);
        try (var host = start(store, repository, true, Duration.ofMillis(150))) {
            backing.empty();
            holdFormat.set(true);
            assertFalse(renew(host));
            assertTrue(formatCommitted.isDone());
            assertFalse(ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(host));
            var stored =
                    assertInstanceOf(
                            systems.zlink.framework.locationprovider.ZLinkStoreReadFound.class,
                            await(backing.read(formatKey, () -> false)));
            assertEquals(
                    "single-store", new String(stored.value().bytes(), StandardCharsets.UTF_8));

            assertTrue(renew(host));
            assertTrue(ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(host));
        } finally {
            releaseFormat.complete(null);
        }
    }

    /** A Store regression ends the right before the state lane runs its cleanup turn. */
    @Test
    void aStoreThatWentBackEndsAdmissionBeforeItsLaneTurnRuns() {
        var store = new ZLinkReplaceableStore();
        var repository = new ZLinkProviderLocationRepository(store);
        try (var host = start(store, repository, true)) {
            var runtime = ZLinkFrameworkRuntimeTestAccess.locationRuntime(host);
            assertTrue(runtime.isOwnerAdmissionOpen());
            var laneHeld = new CompletableFuture<Void>();
            var releaseLane = new CompletableFuture<Void>();
            var held =
                    runtime.stateLane.runAsync(
                            () -> {
                                laneHeld.complete(null);
                                releaseLane.join();
                                return null;
                            });
            try {
                await(laneHeld);
                var counter =
                        new ZLinkStorePut(
                                new ZLinkStoreKey("zlink:v11:owner-counter"),
                                "1".getBytes(StandardCharsets.UTF_8),
                                null);
                await(
                        store.write(
                                new ZLinkStoreWriteRequest(List.of(), List.of(counter)),
                                () -> false));
                await(repository.claimOwnerLease("somebody", Duration.ofHours(1)));
                assertFalse(
                        runtime.isOwnerAdmissionOpen(),
                        "the regression must close the right before the lane turn runs");
            } finally {
                releaseLane.complete(null);
                await(held);
            }
        }
    }

    /** Losing the owner lease right before auto-connect recovery leaves the host Serving (§5). */
    @Test
    void losingOwnerLeaseBeforeAutoConnectRecoveryLeavesHostServing() {
        var backing = new ZLinkReplaceableStore();
        var dropLeaseOnDescriptorWrite = new AtomicBoolean();
        var repositoryRef =
                new java.util.concurrent.atomic.AtomicReference<ZLinkProviderLocationRepository>();
        var runtimeRef = new java.util.concurrent.atomic.AtomicReference<ZLinkLocationRuntime>();
        var store =
                new ControlledProviderStore(
                        backing,
                        null,
                        (request, cancellation) -> {
                            boolean isDescriptorPut =
                                    request.mutations().stream()
                                            .anyMatch(
                                                    mutation ->
                                                            mutation instanceof ZLinkStorePut put
                                                                    && put.key()
                                                                            .value()
                                                                            .contains("mesh-node"));
                            if (!isDescriptorPut
                                    || !dropLeaseOnDescriptorWrite.compareAndSet(true, false)) {
                                return null;
                            }
                            return backing.write(request, cancellation)
                                    .thenApply(
                                            written -> {
                                                var token =
                                                        runtimeRef
                                                                .get()
                                                                .descriptorPublicationOwnerToken();
                                                await(
                                                        new ZLinkProviderLocationRepository(backing)
                                                                .releaseOwnerLease(token));
                                                await(
                                                        repositoryRef
                                                                .get()
                                                                .readOwnerLease(token.ownerId()));
                                                return written;
                                            });
                        });
        var repository = new ZLinkProviderLocationRepository(store);
        repositoryRef.set(repository);
        try (var host = start(store, repository, true, Duration.ofSeconds(30))) {
            runtimeRef.set(ZLinkFrameworkRuntimeTestAccess.locationRuntime(host));
            backing.empty();
            dropLeaseOnDescriptorWrite.set(true);

            assertFalse(renew(host));
            assertEquals(
                    ZLinkFrameworkRuntimeState.SERVING,
                    ZLinkFrameworkRuntimeTestAccess.state(host));
            assertTrue(renew(host));
            assertTrue(ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(host));
        }
    }

    /**
     * A stale rejoin StoreChanged must not erase a newer Store lease or record a failure (§5.1).
     */
    @Test
    void aStaleRejoinStoreChangeDoesNotEraseANewerStoreLease() {
        var backing = new ZLinkReplaceableStore();
        var repository = new ZLinkProviderLocationRepository(backing);
        var runZeroDelayImmediately = new AtomicBoolean();
        var scheduledHeartbeat = new java.util.concurrent.atomic.AtomicReference<Runnable>();
        var newerRejoinOwner = new java.util.concurrent.atomic.AtomicReference<String>();
        var recoveryCalls = new java.util.concurrent.atomic.AtomicInteger();
        var runtimeRef = new java.util.concurrent.atomic.AtomicReference<ZLinkLocationRuntime>();
        var now = new AtomicLong(100);
        var delegateScheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        var scheduler =
                new java.util.concurrent.ScheduledThreadPoolExecutor(1) {
                    @Override
                    public java.util.concurrent.ScheduledFuture<?> schedule(
                            Runnable command, long delay, TimeUnit unit) {
                        if (delay == 0L && runZeroDelayImmediately.compareAndSet(true, false)) {
                            scheduledHeartbeat.set(command);
                            return delegateScheduler.schedule(() -> {}, delay, unit);
                        }
                        return delegateScheduler.schedule(command, delay, unit);
                    }
                };
        var lane =
                new ZLinkStateLane(
                        task -> {
                            task.run();
                            Runnable heartbeat = scheduledHeartbeat.getAndSet(null);
                            if (heartbeat != null) {
                                heartbeat.run();
                            }
                        });
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(repository),
                        "initial-owner",
                        Duration.ofHours(1),
                        Duration.ofMinutes(10),
                        Duration.ofSeconds(30),
                        now::get,
                        scheduler,
                        lane)) {
            runtimeRef.set(runtime);
            runtime.awaitDescriptorPublication();
            runtime.setOwnerLeaseRecoveryListener(
                    published -> {
                        var owner = runtime.descriptorPublicationOwnerToken();
                        if (recoveryCalls.incrementAndGet() == 1) {
                            newerRejoinOwner.set(owner.ownerId());
                        }
                        runtime.descriptorPublished(owner);
                        return CompletableFuture.completedFuture(null);
                    });
            await(runtime.start(RoutingId.from("node")));
            await(runtime.publishWithStartupOwnerLease());
            assertTrue(runtime.isOwnerAdmissionOpen());
            recoveryCalls.set(0);
            newerRejoinOwner.set(null);

            // Advance the observed owner counter so the emptied Store shows a rollback.
            await(repository.claimOwnerLease("other-1", Duration.ofHours(1)));
            backing.empty();
            var other = new ZLinkProviderLocationRepository(backing);
            var nextStoreId = await(other.readOrCreateStoreId(() -> false));
            await(other.convertStoreFormat(nextStoreId, () -> false));
            await(other.claimOwnerLease("other-2", Duration.ofHours(1)));

            runZeroDelayImmediately.set(true);
            await(runtime.renewOwnerLeaseOnce());

            assertFalse(
                    runZeroDelayImmediately.get(),
                    "renewSoonCore must have run a newer rejoin during the stale attempt");
            assertEquals(
                    newerRejoinOwner.get(),
                    runtime.ownerId(),
                    "stale rejoin StoreChanged must not replace the newer Store lease");
            assertEquals(
                    1,
                    recoveryCalls.get(),
                    "stale rejoin must not trigger a second recovery after the newer rejoin");
            assertTrue(
                    runtime.isOwnerAdmissionOpen(),
                    "stale rejoin StoreChanged must keep the newer Store lease open");
            assertEquals(
                    null,
                    runtime.lastError(),
                    "superseded rejoin must not record a renewal failure");
            assertTrue(await(runtime.renewOwnerLeaseOnce()));
            assertTrue(runtime.isOwnerAdmissionOpen());
        }
    }

    /** A late storeWentBack from the old Store must not erase a newer Store lease (§5.1). */
    @Test
    void aLateStoreWentBackDoesNotEraseANewerStoreLease() {
        var backing = new ZLinkReplaceableStore();
        var delegate = new ZLinkProviderLocationRepository(backing);
        var deferWentBack = new AtomicBoolean();
        var deferredWentBack = new java.util.concurrent.atomic.AtomicReference<Runnable>();
        var wrappedRepo =
                (ZLinkLocationRepository)
                        java.lang.reflect.Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if ("observeStore".equals(method.getName())
                                            && args != null
                                            && args.length == 1
                                            && args[0] != null) {
                                        var targetObserver = args[0];
                                        var observerClass = method.getParameterTypes()[0];
                                        var wrappedObserver =
                                                java.lang.reflect.Proxy.newProxyInstance(
                                                        observerClass.getClassLoader(),
                                                        new Class<?>[] {observerClass},
                                                        (op, om, oargs) -> {
                                                            if ("storeWentBack".equals(om.getName())
                                                                    && deferWentBack.compareAndSet(
                                                                            true, false)) {
                                                                deferredWentBack.set(
                                                                        () -> {
                                                                            try {
                                                                                om.invoke(
                                                                                        targetObserver,
                                                                                        oargs);
                                                                            } catch (
                                                                                    ReflectiveOperationException
                                                                                            e) {
                                                                                throw new AssertionError(
                                                                                        e);
                                                                            }
                                                                        });
                                                                return null;
                                                            }
                                                            return om.invoke(targetObserver, oargs);
                                                        });
                                        return method.invoke(delegate, wrappedObserver);
                                    }
                                    return method.invoke(delegate, args);
                                });
        var now = new AtomicLong(100);
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(wrappedRepo),
                        "initial-owner",
                        Duration.ofHours(1),
                        Duration.ofMinutes(10),
                        Duration.ofSeconds(30),
                        now::get,
                        new ZLinkLocationFirstHeartbeatTest.RecordingScheduler(),
                        new ZLinkStateLane(Runnable::run))) {
            runtime.awaitDescriptorPublication();
            runtime.setOwnerLeaseRecoveryListener(
                    published -> {
                        var owner = runtime.descriptorPublicationOwnerToken();
                        runtime.descriptorPublished(owner);
                        return CompletableFuture.completedFuture(null);
                    });
            await(runtime.start(RoutingId.from("node")));
            await(runtime.publishWithStartupOwnerLease());
            assertTrue(runtime.isOwnerAdmissionOpen());

            await(delegate.claimOwnerLease("other-1", Duration.ofHours(1)));
            backing.empty();
            await(
                    new ZLinkProviderLocationRepository(backing)
                            .claimOwnerLease("other-2", Duration.ofHours(1)));

            deferWentBack.set(true);
            await(delegate.claimOwnerLease("probe", Duration.ofHours(1)));
            assertTrue(
                    deferredWentBack.get() != null,
                    "storeWentBack callback must have been deferred");

            assertTrue(await(runtime.renewOwnerLeaseOnce()));
            String rejoinedOwner = runtime.ownerId();
            assertTrue(runtime.isOwnerAdmissionOpen());

            deferredWentBack.get().run();

            assertEquals(
                    rejoinedOwner,
                    runtime.ownerId(),
                    "late storeWentBack from the old Store must not replace the new Store");
            assertTrue(
                    runtime.isOwnerAdmissionOpen(),
                    "late storeWentBack from the old Store must keep admission open");
            assertTrue(await(runtime.renewOwnerLeaseOnce()));
        }
    }

    /**
     * A late storeWentBack state-lane turn after right.storeReplaced must not erase a newer Store.
     */
    @Test
    void aLateStoreWentBackLaneTurnDoesNotEraseANewerStoreLease() {
        var backing = new ZLinkReplaceableStore();
        var repository = new ZLinkProviderLocationRepository(backing);
        var rejoinAfterRightReplaced = new AtomicBoolean();
        var rejoinedOwner = new java.util.concurrent.atomic.AtomicReference<String>();
        var runtimeRef = new java.util.concurrent.atomic.AtomicReference<ZLinkLocationRuntime>();
        var now = new AtomicLong(100);
        var lane =
                new ZLinkStateLane(
                        task -> {
                            task.run();
                            if (rejoinAfterRightReplaced.compareAndSet(true, false)) {
                                // Runs right after right.storeReplaced() and before storeWentBack
                                // posts forgetStoreCore() onto the state lane.
                                var runtime = runtimeRef.get();
                                assertTrue(await(runtime.renewOwnerLeaseOnce()));
                                rejoinedOwner.set(runtime.ownerId());
                                assertTrue(runtime.isOwnerAdmissionOpen());
                            }
                        });
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(repository),
                        "initial-owner",
                        Duration.ofHours(1),
                        Duration.ofMinutes(10),
                        Duration.ofSeconds(30),
                        now::get,
                        new ZLinkLocationFirstHeartbeatTest.RecordingScheduler(),
                        lane)) {
            runtimeRef.set(runtime);
            runtime.awaitDescriptorPublication();
            runtime.setOwnerLeaseRecoveryListener(
                    published -> {
                        var owner = runtime.descriptorPublicationOwnerToken();
                        runtime.descriptorPublished(owner);
                        return CompletableFuture.completedFuture(null);
                    });
            await(runtime.start(RoutingId.from("node")));
            await(runtime.publishWithStartupOwnerLease());
            assertTrue(runtime.isOwnerAdmissionOpen());

            await(repository.claimOwnerLease("other-1", Duration.ofHours(1)));
            backing.empty();
            await(
                    new ZLinkProviderLocationRepository(backing)
                            .claimOwnerLease("other-2", Duration.ofHours(1)));

            rejoinAfterRightReplaced.set(true);
            await(repository.claimOwnerLease("probe", Duration.ofHours(1)));

            assertFalse(
                    rejoinAfterRightReplaced.get(),
                    "rejoin must have completed before storeWentBack posted its lane turn");
            assertEquals(
                    rejoinedOwner.get(),
                    runtime.ownerId(),
                    "late storeWentBack lane turn must not erase the newer Store lease");
            assertTrue(
                    runtime.isOwnerAdmissionOpen(),
                    "late storeWentBack lane turn must keep admission open");
            assertTrue(await(runtime.renewOwnerLeaseOnce()));
        }
    }

    /** A late Store ID reply after the deadline keeps the new lease, object, Store ID, writer. */
    @Test
    void aLateStoreIdReplyAfterDeadlineDoesNotReplaceNewLeaseOrObjectOrWriter() {
        var backing = new ZLinkReplaceableStore();
        var storeIdKey = new ZLinkStoreKey("store-id");
        var holdNextStoreIdRead = new AtomicBoolean();
        var firstReadEntered = new CompletableFuture<Void>();
        var releaseFirstRead = new CompletableFuture<ZLinkStoreReadResult>();
        var store =
                new ControlledProviderStore(
                        backing,
                        (key, cancellation) -> {
                            if (key.equals(storeIdKey)
                                    && holdNextStoreIdRead.compareAndSet(true, false)) {
                                firstReadEntered.complete(null);
                                return releaseFirstRead;
                            }
                            return null;
                        },
                        null);
        var repository = new ZLinkProviderLocationRepository(store);
        var now = new AtomicLong(100);
        var renewTimeout = Duration.ofSeconds(30);
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(repository),
                        "initial-owner",
                        Duration.ofHours(1),
                        Duration.ofMinutes(10),
                        renewTimeout,
                        now::get,
                        scheduler,
                        new ZLinkStateLane(Runnable::run))) {
            await(runtime.start(RoutingId.from("node")));
            var oldStoreId = readStoreId(backing);

            // Force forgetStoreCore so the next renewal starts with no remembered Store ID.
            regressOwnerCounter(backing, repository);
            assertFalse(runtime.isOwnerAdmissionOpen());

            holdNextStoreIdRead.set(true);
            var timeout =
                    scheduler.nextTask(
                            task -> task.getDelay(TimeUnit.NANOSECONDS) == renewTimeout.toNanos());
            var expiredAttempt = runtime.renewOwnerLeaseOnce();
            await(firstReadEntered);
            now.addAndGet(renewTimeout.toNanos());
            await(timeout).run();
            assertFalse(await(expiredAttempt));

            // Rejoin against a fresh Store ID while the first read is still held.
            backing.empty();
            assertTrue(await(runtime.renewOwnerLeaseOnce()));
            var newStoreId = readStoreId(backing);
            assertNotEquals(oldStoreId, newStoreId);
            var newToken = runtime.currentOwnerToken();
            var newOwnerId = runtime.ownerId();
            var target = publishTarget(repository, newToken);
            var liveExecution =
                    ZLinkLocationStoreOutageTest.objectExecution(runtime, () -> true, () -> {});
            await(liveExecution.ready());
            liveExecution.check(true);

            backing.writes.clear();
            releaseFirstRead.complete(
                    new ZLinkStoreReadFound(
                            new ZLinkStoreValue(
                                    oldStoreId.bytes(),
                                    new ZLinkStoreVersion("old"),
                                    null,
                                    Instant.now())));

            assertEquals(List.of(), backing.writes, "expired attempt must not write to the Store");
            assertEquals(newToken, runtime.currentOwnerToken());
            assertTrue(runtime.isOwnerAdmissionOpen());
            assertFalse(liveExecution.discarded());
            liveExecution.check(true);

            // Confirm writer still holds the new lease.
            assertInstanceOf(ZLinkObjectReserved.class, reserveActor(repository, target, "actor1"));
            assertTrue(
                    ZLinkReplaceableStore.requires(
                            backing.writes.getLast(),
                            ZLinkOwnerLeaseRecordCodec.valueCondition(
                                    newToken.ownerId(), newToken.leaseGeneration())));

            // Confirm ZLinkLocationRuntime.storeId is still the new Store ID.
            await(repository.releaseOwnerLease(newToken));
            assertTrue(await(runtime.renewOwnerLeaseOnce()));
            assertEquals(
                    newOwnerId,
                    runtime.ownerId(),
                    "runtime Store ID must remain the new namespace");

            // Confirm ZLinkStoreObservation still tracks the new Store namespace.
            regressOwnerCounter(backing, repository);
            assertFalse(
                    runtime.isOwnerAdmissionOpen(),
                    "observation must still detect rollback on the new namespace");
        } finally {
            releaseFirstRead.complete(new ZLinkStoreReadMissing(Instant.now()));
        }
    }

    /** An expired rejoin attempt writes nothing when its held read finishes later. */
    @Test
    void anExpiredRejoinAttemptMakesNoStoreWritesWhenItsReadCompletes() {
        var backing = new ZLinkReplaceableStore();
        var storeIdKey = new ZLinkStoreKey("store-id");
        var holdNextStoreIdRead = new AtomicBoolean();
        var firstReadEntered = new CompletableFuture<Void>();
        var releaseFirstRead = new CompletableFuture<ZLinkStoreReadResult>();
        var store =
                new ControlledProviderStore(
                        backing,
                        (key, cancellation) -> {
                            if (key.equals(storeIdKey)
                                    && holdNextStoreIdRead.compareAndSet(true, false)) {
                                firstReadEntered.complete(null);
                                return releaseFirstRead;
                            }
                            return null;
                        },
                        null);
        var repository = new ZLinkProviderLocationRepository(store);
        var now = new AtomicLong(100);
        var renewTimeout = Duration.ofSeconds(30);
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(repository),
                        "initial-owner",
                        Duration.ofHours(1),
                        Duration.ofMinutes(10),
                        renewTimeout,
                        now::get,
                        scheduler,
                        new ZLinkStateLane(Runnable::run))) {
            await(runtime.start(RoutingId.from("node")));
            regressOwnerCounter(backing, repository);

            holdNextStoreIdRead.set(true);
            var timeout =
                    scheduler.nextTask(
                            task -> task.getDelay(TimeUnit.NANOSECONDS) == renewTimeout.toNanos());
            var expiredAttempt = runtime.renewOwnerLeaseOnce();
            await(firstReadEntered);
            now.addAndGet(renewTimeout.toNanos());
            await(timeout).run();
            assertFalse(await(expiredAttempt));

            backing.writes.clear();
            releaseFirstRead.complete(new ZLinkStoreReadMissing(Instant.now()));
            assertEquals(List.of(), backing.writes);
        } finally {
            releaseFirstRead.complete(new ZLinkStoreReadMissing(Instant.now()));
        }
    }

    /** Late claim or confirm answers must not revert the writer lease accepted by the runtime. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aLateClaimOrConfirmReplyDoesNotRevertTheWriterLease(boolean confirm) {
        var backing = new ZLinkReplaceableStore();
        var holdNextClaim = new AtomicBoolean();
        var holdNextConfirmWrite = new AtomicBoolean();
        var entered = new CompletableFuture<Void>();
        var releaseClaimWrite = new CompletableFuture<ZLinkStoreWriteResult>();
        var lateConfirmWrite = new CompletableFuture<ZLinkStoreWriteResult>();
        var store =
                new ControlledProviderStore(
                        backing,
                        null,
                        (request, cancellation) -> {
                            if (confirm
                                    && request.mutations().isEmpty()
                                    && holdNextConfirmWrite.compareAndSet(true, false)) {
                                var applied =
                                        assertInstanceOf(
                                                ZLinkStoreWriteApplied.class,
                                                await(backing.write(request, cancellation)));
                                entered.complete(null);
                                return lateConfirmWrite.thenApply(ignored -> applied);
                            }
                            var leasePut =
                                    request.mutations().stream()
                                            .filter(ZLinkStorePut.class::isInstance)
                                            .map(ZLinkStorePut.class::cast)
                                            .filter(
                                                    put ->
                                                            put.key()
                                                                    .value()
                                                                    .startsWith("owner-lease\0"))
                                            .findFirst()
                                            .orElse(null);
                            if (leasePut == null || !holdNextClaim.compareAndSet(true, false)) {
                                return null;
                            }
                            var committed =
                                    backing.write(request, cancellation).toCompletableFuture();
                            var applied =
                                    assertInstanceOf(
                                            ZLinkStoreWriteApplied.class, await(committed));
                            if (confirm) {
                                holdNextConfirmWrite.set(true);
                                return CompletableFuture.completedFuture(
                                        new ZLinkStoreWriteConflict(applied.storeNow()));
                            }
                            entered.complete(null);
                            return releaseClaimWrite.thenApply(ignored -> applied);
                        });
        var repository = new ZLinkProviderLocationRepository(store);
        var now = new AtomicLong(100);
        var renewTimeout = Duration.ofSeconds(30);
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(repository),
                        "initial-owner",
                        Duration.ofHours(1),
                        Duration.ofMinutes(10),
                        renewTimeout,
                        now::get,
                        scheduler,
                        new ZLinkStateLane(Runnable::run))) {
            await(runtime.start(RoutingId.from("node")));

            // Force a fresh OwnerId and hold its claim or confirm reply.
            regressOwnerCounter(backing, repository);
            holdNextClaim.set(true);
            var timeout =
                    scheduler.nextTask(
                            task -> task.getDelay(TimeUnit.NANOSECONDS) == renewTimeout.toNanos());
            var timedOutAttempt = runtime.renewOwnerLeaseOnce();
            await(entered);
            now.addAndGet(renewTimeout.toNanos());
            await(timeout).run();
            assertFalse(await(timedOutAttempt));

            // Rejoin on a fresh Store with a new OwnerId and token.
            backing.empty();
            assertTrue(await(runtime.renewOwnerLeaseOnce()));
            var newToken = runtime.currentOwnerToken();
            var target = publishTarget(repository, newToken);

            // Release the delayed claim or confirm reply carrying the old token.
            if (confirm) lateConfirmWrite.complete(null);
            else releaseClaimWrite.complete(null);

            assertEquals(newToken, runtime.currentOwnerToken());
            assertTrue(runtime.isOwnerAdmissionOpen());
            assertInstanceOf(
                    ZLinkObjectReserved.class, reserveActor(repository, target, "after-late"));
            assertTrue(
                    ZLinkReplaceableStore.requires(
                            backing.writes.getLast(),
                            ZLinkOwnerLeaseRecordCodec.valueCondition(
                                    newToken.ownerId(), newToken.leaseGeneration())));
        } finally {
            releaseClaimWrite.complete(null);
            lateConfirmWrite.complete(null);
        }
    }

    private static ZLinkStoreId readStoreId(ZLinkReplaceableStore store) {
        var found =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        await(store.read(new ZLinkStoreKey("store-id"), () -> false)));
        return ZLinkStoreId.of(found.value().bytes());
    }

    private static void regressOwnerCounter(
            ZLinkReplaceableStore store, ZLinkProviderLocationRepository repository) {
        var counter =
                new ZLinkStorePut(
                        new ZLinkStoreKey("zlink:v11:owner-counter"),
                        "1".getBytes(StandardCharsets.UTF_8),
                        null);
        await(store.write(new ZLinkStoreWriteRequest(List.of(), List.of(counter)), () -> false));
        await(repository.claimOwnerLease("rollback-probe", Duration.ofHours(1)));
    }

    private static ZLinkMeshNodeDescriptor publishTarget(
            ZLinkProviderLocationRepository repository, ZLinkLocationOwnerToken owner) {
        var node =
                ZLinkLocationDescriptorFixture.descriptor(
                        owner, "target-node", ZLinkPlacementObjectKind.USER_SPOT, 10);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                await(repository.updateMeshNode(node, ZLinkLocationWriteIntent.NEW_CLAIM))
                        .status());
        return node;
    }

    private static systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserveResult
            reserveActor(
                    ZLinkProviderLocationRepository repository,
                    ZLinkMeshNodeDescriptor node,
                    String actorId) {
        var owner = new ZLinkLocationOwnerToken(node.ownerId(), node.leaseGeneration());
        return await(
                repository.reserve(
                        new ZLinkObjectReservationRequest(
                                ZLinkPlacementObjectKind.ACTOR,
                                ZLinkAuthorityKeyCodec.actor(actorId),
                                "player",
                                systems.zlink.framework.testing.ZLinkTestCreationOperations.next(),
                                new ZLinkMeshNodeDescriptorKey(node.meshName(), node.rid()),
                                node.lifecycleGeneration(),
                                owner,
                                new ZLinkActorAuthorityPayloadCodec()
                                        .encode(
                                                ZLinkActorAuthorityPayloadCodec.State.CREATING,
                                                "player",
                                                actorId,
                                                node.entrySpotId().orElseThrow(),
                                                1,
                                                1,
                                                node.ownerId(),
                                                node.leaseGeneration(),
                                                node.meshName(),
                                                node.rid(),
                                                node.lifecycleGeneration()),
                                ZLinkPlacementCapacityBundle.actor(1)),
                        () -> false));
    }

    private static final class ControlledProviderStore implements ZLinkLocationStore {
        private final ZLinkLocationStore backing;
        volatile java.util.function.BiFunction<
                        ZLinkStoreKey,
                        ZLinkStoreCancellation,
                        CompletionStage<ZLinkStoreReadResult>>
                readHook;
        volatile java.util.function.BiFunction<
                        ZLinkStoreWriteRequest,
                        ZLinkStoreCancellation,
                        CompletionStage<ZLinkStoreWriteResult>>
                writeHook;

        ControlledProviderStore(
                ZLinkLocationStore backing,
                java.util.function.BiFunction<
                                ZLinkStoreKey,
                                ZLinkStoreCancellation,
                                CompletionStage<ZLinkStoreReadResult>>
                        readHook,
                java.util.function.BiFunction<
                                ZLinkStoreWriteRequest,
                                ZLinkStoreCancellation,
                                CompletionStage<ZLinkStoreWriteResult>>
                        writeHook) {
            this.backing = backing;
            this.readHook = readHook;
            this.writeHook = writeHook;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            var hook = readHook;
            if (hook != null) {
                var intercepted = hook.apply(key, cancellation);
                if (intercepted != null) return intercepted;
            }
            return backing.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            var hook = writeHook;
            if (hook != null) {
                var intercepted = hook.apply(request, cancellation);
                if (intercepted != null) return intercepted;
            }
            return backing.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                systems.zlink.framework.locationprovider.ZLinkStoreScanRequest request,
                ZLinkStoreCancellation cancellation) {
            return backing.scan(request, cancellation);
        }
    }

    private static ZLinkFrameworkRuntime start(ZLinkReplaceableStore store, boolean fixedRid) {
        return start(store, new ZLinkProviderLocationRepository(store), fixedRid);
    }

    private static ZLinkFrameworkRuntime start(
            ZLinkReplaceableStore store, ZLinkLocationRepository repository, boolean fixedRid) {
        return start(store, repository, fixedRid, Duration.ofSeconds(30));
    }

    private static ZLinkFrameworkRuntime start(
            systems.zlink.framework.locationprovider.ZLinkLocationStore store,
            ZLinkLocationRepository repository,
            boolean fixedRid,
            Duration renewTimeout) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.configureLocations().setOwnerLeaseTtl(Duration.ofHours(1));
        options.configureLocations().setOwnerLeaseRenewInterval(Duration.ofMinutes(10));
        options.configureLocations().setOwnerLeaseRenewTimeout(renewTimeout);
        options.configureLocations().setOwnerIsolationTimeout(Duration.ofHours(2));
        options.configureLocations().setPollingInterval(Duration.ofHours(1));
        var mesh = options.addRouteMesh("game").listen("inproc://rejoin-" + UUID.randomUUID());
        if (fixedRid) mesh.setRoutingId(RoutingId.from("rejoin"));
        var host =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .locationStores(
                                        ZLinkRegisteredLocationStores.fromUnified(repository)));
        return ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(host);
    }

    /** The host renews by itself here, at once and not after its interval. */
    private static void awaitAdmissionUnderAnotherOwnerId(
            ZLinkFrameworkRuntime host, String previousOwnerId) {
        var runtime = ZLinkFrameworkRuntimeTestAccess.locationRuntime(host);
        var rejoined = new CompletableFuture<Void>();
        runtime.addOwnerAdmissionListener(
                open -> {
                    if (open && !runtime.ownerId().equals(previousOwnerId)) rejoined.complete(null);
                });
        await(rejoined);
    }

    private static boolean renew(ZLinkFrameworkRuntime host) {
        return await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(host));
    }

    private static List<ZLinkMeshNodeDescriptor> descriptors(ZLinkReplaceableStore store) {
        return await(
                        new ZLinkProviderLocationRepository(store)
                                .listMeshNodes("game", ZLinkPageRequest.firstPage()))
                .items();
    }

    private static ZLinkMeshNodeDescriptor publishOtherNode(
            ZLinkLocationRepository store, ZLinkMeshNodeDescriptor taken) {
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                await(store.claimOwnerLease("other-owner", Duration.ofHours(1))))
                        .token();
        var other =
                new ZLinkMeshNodeDescriptor(
                        taken.meshName(),
                        taken.rid(),
                        taken.lifecycleGeneration() + 1,
                        1,
                        "inproc://other-" + UUID.randomUUID(),
                        taken.channelWeights(),
                        taken.applicationVersion(),
                        taken.objectCapabilities(),
                        taken.objectRole(),
                        taken.entrySpotId(),
                        taken.placementWeight(),
                        taken.capacity(),
                        taken.activationConcurrency(),
                        taken.maintenanceWave(),
                        taken.state(),
                        taken.securityIdentity(),
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        taken.updatedAt());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                await(store.updateMeshNode(other, ZLinkLocationWriteIntent.NEW_CLAIM)).status());
        return other;
    }

    private static <T> T await(CompletionStage<T> stage) {
        return stage.toCompletableFuture().copy().orTimeout(30, TimeUnit.SECONDS).join();
    }
}
