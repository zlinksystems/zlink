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
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimStoreChanged;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.testing.ZLinkReplaceableStore;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

/** A running host publishes its nodes again after its Store was replaced (§5.1). */
final class ZLinkStoreRejoinTest {
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void theSameNodeIsPublishedUnderTheNewOwnerId(boolean fixedRid) {
        var store = new ZLinkReplaceableStore();
        try (var host = start(store, fixedRid)) {
            var original = descriptors(store).getFirst();
            store.empty();
            assertTrue(renew(host));

            var published = descriptors(store).getFirst();
            assertEquals(original.rid(), published.rid());
            assertEquals(original.lifecycleGeneration(), published.lifecycleGeneration());
            assertNotEquals(original.ownerId(), published.ownerId());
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
                        if (isFormat && holdFormat.compareAndSet(true, false)) {
                            return result.thenCompose(
                                    written -> {
                                        formatCommitted.complete(null);
                                        return releaseFormat.thenApply(ignored -> written);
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
