/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeStatus;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;
import systems.zlink.framework.testing.ZLinkMonotonicClock;
import systems.zlink.framework.testing.ZLinkReplaceableStore;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Verifies descriptor removal during shutdown: live leases with closed admission still remove their
 * descriptor, and late RENEW writes never recreate a removed descriptor.
 */
final class ZLinkObjectServerDescriptorPublisherTest {
    private static final String MESH = "game";
    private static final RoutingId NODE_RID = RoutingId.from("node-1");
    private static final Duration TTL = Duration.ofSeconds(30);
    private static final Duration RENEW_INTERVAL = Duration.ofSeconds(5);
    private static final Supplier<CompletionStage<Void>> LEASE_READ =
            () -> CompletableFuture.completedFuture(null);

    @Test
    void removeDeletesDescriptorWhileAdmissionIsClosedAndLeaseIsLive() throws Exception {
        var nanos = new AtomicLong();
        var backing =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        new ZLinkMonotonicClock(Instant.EPOCH, nanos::get));
        var repository = new ZLinkProviderLocationRepository(backing, nanos::get, Duration.ZERO);
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(repository),
                        TTL,
                        RENEW_INTERVAL)) {
            runtime.awaitDescriptorPublication();
            await(runtime.start(NODE_RID));
            var owner = runtime.descriptorPublicationOwnerToken();
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    await(
                                    repository.updateMeshNode(
                                            descriptor(owner), ZLinkLocationWriteIntent.NEW_CLAIM))
                            .status());
            assertTrue(runtime.holdsOwnerLease());
            assertFalse(runtime.isOwnerAdmissionOpen());
            assertEquals(1, descriptors(repository).size());

            await(publisher(repository, runtime).remove());

            assertEquals(List.of(), descriptors(repository));
        }
    }

    @Test
    void removeWaitsForInFlightRenewSoDescriptorIsNotRecreated() throws Exception {
        var nanos = new AtomicLong();
        var backing =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        new ZLinkMonotonicClock(Instant.EPOCH, nanos::get));
        var base = new ZLinkProviderLocationRepository(backing, nanos::get, Duration.ZERO);
        var store = new ControlledDescriptorStore(base);
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store), TTL, RENEW_INTERVAL)) {
            runtime.awaitDescriptorPublication();
            await(runtime.start(NODE_RID));
            var publisher = publisher(store, runtime);
            await(publisher.recoverAfterOwnerLease(ZLinkFrameworkRuntimeState.PREPARING, null));
            assertEquals(1, descriptors(base).size());

            store.holdNextRenew();
            var renew = publisher.publish(ZLinkFrameworkRuntimeState.DRAINING);
            await(store.renewEntered);

            var remove = publisher.remove();
            assertFalse(
                    remove.toCompletableFuture().isDone(),
                    "remove must wait for the in-flight RENEW before deleting the descriptor");

            store.releaseRenew.complete(null);
            await(renew);
            await(remove);

            assertEquals(List.of(), descriptors(base));
        } finally {
            store.releaseRenew.complete(null);
            store.releaseRemove.complete(null);
        }
    }

    @Test
    void removeWaitsForAStartedWriteAtMostTheRenewTimeout() throws Exception {
        var nanos = new AtomicLong();
        var backing =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        new ZLinkMonotonicClock(Instant.EPOCH, nanos::get));
        var base = new ZLinkProviderLocationRepository(backing, nanos::get, Duration.ZERO);
        var store = new ControlledDescriptorStore(base);
        var options = new ZLinkLocationOptions();
        options.setOwnerLeaseRenewTimeout(Duration.ofMillis(200));
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store), options, false)) {
            runtime.awaitDescriptorPublication();
            await(runtime.start(NODE_RID));
            var publisher = publisher(store, runtime);
            await(publisher.recoverAfterOwnerLease(ZLinkFrameworkRuntimeState.PREPARING, null));
            store.holdNextRenew();
            publisher.publish(ZLinkFrameworkRuntimeState.DRAINING);
            await(store.renewEntered);

            await(publisher.remove());

            assertFalse(store.releaseRenew.isDone());
            assertEquals(List.of(), descriptors(base));
        } finally {
            store.releaseRenew.complete(null);
            store.releaseRemove.complete(null);
        }
    }

    /** The replaced Store cleared the fence, and the answer to an older write arrives after it. */
    @Test
    void aWriteAnsweredAfterTheStoreWasReplacedDoesNotConfirmItsOwner() throws Exception {
        var backing = new ZLinkReplaceableStore();
        var store = new ControlledDescriptorStore(new ZLinkProviderLocationRepository(backing));
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store), TTL, RENEW_INTERVAL)) {
            runtime.awaitDescriptorPublication();
            var fence = new CopyOnWriteArrayList<String>();
            runtime.setStoreReplacedListener(fence::clear);
            await(runtime.start(NODE_RID));
            var published = new CopyOnWriteArrayList<String>();
            var publisher = publisher(store, runtime, fence::add, LEASE_READ, published::add);
            await(publisher.recoverAfterOwnerLease(ZLinkFrameworkRuntimeState.PREPARING, null));
            var before = runtime.descriptorPublicationOwnerToken();
            assertEquals(List.of(before.ownerId()), fence);
            assertEquals(List.of(before.ownerId()), published);

            store.holdNextRenewAnswer();
            var renew = publisher.publish(ZLinkFrameworkRuntimeState.DRAINING);
            await(store.renewEntered);
            backing.empty();
            await(runtime.renewOwnerLeaseOnce());
            assertNotEquals(before.ownerId(), runtime.descriptorPublicationOwnerToken().ownerId());
            assertEquals(List.of(), fence);

            store.releaseRenew.complete(null);
            await(renew.handle((ignored, failure) -> null));

            assertEquals(List.of(), fence);
            assertEquals(List.of(before.ownerId()), published);
        } finally {
            store.releaseRenew.complete(null);
            store.releaseRemove.complete(null);
        }
    }

    /** The observer reads the lease first, and the Store can be replaced during that read. */
    @Test
    void aPublicationObservedAfterTheStoreWasReplacedChangesNothing() throws Exception {
        var backing = new ZLinkReplaceableStore();
        var store = new ZLinkProviderLocationRepository(backing);
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store), TTL, RENEW_INTERVAL)) {
            runtime.awaitDescriptorPublication();
            await(runtime.start(NODE_RID));
            var reading = new CompletableFuture<Void>();
            var lease = new CompletableFuture<Void>();
            var published = new CopyOnWriteArrayList<String>();
            var publisher =
                    publisher(
                            store,
                            runtime,
                            ownerId -> {},
                            () -> {
                                reading.complete(null);
                                return lease;
                            },
                            published::add);
            var publication =
                    publisher.recoverAfterOwnerLease(ZLinkFrameworkRuntimeState.PREPARING, null);
            await(reading);
            backing.empty();
            await(runtime.renewOwnerLeaseOnce());

            lease.complete(null);
            await(publication.handle((ignored, failure) -> null));

            assertEquals(List.of(), published);
        }
    }

    @Test
    void renewQueuedAfterRemoveStartsDoesNotRecreateDescriptor() throws Exception {
        var nanos = new AtomicLong();
        var backing =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        new ZLinkMonotonicClock(Instant.EPOCH, nanos::get));
        var base = new ZLinkProviderLocationRepository(backing, nanos::get, Duration.ZERO);
        var store = new ControlledDescriptorStore(base);
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store), TTL, RENEW_INTERVAL)) {
            runtime.awaitDescriptorPublication();
            await(runtime.start(NODE_RID));
            var publisher = publisher(store, runtime);
            await(publisher.recoverAfterOwnerLease(ZLinkFrameworkRuntimeState.PREPARING, null));
            assertEquals(1, descriptors(base).size());

            store.holdNextRemove();
            var remove = publisher.remove();
            await(store.removeEntered);

            var lateRenew =
                    publisher
                            .publish(ZLinkFrameworkRuntimeState.DRAINING)
                            .handle((ignored, failure) -> failure);
            store.releaseRemove.complete(null);
            await(remove);
            var failure = await(lateRenew);

            assertInstanceOf(
                    ZLinkObjectServerDescriptorPublisher.UnconfirmedPublicationException.class,
                    failure instanceof java.util.concurrent.CompletionException
                                    && failure.getCause() != null
                            ? failure.getCause()
                            : failure);
            assertEquals(0, store.renewCount.get());
            assertEquals(List.of(), descriptors(base));
        } finally {
            store.releaseRenew.complete(null);
            store.releaseRemove.complete(null);
        }
    }

    @Test
    void drainingWaitsForInFlightRelocatedAndSkipsLaterRelocatedWrites() throws Exception {
        var nanos = new AtomicLong();
        var backing =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        new ZLinkMonotonicClock(Instant.EPOCH, nanos::get));
        var base = new ZLinkProviderLocationRepository(backing, nanos::get, Duration.ZERO);
        var store = new ControlledDescriptorStore(base);
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store), TTL, RENEW_INTERVAL)) {
            runtime.awaitDescriptorPublication();
            await(runtime.start(NODE_RID));
            var publisher = publisher(store, runtime);
            await(publisher.recoverAfterOwnerLease(ZLinkFrameworkRuntimeState.SERVING, null));

            store.holdNextRenew();
            var relocated = publisher.publish(ZLinkFrameworkRuntimeState.RELOCATED);
            await(store.renewEntered);

            var draining = publisher.publish(ZLinkFrameworkRuntimeState.DRAINING);
            assertFalse(
                    draining.toCompletableFuture().isDone(),
                    "DRAINING descriptor write must wait for in-flight RELOCATED write");

            store.releaseRenew.complete(null);
            await(relocated);
            await(draining);

            assertEquals(ZLinkFrameworkRuntimeState.DRAINING, descriptors(base).getFirst().state());

            int writesBeforeLate = store.renewCount.get();
            await(publisher.publish(ZLinkFrameworkRuntimeState.RELOCATED));
            assertEquals(writesBeforeLate, store.renewCount.get());
            assertEquals(ZLinkFrameworkRuntimeState.DRAINING, descriptors(base).getFirst().state());
        } finally {
            store.releaseRenew.complete(null);
            store.releaseRemove.complete(null);
        }
    }

    private static ZLinkObjectServerDescriptorPublisher publisher(
            ZLinkLocationRepository store, ZLinkLocationRuntime runtime) {
        return publisher(store, runtime, ownerId -> {}, LEASE_READ, ownerId -> {});
    }

    private static ZLinkObjectServerDescriptorPublisher publisher(
            ZLinkLocationRepository store,
            ZLinkLocationRuntime runtime,
            Consumer<String> fence,
            Supplier<CompletionStage<Void>> lease,
            Consumer<String> published) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addRouteMesh(MESH).listen("inproc://publisher-test").setRoutingId(NODE_RID);
        return new ZLinkObjectServerDescriptorPublisher(
                store,
                runtime,
                options.registration(),
                Map.of(MESH, stubMeshNode(fence)),
                (descriptor, whileOwned) ->
                        lease.get()
                                .thenCompose(
                                        ignored ->
                                                whileOwned.apply(
                                                        () ->
                                                                published.accept(
                                                                        descriptor.ownerId())))
                                .thenApply(ignored -> null));
    }

    private static ZLinkMeshNodeDescriptor descriptor(ZLinkLocationOwnerToken owner) {
        return new ZLinkMeshNodeDescriptor(
                MESH,
                NODE_RID,
                1L,
                1L,
                "inproc://publisher-test",
                Map.of(),
                0L,
                List.of(),
                ZLinkMeshNodeObjectRole.NONE,
                Optional.empty(),
                100,
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, 0),
                        new ZLinkCapacityUsage(0, 0, 0),
                        List.of()),
                new ZLinkActivationConcurrency(0, 1),
                Optional.empty(),
                ZLinkFrameworkRuntimeState.PREPARING,
                ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                owner.ownerId(),
                owner.leaseGeneration(),
                Instant.EPOCH);
    }

    private static ZLinkInternalMeshNode stubMeshNode(Consumer<String> fence) {
        return (ZLinkInternalMeshNode)
                Proxy.newProxyInstance(
                        ZLinkInternalMeshNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalMeshNode.class},
                        (proxy, method, args) ->
                                switch (method.getName()) {
                                    case "status" ->
                                            new MeshNodeStatus(
                                                    MeshNodeState.READY,
                                                    NODE_RID,
                                                    MESH,
                                                    "inproc://publisher-test",
                                                    1L,
                                                    1L,
                                                    0,
                                                    0,
                                                    0,
                                                    0,
                                                    0,
                                                    0,
                                                    0,
                                                    0,
                                                    0);
                                    case "advertisedEndpoint" -> "inproc://publisher-test";
                                    case "channelWeights" -> Map.of();
                                    case "placementWeight" -> 100;
                                    case "confirmLocalOwnerFence" -> {
                                        fence.accept(
                                                ((ZLinkInternalMeshNode.PeerAuthorityFence) args[0])
                                                        .ownerId());
                                        yield null;
                                    }
                                    case "markServiceReady" -> null;
                                    case "toString" -> "StubMeshNode";
                                    case "hashCode" -> System.identityHashCode(proxy);
                                    case "equals" -> proxy == args[0];
                                    default ->
                                            throw new UnsupportedOperationException(
                                                    method.getName());
                                });
    }

    private static List<ZLinkMeshNodeDescriptor> descriptors(ZLinkLocationRepository repository)
            throws Exception {
        return await(repository.listMeshNodes(MESH, ZLinkPageRequest.firstPage())).items();
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private static final class ControlledDescriptorStore extends ZLinkLocationStoreTestAdapter {
        private final ZLinkProviderLocationRepository delegate;
        private final AtomicBoolean holdRenew = new AtomicBoolean();
        private final AtomicBoolean holdRenewAnswer = new AtomicBoolean();
        private final AtomicBoolean holdRemove = new AtomicBoolean();
        final AtomicInteger renewCount = new AtomicInteger();
        final CompletableFuture<Void> renewEntered = new CompletableFuture<>();
        final CompletableFuture<Void> releaseRenew = new CompletableFuture<>();
        final CompletableFuture<Void> removeEntered = new CompletableFuture<>();
        final CompletableFuture<Void> releaseRemove = new CompletableFuture<>();

        ControlledDescriptorStore(ZLinkProviderLocationRepository delegate) {
            this.delegate = delegate;
        }

        void holdNextRenew() {
            holdRenew.set(true);
        }

        /** The Store holds the descriptor, and only the answer waits. */
        void holdNextRenewAnswer() {
            holdRenewAnswer.set(true);
        }

        void holdNextRemove() {
            holdRemove.set(true);
        }

        @Override
        public CompletionStage<ZLinkStoreId> readOrCreateStoreId(
                ZLinkStoreCancellation cancellation) {
            return delegate.readOrCreateStoreId(cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreFormatResult> convertStoreFormat(
                ZLinkStoreId storeId, ZLinkStoreCancellation cancellation) {
            return delegate.convertStoreFormat(storeId, cancellation);
        }

        @Override
        public void observeStore(ZLinkStoreObserver observer) {
            delegate.observeStore(observer);
        }

        @Override
        public void storeIdentified(ZLinkStoreId storeId) {
            delegate.storeIdentified(storeId);
        }

        @Override
        public void ownerLeaseAccepted(ZLinkLocationOwnerToken token) {
            delegate.ownerLeaseAccepted(token);
        }

        @Override
        public void storeReplaced() {
            delegate.storeReplaced();
        }

        @Override
        public CompletionStage<List<ZLinkMeshNodeDescriptor>> listAllMeshNodes() {
            return delegate.listAllMeshNodes();
        }

        @Override
        public CompletionStage<ZLinkOwnerLeaseClaimResult> claimOwnerLease(
                String ownerId,
                Duration leaseTtl,
                ZLinkStoreId storeId,
                java.util.function.Function<
                                java.util.Set<String>, CompletionStage<java.util.Set<String>>>
                        discard) {
            return delegate.claimOwnerLease(ownerId, leaseTtl, storeId, discard);
        }

        @Override
        public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                ZLinkLocationOwnerToken token,
                Duration leaseTtl,
                java.util.function.Function<
                                java.util.Set<String>, CompletionStage<java.util.Set<String>>>
                        discard) {
            return delegate.renewOwnerLease(token, leaseTtl, discard);
        }

        @Override
        public CompletionStage<ZLinkOwnerLeaseReadResult> readOwnerLease(String ownerId) {
            return delegate.readOwnerLease(ownerId);
        }

        @Override
        public CompletionStage<ZLinkOwnerLeaseReleaseResult> releaseOwnerLease(
                ZLinkLocationOwnerToken token) {
            return delegate.releaseOwnerLease(token);
        }

        @Override
        public CompletionStage<ZLinkLocationWriteResult> updateMeshNode(
                ZLinkMeshNodeDescriptor descriptor, ZLinkDescriptorWriteIntent intent) {
            if (intent == ZLinkLocationWriteIntent.RENEW) {
                renewCount.incrementAndGet();
                if (holdRenewAnswer.compareAndSet(true, false)) {
                    return delegate.updateMeshNode(descriptor, intent)
                            .thenCompose(
                                    result -> {
                                        renewEntered.complete(null);
                                        return releaseRenew.thenApply(ignored -> result);
                                    });
                }
                if (holdRenew.compareAndSet(true, false)) {
                    renewEntered.complete(null);
                    return releaseRenew.thenCompose(
                            ignored -> delegate.updateMeshNode(descriptor, intent));
                }
            }
            return delegate.updateMeshNode(descriptor, intent);
        }

        @Override
        public CompletionStage<ZLinkLocationWriteStatus> removeMeshNode(
                ZLinkMeshNodeDescriptorKey key,
                ZLinkLocationOwnerToken owner,
                ZLinkStoreCancellation cancellation) {
            if (holdRemove.compareAndSet(true, false)) {
                removeEntered.complete(null);
                return releaseRemove.thenCompose(
                        ignored -> delegate.removeMeshNode(key, owner, cancellation));
            }
            return delegate.removeMeshNode(key, owner, cancellation);
        }
    }
}
