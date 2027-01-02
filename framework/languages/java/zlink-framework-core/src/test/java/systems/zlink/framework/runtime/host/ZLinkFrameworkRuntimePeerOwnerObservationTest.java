/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.PeerAuthorityFence;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.PeerAuthorityResolver;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRecordCodec;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/**
 * Verifies that {@link ZLinkFrameworkRuntime} wires peer owner read observation itself so
 * non-polling reads update the host's remembered owner values (§4.1).
 */
final class ZLinkFrameworkRuntimePeerOwnerObservationTest {
    private static final String MESH = "host-obs-mesh";
    private static final RoutingId SELF_RID = RoutingId.from("host-obs-self");
    private static final RoutingId PEER_RID = RoutingId.from("host-obs-peer");

    @Test
    void runtimeWiresObservationForNonPollingReads() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository();
        var provider = new GatedLocationStore(backing);
        var remoteWriter = new ZLinkProviderLocationRepository(backing);
        var hostResolverRef = new AtomicReference<PeerAuthorityResolver>();
        var backend =
                ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                        new ZLinkJavaBackendAdapterFactory(),
                        node -> capturePeerAuthorityResolver(node, hostResolverRef));

        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(provider);
        options.configureLocations().setPollingInterval(Duration.ofDays(1));
        options.addRouteMesh(MESH)
                .setRoutingIdPrefix(SELF_RID.toString())
                .listen("inproc://host-peer-owner-obs");
        options.validate();

        try (var host = ZLinkFrameworkRuntimeTestAccess.startHost(options, backend)) {
            PeerAuthorityResolver hostResolver = hostResolverRef.get();
            assertNotNull(hostResolver, "runtime must install PeerAuthorityResolver");

            ZLinkLocationOwnerToken first = publishPeer(remoteWriter, "peer-owner-1", 1);
            assertEquals(
                    Optional.of(
                            new PeerAuthorityFence(
                                    PEER_RID, 1, first.ownerId(), first.leaseGeneration())),
                    hostResolver
                            .resolve(MESH, PEER_RID, 1)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));

            // Rotate peer owner via a separate writer, then run a non-polling listLiveMeshNodes
            // through the host itself while holding the new owner's lease read.
            releaseOwner(remoteWriter, first.ownerId());
            ZLinkLocationOwnerToken next = publishPeer(remoteWriter, "peer-owner-2", 2);
            var leaseEntered = new CompletableFuture<Void>();
            var holdLease = new CompletableFuture<Void>();
            provider.readGate =
                    key -> {
                        if (key.equals(ZLinkOwnerLeaseRecordCodec.key(next.ownerId()))) {
                            leaseEntered.complete(null);
                            return holdLease;
                        }
                        return CompletableFuture.completedFuture(null);
                    };

            var liveList =
                    ZLinkFrameworkRuntimeTestAccess.storeLocationResolvers(host)
                            .listLiveMeshNodes(MESH)
                            .toCompletableFuture();
            leaseEntered.get(5, TimeUnit.SECONDS);

            // While peer-owner-2's lease read is still in flight, peer-owner-1 must already be
            // gone.
            var duringRead = hostResolver.resolve(MESH, PEER_RID, 1).toCompletableFuture();
            assertFalse(
                    duringRead.isDone(),
                    "host-wired observation must drop the old owner on non-polling listLiveMeshNodes");

            holdLease.complete(null);
            liveList.get(5, TimeUnit.SECONDS);
            assertEquals(
                    Optional.of(
                            new PeerAuthorityFence(
                                    PEER_RID, 1, next.ownerId(), next.leaseGeneration())),
                    duringRead.get(5, TimeUnit.SECONDS));
        }
    }

    private static ZLinkInternalMeshNode capturePeerAuthorityResolver(
            ZLinkInternalMeshNode delegate, AtomicReference<PeerAuthorityResolver> target) {
        return (ZLinkInternalMeshNode)
                Proxy.newProxyInstance(
                        ZLinkInternalMeshNode.class.getClassLoader(),
                        delegate.getClass().getInterfaces(),
                        (proxy, method, args) -> {
                            if ("setPeerAuthorityResolver".equals(method.getName())) {
                                target.set((PeerAuthorityResolver) args[0]);
                            }
                            return method.invoke(delegate, args);
                        });
    }

    private static ZLinkLocationOwnerToken publishPeer(
            ZLinkProviderLocationRepository writer, String ownerId, long revision)
            throws Exception {
        var claimed =
                (ZLinkOwnerLeaseClaimed)
                        writer.claimOwnerLease(ownerId, Duration.ofDays(1))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
        var descriptor =
                new ZLinkMeshNodeDescriptor(
                        MESH,
                        PEER_RID,
                        1,
                        revision,
                        "inproc://host-peer-owner-obs-peer",
                        Map.of(),
                        1,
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
                        ZLinkFrameworkRuntimeState.SERVING,
                        "security",
                        ownerId,
                        claimed.token().leaseGeneration(),
                        Instant.now());
        writer.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        return claimed.token();
    }

    private static void releaseOwner(ZLinkProviderLocationRepository writer, String ownerId)
            throws Exception {
        var current =
                writer.readOwnerLease(ownerId, () -> false)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        if (current instanceof ZLinkOwnerLeaseFound found) {
            writer.releaseOwnerLease(found.token()).toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    private static final class GatedLocationStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        volatile Function<ZLinkStoreKey, CompletionStage<Void>> readGate =
                key -> CompletableFuture.completedFuture(null);

        GatedLocationStore(ZLinkLocationStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            CompletionStage<Void> gate = readGate.apply(key);
            return delegate.read(key, cancellation)
                    .thenCompose(result -> gate.thenApply(ignored -> result));
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }
}
