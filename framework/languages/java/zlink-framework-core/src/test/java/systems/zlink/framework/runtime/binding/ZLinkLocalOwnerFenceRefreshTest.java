/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.locations.ZLinkLocationPage;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntimeTestAccess;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Verifies §4.1 local owner fence refresh never falls through to Store reads. */
final class ZLinkLocalOwnerFenceRefreshTest {
    @Test
    void startupBeforeDescriptorPublicationUsesHeldLeaseWithoutStoreReads() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository();
        var storeReads = new AtomicInteger();
        var proxyStore = countingStore(storeReads);
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh");
                var runtime =
                        new ZLinkLocationRuntime(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        new ZLinkProviderLocationRepository(backing)),
                                new ZLinkLocationOptions(),
                                true)) {
            RoutingId localRid = RoutingId.from("self-node");
            node.setRoutingId(localRid);
            node.setBind("inproc://self-refresh-" + System.nanoTime());
            node.start();
            runtime.awaitDescriptorPublication();
            runtime.start(localRid).toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(runtime.holdsOwnerLease());
            assertTrue(runtime.admittedOwnerToken().isEmpty());
            node.setPeerAuthorityResolver(
                    ZLinkLocationRuntimeTestAccess.peerAuthorityResolver(proxyStore, runtime));

            node.refreshLocalAuthorityFence().toCompletableFuture().get(5, TimeUnit.SECONDS);

            assertEquals(0, storeReads.get());
            assertEquals(runtime.ownerId(), node.localAuthorityFence().ownerId());
        }
    }

    @Test
    void missingLocalLeaseFailsWithoutReadingStore() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository();
        var storeReads = new AtomicInteger();
        var proxyStore = countingStore(storeReads);
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh");
                var runtime =
                        new ZLinkLocationRuntime(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        new ZLinkProviderLocationRepository(backing)),
                                new ZLinkLocationOptions(),
                                true)) {
            node.setRoutingId(RoutingId.from("missing-node"));
            node.setBind("inproc://missing-refresh-" + System.nanoTime());
            node.start();
            node.setPeerAuthorityResolver(
                    ZLinkLocationRuntimeTestAccess.peerAuthorityResolver(proxyStore, runtime));

            var error =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    node.refreshLocalAuthorityFence()
                                            .toCompletableFuture()
                                            .get(5, TimeUnit.SECONDS));
            assertTrue(error.getCause() instanceof IllegalStateException);
            assertEquals(0, storeReads.get());
        }
    }

    @Test
    void heldOwnerTokenReturnsEmptyAfterStopAndCloseWithoutWaitingOnStateLane() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository();
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh");
                var runtime =
                        new ZLinkLocationRuntime(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        new ZLinkProviderLocationRepository(backing)),
                                new ZLinkLocationOptions(),
                                true)) {
            RoutingId localRid = RoutingId.from("stop-node");
            node.setRoutingId(localRid);
            node.setBind("inproc://stop-refresh-" + System.nanoTime());
            node.start();
            runtime.awaitDescriptorPublication();
            runtime.start(localRid).toCompletableFuture().get(5, TimeUnit.SECONDS);
            var resolver =
                    ZLinkLocationRuntimeTestAccess.peerAuthorityResolver(
                            new ZLinkProviderLocationRepository(backing), runtime);
            assertTrue(runtime.heldOwnerToken().isPresent());
            assertTrue(resolver.resolveSelf(localRid, 1).isPresent());
            ZLinkLocationRuntimeTestAccess.runOnStateLane(
                    runtime, () -> assertTrue(runtime.heldOwnerToken().isPresent()));

            runtime.stop().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(runtime.heldOwnerToken().isEmpty());
            assertTrue(resolver.resolveSelf(localRid, 1).isEmpty());
        }

        var backing2 = new ZLinkInMemoryLocationRepository();
        var runtime2 =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(
                                new ZLinkProviderLocationRepository(backing2)),
                        new ZLinkLocationOptions(),
                        true);
        RoutingId closeRid = RoutingId.from("close-node");
        runtime2.awaitDescriptorPublication();
        runtime2.start(closeRid).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertTrue(runtime2.heldOwnerToken().isPresent());
        runtime2.close();
        assertTrue(runtime2.heldOwnerToken().isEmpty());
    }

    private static ZLinkLocationRepository countingStore(AtomicInteger reads) {
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkLocationRepository.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        (proxy, method, args) ->
                                switch (method.getName()) {
                                    case "listMeshNodes" -> {
                                        reads.incrementAndGet();
                                        yield CompletableFuture.completedFuture(
                                                new ZLinkLocationPage<>(List.of(), null));
                                    }
                                    case "readOwnerLease" -> {
                                        reads.incrementAndGet();
                                        yield CompletableFuture.completedFuture(
                                                new ZLinkOwnerLeaseMissing());
                                    }
                                    default ->
                                            throw new UnsupportedOperationException(
                                                    method.getName());
                                });
    }
}
