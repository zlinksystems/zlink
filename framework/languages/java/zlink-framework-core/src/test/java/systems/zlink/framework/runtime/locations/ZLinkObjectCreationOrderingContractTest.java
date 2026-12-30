/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservation;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

final class ZLinkObjectCreationOrderingContractTest {
    private static final Duration WAIT = Duration.ofSeconds(10);

    @Test
    void sameGenerationWaitsForPrecedingLocalGenerationAndLeavesZeroSlots() throws Exception {
        var store = new ZLinkInMemoryLocationStore();
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        "owner-order",
                        Duration.ofSeconds(5),
                        Duration.ofMillis(20),
                        Duration.ofSeconds(2),
                        System::nanoTime,
                        scheduler)) {
            runtime.start(RoutingId.from("node-a"))
                    .toCompletableFuture()
                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);
            var owner = runtime.currentOwnerToken();
            var descriptor = new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.from("node-a"));
            var creation = runtime.startCreation();

            for (int i = 0; i < 64; i++) {
                var id = "spot-" + i;
                var reservation =
                        new ZLinkObjectReservation(
                                ZLinkAuthorityKeyCodec.spot(id),
                                "1",
                                1L,
                                1L,
                                "res-" + i,
                                descriptor,
                                1L,
                                owner);
                var release = new CompletableFuture<Void>();
                var published =
                        creation.publishSpot(
                                reservation, () -> release.thenApply(ignored -> "done"));

                // Even with the SAME objectGeneration (e.g. after Store replacement),
                // precedingLocalGeneration waits until the prior slot finishes.
                var wait =
                        creation.precedingLocalGeneration(
                                reservation, System.currentTimeMillis() + 5_000L);
                assertNotNull(wait);
                assertFalse(wait.toCompletableFuture().isDone());
                assertEquals(1, runtime.localGenerationCount());

                release.complete(null);
                wait.toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);
                published.toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);
                assertEquals(0, runtime.localGenerationCount());
            }

            // MeshNode §5.2: per-creation refresh budget allows at most one refresh.
            assertTrue(creation.placementRefreshBudget().compareAndSet(true, false));
            assertFalse(creation.placementRefreshBudget().compareAndSet(true, false));
        } finally {
            scheduler.shutdownNow();
        }
    }

    @Test
    void hostShutdownStopCancellationReflectsStopDeadline() throws Exception {
        var store = new ZLinkInMemoryLocationStore();
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        "owner-stop",
                        Duration.ofSeconds(5),
                        Duration.ofMillis(20),
                        Duration.ofSeconds(2),
                        System::nanoTime,
                        scheduler)) {
            runtime.start(RoutingId.from("node-a"))
                    .toCompletableFuture()
                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);
            var cancel = runtime.shutdownStopCancellation();
            assertFalse(cancel.isCancellationRequested());
            assertFalse(runtime.isHostShutdownStopReached());
        } finally {
            scheduler.shutdownNow();
        }
    }
}
