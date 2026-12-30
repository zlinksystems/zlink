/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservation;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocation;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocationState;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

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

    @Test
    void executionDiscardOrdersRecreationUntilDetachWithoutWaitingForAppCallback()
            throws Exception {
        var store = new ZLinkInMemoryLocationStore();
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        "owner-detach",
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
            var key = ZLinkAuthorityKeyCodec.actor("actor-detach-order");
            var committed =
                    new ZLinkAuthoritySnapshot(
                            "v1",
                            new byte[0],
                            1L,
                            1L,
                            owner.ownerId(),
                            owner.leaseGeneration(),
                            new ZLinkPlacementAllocation(
                                    ZLinkPlacementAllocationState.ACTIVE,
                                    ZLinkPlacementObjectKind.ACTOR,
                                    "Player",
                                    descriptor,
                                    1L,
                                    ZLinkPlacementCapacityBundle.actor(1)),
                            Optional.empty(),
                            Instant.now(),
                            null,
                            1L,
                            new ZLinkAuthoritySnapshot.DecodedAuthority(null, null));

            var detachCallback = new AtomicReference<java.util.function.Consumer<Throwable>>();
            var cleanupEntered = new CompletableFuture<Void>();
            var blockedAppCallback = new CompletableFuture<Void>();
            var execution =
                    runtime.executionAsyncWithDetach(
                            () -> key,
                            () -> true,
                            () -> false,
                            () -> null,
                            markDetached -> {
                                detachCallback.set(markDetached);
                                cleanupEntered.complete(null);
                                return blockedAppCallback;
                            });
            execution
                    .ready(committed)
                    .toCompletableFuture()
                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);

            var discardDone = runtime.discardAfterFenceForTest(key, null).toCompletableFuture();
            cleanupEntered.get(WAIT.toSeconds(), TimeUnit.SECONDS);

            var nextCreation = runtime.startCreation();
            var nextReservation =
                    new ZLinkObjectReservation(key, "v2", 2L, 1L, "res-2", descriptor, 1L, owner);
            // 1. Discard is decided and local registration has not detached yet: recreation waits.
            var wait =
                    nextCreation.precedingLocalGeneration(
                            nextReservation, System.currentTimeMillis() + 5_000L);
            assertNotNull(wait);
            assertFalse(wait.toCompletableFuture().isDone());
            assertEquals(1, runtime.localGenerationCount());

            // 2. Detaching local registration unblocks the new creation even though the app
            //    callback never finishes.
            detachCallback.get().accept(null);
            wait.toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);
            assertFalse(discardDone.isDone());
            assertEquals(0, runtime.localGenerationCount());

            blockedAppCallback.complete(null);
            discardDone.get(WAIT.toSeconds(), TimeUnit.SECONDS);
        } finally {
            scheduler.shutdownNow();
        }
    }

    @Test
    void detachFailurePropagatesExceptionallyToWaitingCreation() throws Exception {
        var store = new ZLinkInMemoryLocationStore();
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        "owner-detach-fail",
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
            var key = ZLinkAuthorityKeyCodec.spot("spot-detach-fail");
            var committed =
                    new ZLinkAuthoritySnapshot(
                            "v1",
                            new byte[0],
                            1L,
                            1L,
                            owner.ownerId(),
                            owner.leaseGeneration(),
                            new ZLinkPlacementAllocation(
                                    ZLinkPlacementAllocationState.ACTIVE,
                                    ZLinkPlacementObjectKind.USER_SPOT,
                                    "Room",
                                    descriptor,
                                    1L,
                                    ZLinkPlacementCapacityBundle.actor(1)),
                            Optional.empty(),
                            Instant.now(),
                            null,
                            1L,
                            new ZLinkAuthoritySnapshot.DecodedAuthority(null, null));

            var detachCallback = new AtomicReference<java.util.function.Consumer<Throwable>>();
            var cleanupEntered = new CompletableFuture<Void>();
            var cleanupDone = new CompletableFuture<Void>();
            var execution =
                    runtime.executionAsyncWithDetach(
                            () -> key,
                            () -> true,
                            () -> false,
                            () -> null,
                            markDetached -> {
                                detachCallback.set(markDetached);
                                cleanupEntered.complete(null);
                                return cleanupDone;
                            });
            execution
                    .ready(committed)
                    .toCompletableFuture()
                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);

            var discardDone = runtime.discardAfterFenceForTest(key, null).toCompletableFuture();
            cleanupEntered.get(WAIT.toSeconds(), TimeUnit.SECONDS);

            var nextCreation = runtime.startCreation();
            var nextReservation =
                    new ZLinkObjectReservation(key, "v2", 2L, 1L, "res-2", descriptor, 1L, owner);
            var wait =
                    nextCreation.precedingLocalGeneration(
                            nextReservation, System.currentTimeMillis() + 5_000L);
            assertNotNull(wait);
            assertFalse(wait.toCompletableFuture().isDone());

            var cause = new IllegalStateException("local detach failed");
            detachCallback.get().accept(cause);
            var thrown =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () ->
                                    wait.toCompletableFuture()
                                            .get(WAIT.toSeconds(), TimeUnit.SECONDS));
            var frameworkFailure =
                    assertInstanceOf(
                            systems.zlink.framework.errors.ZLinkFrameworkException.class,
                            thrown.getCause());
            assertEquals(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                    frameworkFailure.kind());
            assertSame(cause, frameworkFailure.getCause());
            assertEquals(0, runtime.localGenerationCount());

            cleanupDone.completeExceptionally(cause);
            assertThrows(
                    java.util.concurrent.ExecutionException.class,
                    () -> discardDone.get(WAIT.toSeconds(), TimeUnit.SECONDS));
        } finally {
            scheduler.shutdownNow();
        }
    }
}
