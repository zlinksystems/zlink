/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservation;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocation;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocationState;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

final class ZLinkObjectCreationOrderingContractTest {
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final ZLinkMeshNodeDescriptorKey DESCRIPTOR =
            new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.from("node-a"));

    @FunctionalInterface
    private interface RuntimeAction {
        void run(ZLinkLocationRuntime runtime, ZLinkLocationOwnerToken owner) throws Exception;
    }

    private static void withRuntime(String ownerId, RuntimeAction action) throws Exception {
        var store = new ZLinkInMemoryLocationRepository();
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        ownerId,
                        Duration.ofSeconds(5),
                        Duration.ofMillis(20),
                        Duration.ofSeconds(2),
                        System::nanoTime,
                        scheduler)) {
            runtime.start(RoutingId.from("node-a"))
                    .toCompletableFuture()
                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);
            action.run(runtime, runtime.currentOwnerToken());
        } finally {
            scheduler.shutdownNow();
        }
    }

    private static ZLinkAuthoritySnapshot committedSnapshot(
            ZLinkLocationOwnerToken owner, ZLinkPlacementObjectKind kind, String stableType) {
        return new ZLinkAuthoritySnapshot(
                "v1",
                new byte[0],
                1L,
                1L,
                owner.ownerId(),
                owner.leaseGeneration(),
                new ZLinkPlacementAllocation(
                        ZLinkPlacementAllocationState.ACTIVE,
                        kind,
                        stableType,
                        DESCRIPTOR,
                        1L,
                        ZLinkPlacementCapacityBundle.actor(1)),
                Optional.empty(),
                Instant.now(),
                null,
                1L,
                new ZLinkAuthoritySnapshot.DecodedAuthority(null, null));
    }

    @Test
    void sameGenerationWaitsForPrecedingLocalGenerationAndLeavesZeroSlots() throws Exception {
        withRuntime(
                "owner-order",
                (runtime, owner) -> {
                    var creation = runtime.startCreation();

                    for (int i = 0; i < 64; i++) {
                        var reservation =
                                new ZLinkObjectReservation(
                                        ZLinkAuthorityKeyCodec.spot("spot-" + i),
                                        "1",
                                        1L,
                                        1L,
                                        "res-" + i,
                                        DESCRIPTOR,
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
                });
    }

    @Test
    void executionDiscardOrdersRecreationUntilDetachWithoutWaitingForAppCallback()
            throws Exception {
        withRuntime(
                "owner-detach",
                (runtime, owner) -> {
                    var key = ZLinkAuthorityKeyCodec.actor("actor-detach-order");
                    var committed =
                            committedSnapshot(owner, ZLinkPlacementObjectKind.ACTOR, "Player");

                    var detachCallback = new AtomicReference<Consumer<Throwable>>();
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

                    var discardDone =
                            runtime.discardAfterFenceForTest(key, null).toCompletableFuture();
                    cleanupEntered.get(WAIT.toSeconds(), TimeUnit.SECONDS);

                    var nextCreation = runtime.startCreation();
                    var nextReservation =
                            new ZLinkObjectReservation(
                                    key, "v2", 2L, 1L, "res-2", DESCRIPTOR, 1L, owner);
                    // 1. Discard is decided and local registration has not detached yet: recreation
                    //    waits.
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
                });
    }

    @Test
    void detachFailurePropagatesExceptionallyToWaitingCreation() throws Exception {
        withRuntime(
                "owner-detach-fail",
                (runtime, owner) -> {
                    var key = ZLinkAuthorityKeyCodec.spot("spot-detach-fail");
                    var committed =
                            committedSnapshot(owner, ZLinkPlacementObjectKind.USER_SPOT, "Room");

                    var detachCallback = new AtomicReference<Consumer<Throwable>>();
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

                    var discardDone =
                            runtime.discardAfterFenceForTest(key, null).toCompletableFuture();
                    cleanupEntered.get(WAIT.toSeconds(), TimeUnit.SECONDS);

                    var nextCreation = runtime.startCreation();
                    var nextReservation =
                            new ZLinkObjectReservation(
                                    key, "v2", 2L, 1L, "res-2", DESCRIPTOR, 1L, owner);
                    var wait =
                            nextCreation.precedingLocalGeneration(
                                    nextReservation, System.currentTimeMillis() + 5_000L);
                    assertNotNull(wait);
                    assertFalse(wait.toCompletableFuture().isDone());

                    var cause = new IllegalStateException("local detach failed");
                    detachCallback.get().accept(cause);
                    var thrown =
                            assertThrows(
                                    ExecutionException.class,
                                    () ->
                                            wait.toCompletableFuture()
                                                    .get(WAIT.toSeconds(), TimeUnit.SECONDS));
                    var frameworkFailure =
                            assertInstanceOf(ZLinkFrameworkException.class, thrown.getCause());
                    assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, frameworkFailure.kind());
                    assertSame(cause, frameworkFailure.getCause());
                    assertEquals(0, runtime.localGenerationCount());

                    cleanupDone.completeExceptionally(cause);
                    assertThrows(
                            ExecutionException.class,
                            () -> discardDone.get(WAIT.toSeconds(), TimeUnit.SECONDS));
                });
    }
}
