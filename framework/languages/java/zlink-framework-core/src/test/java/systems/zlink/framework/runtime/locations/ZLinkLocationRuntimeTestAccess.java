package systems.zlink.framework.runtime.locations;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityStored;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocation;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocationState;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.spots.ZLinkSpotKind;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

public final class ZLinkLocationRuntimeTestAccess {
    private ZLinkLocationRuntimeTestAccess() {}

    public static void awaitCleanupRetry(ZLinkLocationRuntime runtime, Duration timeout)
            throws InterruptedException {
        long start = System.nanoTime();
        while (!runtime.hasCleanupRetry()) {
            if (System.nanoTime() - start >= timeout.toNanos()) {
                throw new AssertionError("No committed cleanup registered for renewal");
            }
            TimeUnit.MILLISECONDS.sleep(1);
        }
    }

    /** The lease is held while its descriptor has not been published yet (§5). */
    public static void pauseBeforePublication(ZLinkLocationRuntime runtime) {
        var token = runtime.currentOwnerToken();
        runOnStateLane(
                runtime,
                () -> {
                    var right = runtime.executionRight();
                    var now = Instant.now();
                    right.leaseLost(token);
                    right.leaseClaimed(right.startAttempt(), token, now.plusSeconds(60), now);
                    if (!right.holdsLease(token) || runtime.isOwnerAdmissionOpen())
                        throw new AssertionError("Expected a live lease awaiting publication");
                });
    }

    public static java.util.concurrent.CompletionStage<Void> discardExecution(
            ZLinkLocationRuntime runtime, String authorityKey) {
        return runtime.discardAfterFenceForTest(authorityKey, null);
    }

    public static void replaceStore(ZLinkLocationRuntime runtime) {
        runOnStateLane(runtime, runtime.executionRight()::storeReplaced);
    }

    public static int pendingAdmissions(ZLinkLocationRuntime runtime) {
        return systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRightTestAccess
                .pendingAdmissions(runtime.executionRight());
    }

    public static int pendingCreations(ZLinkLocationRuntime runtime) {
        return runtime.pendingCreations();
    }

    public static boolean hasCleanupRetry(ZLinkLocationRuntime runtime) {
        return runtime.hasCleanupRetry();
    }

    public static boolean hasLocalWaiter(ZLinkLocationRuntime runtime, String key) {
        return runtime.hasLocalWaiter(key);
    }

    public static int localWaiterCount(ZLinkLocationRuntime runtime, String key) {
        return runtime.localWaiterCount(key);
    }

    public static int localGenerationCount(ZLinkLocationRuntime runtime) {
        return runtime.localGenerationCount();
    }

    /** The product resolver using confirmed Store time (§5.1) for owner lease expiry. */
    public static ZLinkMeshPeerAuthorityResolver peerAuthorityResolver(
            ZLinkLocationRepository store, Predicate<Instant> storeTimeReached) {
        return new ZLinkMeshPeerAuthorityResolver(store, storeTimeReached);
    }

    /** The product resolver backed by a local {@link ZLinkLocationRuntime}. */
    public static ZLinkMeshPeerAuthorityResolver peerAuthorityResolver(
            ZLinkLocationRepository store, ZLinkLocationRuntime localRuntime) {
        return new ZLinkMeshPeerAuthorityResolver(store, localRuntime);
    }

    /** The authority that {@code owner} would have committed for a Ready Actor or User Spot. */
    public static ZLinkAuthoritySnapshot committed(String key, ZLinkLocationOwnerToken owner) {
        String id = ZLinkAuthorityKeyCodec.decode(key).id();
        boolean actor = key.equals(ZLinkAuthorityKeyCodec.actor(id));
        var node = new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.from("node"));
        byte[] payload =
                actor
                        ? new ZLinkActorAuthorityPayloadCodec()
                                .encode(
                                        ZLinkActorAuthorityPayloadCodec.State.READY,
                                        "player",
                                        id,
                                        "entry",
                                        1,
                                        ZLinkSpotKind.ENTRY.value(),
                                        owner.ownerId(),
                                        owner.leaseGeneration(),
                                        node.meshName(),
                                        node.rid(),
                                        1)
                        : new ZLinkServiceAuthorityPayloadCodec()
                                .encodeUser(
                                        ZLinkServiceAuthorityPayloadCodec.State.READY,
                                        "room",
                                        id,
                                        owner.ownerId(),
                                        owner.leaseGeneration(),
                                        node.meshName(),
                                        node.rid(),
                                        1);
        var kind = actor ? ZLinkPlacementObjectKind.ACTOR : ZLinkPlacementObjectKind.USER_SPOT;
        return new ZLinkAuthorityStored(
                        "1",
                        payload,
                        1,
                        1,
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        new ZLinkPlacementAllocation(
                                ZLinkPlacementAllocationState.ACTIVE,
                                kind,
                                actor ? "player" : "room",
                                node,
                                1,
                                actor
                                        ? ZLinkPlacementCapacityBundle.actor(1)
                                        : ZLinkPlacementCapacityBundle.spot(kind, "room", 1)),
                        Instant.EPOCH)
                .snapshot(key);
    }

    public static void postTurn(ZLinkLocationRuntime runtime) {
        if (!runtime.stateLane.tryPost(() -> CompletableFuture.completedFuture(null))) {
            throw new IllegalStateException("Location lane is closed");
        }
    }

    public static void runOnStateLane(ZLinkLocationRuntime runtime, Runnable work) {
        runtime.stateLane.awaitResult(
                () -> {
                    work.run();
                    return null;
                });
    }

    public static CompletionStage<CompletionStage<Void>> ownerLeaseRecoveryCompletion(
            ZLinkLocationRuntime runtime) {
        return runtime.stateLane.runAsync(
                () -> {
                    var operation = runtime.ownerLeaseRecoveryOperation;
                    return operation == null
                            ? CompletableFuture.<Void>completedFuture(null)
                            : operation.completion();
                });
    }

    public static CompletionStage<Void> discardAfterFence(
            ZLinkLocationRuntime runtime, String key, Runnable afterFence) {
        return runtime.discardAfterFenceForTest(key, afterFence);
    }

    public static int queuedTurns(ZLinkLocationRuntime runtime) {
        return systems.zlink.framework.runtime.internal.execution.ZLinkStateLaneTestAccess
                .queuedTurnCount(runtime.stateLane);
    }

    /** Occupies {@code runtime}'s state lane until {@code release} completes. */
    public static CompletionStage<Void> holdStateLane(
            ZLinkLocationRuntime runtime,
            CompletableFuture<Void> entered,
            CompletableFuture<Void> release) {
        return runtime.stateLane.runAsync(
                () -> {
                    entered.complete(null);
                    release.join();
                    return null;
                });
    }
}
