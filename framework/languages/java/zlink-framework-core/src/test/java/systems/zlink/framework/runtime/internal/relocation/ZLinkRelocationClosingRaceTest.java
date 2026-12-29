package systems.zlink.framework.runtime.internal.relocation;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocation;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocationState;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;

import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** Order-pinned rules for settling host relocation against an object's {@code Closing} CAS. */
final class ZLinkRelocationClosingRaceTest {
    private static final ZLinkAuthorityMissing MISSING = new ZLinkAuthorityMissing(Instant.EPOCH);

    @Test
    void closingAuthorityIncarnationMismatchDoesNotLookLikeClosingThisIncarnation() {
        var snapshot = instanceSpotSnapshot(18, 7);

        assertFalse(
                ZLinkRelocationClosingRace.isClosingOrMissing(
                        ZLinkPlacementObjectKind.INSTANCE_SPOT,
                        "room-a",
                        17,
                        "mesh",
                        RoutingId.from("local-node"),
                        7,
                        false,
                        ignored -> true,
                        snapshot));
    }

    @Test
    void closingSpotPayloadOwnerGenerationMismatchDoesNotLookLikeClosingThisIncarnation() {
        var snapshot = instanceSpotSnapshot(17, 8);

        assertFalse(
                ZLinkRelocationClosingRace.isClosingOrMissing(
                        ZLinkPlacementObjectKind.INSTANCE_SPOT,
                        "room-a",
                        17,
                        "mesh",
                        RoutingId.from("local-node"),
                        7,
                        false,
                        ignored -> true,
                        snapshot));
    }

    @Test
    void closingMismatchFailsRelocationButExtraMatchDoesNotReplaceOriginalFailure() {
        var wrongGeneration = instanceSpotSnapshot(18, 7);
        var unavailable =
                assertThrows(
                        CompletionException.class,
                        () ->
                                ZLinkRelocationClosingRace.settle(
                                                () -> null,
                                                () ->
                                                        CompletableFuture.completedFuture(
                                                                wrongGeneration),
                                                current ->
                                                        ZLinkRelocationClosingRace
                                                                .isClosingOrMissingForRelocation(
                                                                        ZLinkPlacementObjectKind
                                                                                .INSTANCE_SPOT,
                                                                        "room-a",
                                                                        17,
                                                                        "mesh",
                                                                        RoutingId.from(
                                                                                "local-node"),
                                                                        7,
                                                                        false,
                                                                        ignored -> false,
                                                                        current),
                                                () -> false,
                                                () ->
                                                        CompletableFuture.failedFuture(
                                                                new IllegalStateException(
                                                                        "unrelated failure")))
                                        .toCompletableFuture()
                                        .join());
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                ((ZLinkFrameworkException) unavailable.getCause()).kind());

        var sameIncarnation = instanceSpotSnapshot(17, 7);
        var original = new IllegalStateException("unrelated failure");
        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                ZLinkRelocationClosingRace.settle(
                                                () -> null,
                                                () ->
                                                        CompletableFuture.completedFuture(
                                                                sameIncarnation),
                                                current ->
                                                        ZLinkRelocationClosingRace
                                                                .isClosingOrMissingForRelocation(
                                                                        ZLinkPlacementObjectKind
                                                                                .INSTANCE_SPOT,
                                                                        "room-a",
                                                                        17,
                                                                        "mesh",
                                                                        RoutingId.from(
                                                                                "local-node"),
                                                                        7,
                                                                        false,
                                                                        ignored -> false,
                                                                        current),
                                                () -> false,
                                                () -> CompletableFuture.failedFuture(original))
                                        .toCompletableFuture()
                                        .join());
        assertSame(original, failure.getCause());
    }

    private static ZLinkAuthoritySnapshot instanceSpotSnapshot(
            long objectGeneration, long payloadNodeGeneration) {
        var rid = RoutingId.from("local-node");
        var payload =
                new ZLinkServiceAuthorityPayloadCodec()
                        .encodeInstance(
                                ZLinkServiceAuthorityPayloadCodec.State.CLOSING,
                                "room",
                                "room-a",
                                "owner",
                                3,
                                "mesh",
                                rid,
                                payloadNodeGeneration);
        var allocation =
                new ZLinkPlacementAllocation(
                        ZLinkPlacementAllocationState.ACTIVE,
                        ZLinkPlacementObjectKind.INSTANCE_SPOT,
                        "room",
                        new ZLinkMeshNodeDescriptorKey("mesh", rid),
                        7,
                        ZLinkPlacementCapacityBundle.spot(
                                ZLinkPlacementObjectKind.INSTANCE_SPOT, "room", 1));
        return ZLinkAuthoritySnapshotFixture.authoritySnapshot(
                "store-version",
                payload,
                objectGeneration,
                4,
                "owner",
                3,
                allocation,
                Instant.EPOCH);
    }

    @Test
    void activeClosingCasDelaysOperationAndExcludesWhenCommitted() throws Exception {
        var cas = new CompletableFuture<Boolean>();
        var started = new AtomicInteger();
        var result =
                ZLinkRelocationClosingRace.settle(
                                () -> cas,
                                () -> CompletableFuture.completedFuture(MISSING),
                                ignored -> false,
                                () -> false,
                                () -> {
                                    started.incrementAndGet();
                                    return CompletableFuture.completedFuture("moved");
                                })
                        .toCompletableFuture();

        assertEquals(0, started.get());
        assertFalse(result.isDone());
        cas.complete(true);
        assertEquals(Optional.empty(), result.get(3, TimeUnit.SECONDS));
        assertEquals(0, started.get());
    }

    @Test
    void activeClosingCasThatFailsAllowsOperationToMove() throws Exception {
        var cas = new CompletableFuture<Boolean>();
        var started = new AtomicInteger();
        var result =
                ZLinkRelocationClosingRace.settle(
                                () -> cas,
                                () -> CompletableFuture.completedFuture(MISSING),
                                ignored -> false,
                                () -> false,
                                () -> {
                                    started.incrementAndGet();
                                    return CompletableFuture.completedFuture("moved");
                                })
                        .toCompletableFuture();

        assertEquals(0, started.get());
        cas.complete(false);
        assertEquals(Optional.of("moved"), result.get(3, TimeUnit.SECONDS));
        assertEquals(1, started.get());
    }

    @Test
    void uncertainClosingCasPropagatesWithoutRunningOperation() {
        var uncertain =
                new ZLinkRelocationClosingRace.UncertainCommitFailure(
                        new IllegalStateException("write"), new IllegalStateException("read"));
        var started = new AtomicInteger();
        var result =
                ZLinkRelocationClosingRace.settle(
                                () -> CompletableFuture.failedFuture(uncertain),
                                () -> CompletableFuture.completedFuture(MISSING),
                                ignored -> true,
                                () -> false,
                                () -> {
                                    started.incrementAndGet();
                                    return CompletableFuture.completedFuture("moved");
                                })
                        .toCompletableFuture();

        var failure = assertThrows(CompletionException.class, result::join);
        assertSame(uncertain, failure.getCause());
        assertEquals(0, started.get());
    }

    @Test
    void failedOperationRetriesOnceAfterRacingClosingCasFails() throws Exception {
        var active = new AtomicReference<CompletableFuture<Boolean>>();
        var attempts = new AtomicInteger();
        var cas = new CompletableFuture<Boolean>();
        var result =
                ZLinkRelocationClosingRace.settle(
                                active::get,
                                () -> CompletableFuture.completedFuture(MISSING),
                                ignored -> false,
                                () -> false,
                                () -> {
                                    if (attempts.incrementAndGet() == 1) {
                                        active.set(cas);
                                        return CompletableFuture.failedFuture(
                                                new IllegalStateException("sealed by closing"));
                                    }
                                    return CompletableFuture.completedFuture("moved");
                                })
                        .toCompletableFuture();

        assertEquals(1, attempts.get());
        assertFalse(result.isDone());
        active.set(null);
        cas.complete(false);
        assertEquals(Optional.of("moved"), result.get(3, TimeUnit.SECONDS));
        assertEquals(2, attempts.get());
    }

    @Test
    void failedOperationExcludesWhenRacingClosingCasCommits() throws Exception {
        var active = new AtomicReference<CompletableFuture<Boolean>>();
        var attempts = new AtomicInteger();
        var cas = new CompletableFuture<Boolean>();
        var result =
                ZLinkRelocationClosingRace.settle(
                                active::get,
                                () -> CompletableFuture.completedFuture(MISSING),
                                ignored -> false,
                                () -> false,
                                () -> {
                                    attempts.incrementAndGet();
                                    active.set(cas);
                                    return CompletableFuture.failedFuture(
                                            new IllegalStateException("sealed by closing"));
                                })
                        .toCompletableFuture();

        assertFalse(result.isDone());
        cas.complete(true);
        assertEquals(Optional.empty(), result.get(3, TimeUnit.SECONDS));
        assertEquals(1, attempts.get());
    }

    @Test
    void failedOperationReReadsAuthorityAndPropagatesWhenNotClosing() {
        var original = new IllegalStateException("other failure");
        var readFailure = new IllegalStateException("read failed");
        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                ZLinkRelocationClosingRace.settle(
                                                () -> null,
                                                () ->
                                                        CompletableFuture
                                                                .<ZLinkAuthorityReadResult>
                                                                        failedFuture(readFailure),
                                                ignored -> true,
                                                () -> false,
                                                () -> CompletableFuture.failedFuture(original))
                                        .toCompletableFuture()
                                        .join());

        assertSame(original, failure.getCause());
        assertEquals(1, original.getSuppressed().length);
        assertSame(readFailure, original.getSuppressed()[0]);
    }

    @Test
    void raceWithClosingEndsWithoutWaitingForBlockedOperation() throws Exception {
        var closing = new CompletableFuture<Boolean>();
        var blocked = new CompletableFuture<String>();
        var result =
                ZLinkRelocationClosingRace.raceWithClosing(closing, () -> blocked)
                        .toCompletableFuture();

        assertFalse(result.isDone());
        closing.complete(true);
        assertTrue(result.get(3, TimeUnit.SECONDS).isEmpty());
        assertFalse(blocked.isDone());
    }

    @Test
    void resolveUncertainClosingClassifiesClosingReadyAndUncertain() throws Exception {
        var closing =
                ZLinkRelocationClosingRace.resolveUncertainClosing(
                                () -> CompletableFuture.completedFuture(MISSING),
                                ignored -> true,
                                ignored -> true)
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS);
        assertEquals(ZLinkRelocationClosingRace.UncertainClosingOutcome.CLOSING, closing.outcome());

        var ready =
                ZLinkRelocationClosingRace.resolveUncertainClosing(
                                () -> CompletableFuture.completedFuture(MISSING),
                                ignored -> false,
                                ignored -> true)
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS);
        assertEquals(ZLinkRelocationClosingRace.UncertainClosingOutcome.READY, ready.outcome());

        var failed =
                ZLinkRelocationClosingRace.resolveUncertainClosing(
                                () ->
                                        CompletableFuture.failedFuture(
                                                new IllegalStateException("read failed")),
                                ignored -> true,
                                ignored -> true)
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS);
        assertEquals(
                ZLinkRelocationClosingRace.UncertainClosingOutcome.STILL_UNCERTAIN,
                failed.outcome());

        var mismatchedClosing =
                ZLinkRelocationClosingRace.resolveUncertainClosing(
                                () ->
                                        CompletableFuture.completedFuture(
                                                instanceSpotSnapshot(18, 7)),
                                current ->
                                        ZLinkRelocationClosingRace.isClosingOrMissing(
                                                ZLinkPlacementObjectKind.INSTANCE_SPOT,
                                                "room-a",
                                                17,
                                                "mesh",
                                                RoutingId.from("local-node"),
                                                7,
                                                false,
                                                ignored -> true,
                                                current),
                                ignored -> false)
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS);
        assertEquals(
                ZLinkRelocationClosingRace.UncertainClosingOutcome.STILL_UNCERTAIN,
                mismatchedClosing.outcome());
    }
}
