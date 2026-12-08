package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Direct-transfer aggregate publication: authority records contain fences only. */
final class ZLinkAggregateRelocationCoordinatorTest {
    private static final ZLinkStoreCancellation NEVER = () -> false;

    @Test
    void commitsFenceWithoutStagingPayloadAndNormalizesAfterCutover() {
        FakeAuthorityStore authority = new FakeAuthorityStore();
        var coordinator = new ZLinkAggregateRelocationCoordinator(authority);
        var request = request();

        var prepared = coordinator.prepare(request, NEVER).toCompletableFuture().join();
        assertEquals(1, authority.prepareCount);
        var participant = authority.prepared.participants().getFirst();
        assertEquals(
                null,
                ZLinkCanonicalRelocationAuthorityStateCodec.decode(participant.authorityPayload()));
        assertNotNull(participant.relocation());
        assertEquals("prepared", participant.relocation().phase());
        var stagedOwner =
                new ZLinkServiceAuthorityPayloadCodec()
                        .decode(participant.authorityPayload())
                        .orElseThrow();
        assertEquals("owner-a", stagedOwner.ownerId());
        assertEquals(6, stagedOwner.ownerLeaseGeneration());

        var published =
                coordinator
                        .commit(prepared, java.util.List.of(), NEVER)
                        .toCompletableFuture()
                        .join();
        assertEquals(prepared.fence(), published.fence());
        assertEquals(1, authority.commitCount);

        coordinator.normalizePublished(prepared, NEVER).toCompletableFuture().join();

        var normalized = authority.rows.get("zla1:s:6:room-a");
        assertEquals(
                null, ZLinkCanonicalRelocationAuthorityStateCodec.decode(normalized.payload()));
        var payload =
                new ZLinkServiceAuthorityPayloadCodec().decode(normalized.payload()).orElseThrow();
        assertEquals("owner-b", payload.ownerId());
        assertEquals(12, payload.ownerLeaseGeneration());
        assertFalse(authority.progress.isPresent());
    }

    @Test
    void abortsOnlyThePreparedAuthorityFence() {
        FakeAuthorityStore authority = new FakeAuthorityStore();
        var coordinator = new ZLinkAggregateRelocationCoordinator(authority);
        var prepared = coordinator.prepare(request(), NEVER).toCompletableFuture().join();

        assertNull(coordinator.abort(prepared).toCompletableFuture().join());
        assertEquals(0, authority.abortCount);

        coordinator.abortPreparedFence(prepared.fence(), NEVER).toCompletableFuture().join();

        assertEquals(1, authority.abortCount);
        assertEquals(0, authority.commitCount);
    }

    @Test
    void rejectsPreparedSpotWithoutAnAggregateMarkerAsCapturedAuthority() {
        var authority = new FakeAuthorityStore();
        var coordinator = new ZLinkAggregateRelocationCoordinator(authority);
        var request = request();
        var key = request.participants().getFirst().authorityKey();
        var source = authority.rows.get(key);
        var relocation =
                ZLinkAuthorityRelocation.preparing(
                                source, source, request.aggregateId(), "0".repeat(64), 1)
                        .phase("captured");
        var prepared =
                relocation.forPreparedTarget(
                        request.targetOwner(),
                        request.targetDescriptor().rid(),
                        request.targetDescriptorLifecycleGeneration(),
                        request.targetAttemptGeneration());
        authority.rows.put(
                key,
                new ZLinkAuthoritySnapshot(
                        source.storeVersion(),
                        source.payload(),
                        source.objectGeneration(),
                        source.authorityOwnerGeneration(),
                        source.ownerId(),
                        source.ownerLeaseGeneration(),
                        source.allocation(),
                        source.pendingCreation(),
                        source.storeNow(),
                        prepared,
                        0));

        var failure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                coordinator
                                        .readCapturedAuthority(
                                                request.aggregateId(),
                                                key,
                                                request.targetOwner(),
                                                request.targetDescriptor().rid(),
                                                request.targetDescriptorLifecycleGeneration(),
                                                NEVER)
                                        .toCompletableFuture()
                                        .join());
        assertInstanceOf(
                ZLinkAggregateRelocationCoordinator.RelocationDataLostException.class,
                failure.getCause());
    }

    private static ZLinkAggregateRelocationCoordinator.Request request() {
        byte[] payload =
                new ZLinkServiceAuthorityPayloadCodec()
                        .encodeUser(
                                ZLinkServiceAuthorityPayloadCodec.State.READY,
                                "RoomSpot",
                                "room-a",
                                "owner-a",
                                6,
                                "game",
                                RoutingId.from("node-a"),
                                3);
        return new ZLinkAggregateRelocationCoordinator.Request(
                new UUID(0, 9),
                7,
                11,
                java.util.List.of(
                        new ZLinkAggregateRelocationCoordinator.Participant(
                                "zla1:s:6:room-a",
                                ZLinkPlacementObjectKind.USER_SPOT,
                                3,
                                5,
                                "version-1",
                                ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                payload,
                                new byte[] {'[', ']'})),
                goldenRoot(),
                new ZLinkMeshNodeDescriptorKey("game", RoutingId.from("node-b")),
                4,
                ZLinkPlacementCapacityBundle.spot(
                        ZLinkPlacementObjectKind.USER_SPOT, "RoomSpot", 1),
                new ZLinkLocationOwnerToken("owner-b", 12),
                "version-1");
    }

    private static byte[] goldenRoot() {
        Path fixture = ZLinkWireFiles.golden("relocation-envelope-v1.json");
        try {
            String json = Files.readString(fixture);
            int start = json.indexOf("\"logicalHex\": \"");
            if (start >= 0) {
                start += "\"logicalHex\": \"".length();
                return HexFormat.of()
                        .parseHex(json.substring(start, json.indexOf('"', start)));
            }
        } catch (IOException failure) {
            throw new IllegalStateException(failure);
        }
        throw new IllegalStateException("shared relocation fixture was not found");
    }

    private static final class FakeAuthorityStore extends ZLinkLocationStoreTestAdapter {
        private ZLinkAggregatePrepareRequest prepared;
        private Optional<ZLinkAggregateProgressSnapshot> progress = Optional.empty();
        private int prepareCount;
        private int commitCount;
        private int abortCount;
        private final Map<String, ZLinkAuthoritySnapshot> rows =
                new java.util.concurrent.ConcurrentHashMap<>();

        FakeAuthorityStore() {
            var request = request();
            var participant = request.participants().getFirst();
            rows.put(
                    participant.authorityKey(),
                    new ZLinkAuthoritySnapshot(
                            participant.expectedStoreVersion(),
                            participant.applicationAuthorityPayload(),
                            participant.objectGeneration(),
                            participant.authorityOwnerGeneration(),
                            "owner-a",
                            6,
                            new ZLinkPlacementAllocation(
                                    ZLinkPlacementAllocationState.ACTIVE,
                                    ZLinkPlacementObjectKind.USER_SPOT,
                                    "RoomSpot",
                                    new ZLinkMeshNodeDescriptorKey(
                                            "game", RoutingId.from("node-a")),
                                    3,
                                    request.capacityBundle()),
                            Instant.now()));
        }

        @Override
        public CompletionStage<ZLinkAggregatePrepareResult> prepareAggregate(
                ZLinkAggregatePrepareRequest request, ZLinkStoreCancellation cancellation) {
            prepareCount++;
            prepared = request;
            return CompletableFuture.completedFuture(
                    new ZLinkAggregatePrepared(
                            new ZLinkAggregateFence(
                                    request.aggregateId(), request.aggregateGeneration())));
        }

        @Override
        public CompletionStage<ZLinkAggregateCommitResult> commitAggregate(
                ZLinkAggregateFence fence,
                java.util.List<ZLinkRelocationReplyRow> acceptedReplies,
                ZLinkStoreCancellation cancellation,
                String representativeKey,
                long targetAttemptGeneration,
                String representativeStoreVersion) {
            commitCount++;
            for (var participant : prepared.participants()) {
                rows.put(
                        participant.authorityKey(),
                        new ZLinkAuthoritySnapshot(
                                "committed-" + participant.authorityKey(),
                                ZLinkAggregateRelocationCoordinator.committedAuthorityPayload(
                                        participant.authorityPayload(),
                                        prepared.targetDescriptor(),
                                        prepared.targetDescriptorLifecycleGeneration(),
                                        prepared.targetOwner(),
                                        participant.ownerTransition()),
                                participant.objectGeneration(),
                                participant.sourceAuthorityOwnerGeneration() + 1,
                                prepared.targetOwner().ownerId(),
                                prepared.targetOwner().leaseGeneration(),
                                new ZLinkPlacementAllocation(
                                        ZLinkPlacementAllocationState.ACTIVE,
                                        ZLinkPlacementObjectKind.USER_SPOT,
                                        "RoomSpot",
                                        prepared.targetDescriptor(),
                                        prepared.targetDescriptorLifecycleGeneration(),
                                        prepared.capacityBundle()),
                                Optional.empty(),
                                Instant.now(),
                                participant.relocation().phase("committed"),
                                prepared.aggregateGeneration()));
            }
            progress =
                    Optional.of(
                            new ZLinkAggregateProgressSnapshot(
                                    fence, "aggregate-commit-" + commitCount, prepared));
            return CompletableFuture.completedFuture(ZLinkAggregateCommitResult.COMMITTED);
        }

        @Override
        public CompletionStage<Optional<ZLinkAggregateProgressSnapshot>> readAggregateProgress(
                ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
            return CompletableFuture.completedFuture(progress);
        }

        @Override
        public CompletionStage<Boolean> removeAggregateProgress(
                ZLinkAggregateFence fence,
                String expectedStoreVersion,
                ZLinkStoreCancellation cancellation) {
            if (progress.isPresent()
                    && progress.get().storeVersion().equals(expectedStoreVersion)) {
                progress = Optional.empty();
                return CompletableFuture.completedFuture(true);
            }
            return CompletableFuture.completedFuture(false);
        }

        @Override
        public CompletionStage<ZLinkAuthorityReadResult> read(
                String key, ZLinkStoreCancellation cancellation) {
            var current = rows.get(key);
            return CompletableFuture.completedFuture(
                    current == null ? new ZLinkAuthorityMissing(Instant.now()) : current);
        }

        @Override
        public CompletionStage<ZLinkAuthorityWriteResult> compareExchange(
                String key,
                ZLinkAuthorityExpectation expectation,
                ZLinkAuthorityMutation mutation,
                ZLinkStoreCancellation cancellation) {
            var current = rows.get(key);
            if (!(expectation instanceof ZLinkAuthorityExpectFound found)
                    || !(mutation instanceof ZLinkAuthorityPut put)
                    || current == null
                    || !current.storeVersion().equals(found.storeVersion())) {
                return CompletableFuture.completedFuture(
                        new ZLinkAuthorityConflict(
                                current == null
                                        ? new ZLinkAuthorityMissing(Instant.now())
                                        : current));
            }
            var stored =
                    new ZLinkAuthoritySnapshot(
                            "normalized-" + key + "-" + current.storeVersion(),
                            put.payload(),
                            current.objectGeneration(),
                            current.authorityOwnerGeneration(),
                            current.ownerId(),
                            current.ownerLeaseGeneration(),
                            current.allocation(),
                            Optional.empty(),
                            Instant.now(),
                            put.replaceRelocation() ? put.relocation() : current.relocation(),
                            current.aggregateGeneration());
            rows.put(key, stored);
            return CompletableFuture.completedFuture(
                    new ZLinkAuthorityStored(
                            stored.storeVersion(),
                            stored.payload(),
                            stored.objectGeneration(),
                            stored.authorityOwnerGeneration(),
                            stored.ownerId(),
                            stored.ownerLeaseGeneration(),
                            stored.allocation(),
                            stored.storeNow()));
        }

        @Override
        public CompletionStage<ZLinkAggregateAbortResult> abortAggregate(
                ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
            abortCount++;
            return CompletableFuture.completedFuture(ZLinkAggregateAbortResult.ABORTED);
        }
    }
}
