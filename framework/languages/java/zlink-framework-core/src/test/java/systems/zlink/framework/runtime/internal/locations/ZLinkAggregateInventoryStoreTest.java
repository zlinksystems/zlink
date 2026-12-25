package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture.authoritySnapshot;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreDelete;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreMissingCondition;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanItem;
import systems.zlink.framework.locationprovider.ZLinkStoreScanPageResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;
import systems.zlink.framework.spots.ZLinkSpotKind;
import systems.zlink.framework.testing.ZLinkReplaceableStore;

import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.stream.Stream;

final class ZLinkAggregateInventoryStoreTest {
    private static final HexFormat HEX = HexFormat.of();
    private static final JsonNode GOLDEN = ZLinkLocationGolden.readAggregateStorage();

    @Test
    void singletonSpotRootMatchesCanonicalWireRegression() throws Exception {
        var vector =
                new ObjectMapper()
                        .readTree(
                                java.nio.file.Files.readString(
                                        systems.zlink.framework.testfixtures.ZLinkWireFiles.golden(
                                                "canonical-wire-regressions-v1.json")))
                        .path("E");
        var input = vector.path("input");
        var expected = vector.path("expected");
        var participant =
                new ZLinkAggregateParticipant(
                        input.path("authorityKey").asText(),
                        1,
                        1,
                        input.path("expectedStoreVersion").asText(),
                        ZLinkAuthorityGenerationTransition.PRESERVE,
                        HEX.parseHex(input.path("authorityPayloadHex").asText()),
                        HEX.parseHex(input.path("membershipMutationHex").asText()));
        assertEquals(
                expected.path("digestSha256").asText(),
                HEX.formatHex(ZLinkAggregateInventoryStore.digest(List.of(participant))));
        assertEquals(
                expected.path("sourceInventorySha256").asText(),
                expected.path("digestSha256").asText());
    }

    /**
     * Golden E through the production inventory writer: a single-participant Spot still stores its
     * inventory root record, and that record is the canonical golden root.
     */
    @Test
    void singletonSpotStoreWritesCanonicalWireRegressionRoot() throws Exception {
        var vector =
                new ObjectMapper()
                        .readTree(
                                java.nio.file.Files.readString(
                                        systems.zlink.framework.testfixtures.ZLinkWireFiles.golden(
                                                "canonical-wire-regressions-v1.json")))
                        .path("E");
        var input = vector.path("input");
        var expected = vector.path("expected");
        var participant =
                new ZLinkAggregateParticipant(
                        input.path("authorityKey").asText(),
                        1,
                        1,
                        input.path("expectedStoreVersion").asText(),
                        ZLinkAuthorityGenerationTransition.PRESERVE,
                        HEX.parseHex(input.path("authorityPayloadHex").asText()),
                        HEX.parseHex(input.path("membershipMutationHex").asText()));
        var fence =
                new ZLinkAggregateFence(UUID.fromString("01234567-89ab-cdef-0123-456789abcdef"), 1);
        var provider = new ZLinkInMemoryProviderLocationStore();

        byte[] digest =
                new ZLinkAggregateInventoryStore(provider)
                        .store(fence, List.of(participant), () -> false)
                        .toCompletableFuture()
                        .join();

        assertEquals(expected.path("digestSha256").asText(), HEX.formatHex(digest));
        var stored =
                (ZLinkStoreScanPageResult)
                        provider.scan(
                                        new ZLinkStoreScanRequest(
                                                "zlink:v11:aggregate-inventory:"
                                                        + fence.aggregateId()
                                                        + ":1:",
                                                null,
                                                1_000),
                                        () -> false)
                                .toCompletableFuture()
                                .join();
        var keys = stored.value().items().stream().map(item -> item.key().value()).toList();
        assertTrue(
                keys.contains(ZLinkAggregateInventoryStore.rootKey(fence).value()),
                "inventory root record is missing; stored records: " + keys);
        assertArrayEquals(
                HEX.parseHex(expected.path("rootJcsHex").asText()),
                read(provider, ZLinkAggregateInventoryStore.rootKey(fence)));
    }

    @Test
    void exportStandaloneActorCommitGolden() throws java.io.IOException {
        var vector = GOLDEN.required("standaloneActorCommit");
        var input = vector.required("input");
        var source = input.required("source");
        var entry = source.required("entrySpot");
        String actorId = input.required("actorId").asText();
        String stableType = input.required("stableType").asText();
        String owner = source.required("ownerId").asText();
        long lease = source.required("ownerLeaseGeneration").asLong();
        String mesh = source.required("meshName").asText();
        var node = RoutingId.from(HEX.parseHex(source.required("routingIdHex").asText()));
        long generation = source.required("nodeGeneration").asLong();
        byte[] payload =
                new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                stableType,
                                actorId,
                                entry.required("id").asText(),
                                entry.required("generation").asLong(),
                                ZLinkSpotKind.ENTRY.value(),
                                owner,
                                lease,
                                mesh,
                                node,
                                generation);
        var participant =
                new ZLinkAggregateParticipant(
                        ZLinkAuthorityKeyCodec.actor(actorId),
                        input.required("objectGeneration").asLong(),
                        input.required("sourceAuthorityOwnerGeneration").asLong(),
                        input.required("expectedStoreVersion").asText(),
                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                        payload,
                        "[]".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        String digest = HEX.formatHex(ZLinkAggregateInventoryStore.digest(List.of(participant)));
        var sourceSnapshot =
                authoritySnapshot(
                        input.required("expectedStoreVersion").asText(),
                        payload,
                        input.required("objectGeneration").asLong(),
                        input.required("sourceAuthorityOwnerGeneration").asLong(),
                        owner,
                        lease,
                        new ZLinkPlacementAllocation(
                                ZLinkPlacementAllocationState.ACTIVE,
                                systems.zlink.framework.locations.ZLinkPlacementObjectKind.ACTOR,
                                stableType,
                                new ZLinkMeshNodeDescriptorKey(mesh, node),
                                generation,
                                ZLinkPlacementCapacityBundle.actor(1)),
                        Instant.now());
        assertArrayEquals(
                payload,
                ZLinkAggregateRelocationCoordinator.inventoryAuthorityPayload(sourceSnapshot));
        var mapper = new ObjectMapper();
        var expected =
                mapper.createObjectNode()
                        .put("sourceAuthorityPayloadHex", HEX.formatHex(payload))
                        .put("digestSha256", digest);
        String output = System.getenv("ZLINK_STANDALONE_ACTOR_GOLDEN_OUTPUT");
        if (output == null) {
            assertEquals(vector.required("expected"), expected);
        } else {
            mapper.writerWithDefaultPrettyPrinter().writeValue(Path.of(output).toFile(), expected);
        }
    }

    @Test
    void everyInventoryBatchRequiresAMissingRootAndTheLeaseOfTheWriter() {
        var request = goldenRequest(nodes(GOLDEN.required("cases")).findFirst().orElseThrow());
        var root =
                new ZLinkStoreMissingCondition(
                        ZLinkAggregateInventoryStore.rootKey(
                                new ZLinkAggregateFence(
                                        request.aggregateId(), request.aggregateGeneration())));
        var provider = new ZLinkReplaceableStore();
        var writer = heldLease(provider);
        provider.writes.clear();

        new ZLinkAggregateInventoryStore(provider, writer)
                .store(request, () -> false)
                .toCompletableFuture()
                .join();

        var token = writer.token().orElseThrow();
        var lease =
                ZLinkOwnerLeaseRecordCodec.valueCondition(token.ownerId(), token.leaseGeneration());
        assertTrue(provider.writes.size() > 1);
        for (var batch : provider.writes) {
            assertTrue(batch.conditions().contains(root), batch::toString);
            assertTrue(ZLinkReplaceableStore.requires(batch, lease), batch::toString);
        }
    }

    /** The Store is emptied before each of the batches in turn. */
    @Test
    void anInventoryIsNotWrittenAgainAfterTheStoreWasEmptied() {
        var request = goldenRequest(nodes(GOLDEN.required("cases")).findFirst().orElseThrow());
        var whole = new ZLinkReplaceableStore();
        var lease = heldLease(whole);
        whole.writes.clear();
        new ZLinkAggregateInventoryStore(whole, lease)
                .store(request, () -> false)
                .toCompletableFuture()
                .join();

        for (int before = 0; before < whole.writes.size(); before++) {
            var provider = new ZLinkReplaceableStore();
            var inventory = new ZLinkAggregateInventoryStore(provider, heldLease(provider));
            emptyBefore(provider, before);
            var failure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    inventory
                                            .store(request, () -> false)
                                            .toCompletableFuture()
                                            .join());
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertEquals(List.of(), provider.keys());
        }
    }

    private static void emptyBefore(ZLinkReplaceableStore provider, int remaining) {
        provider.beforeNextWrite =
                remaining == 0 ? provider::empty : () -> emptyBefore(provider, remaining - 1);
    }

    private static ZLinkWriterLease heldLease(ZLinkLocationStore provider) {
        var claimed =
                assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        new ZLinkProviderLocationRepository(provider)
                                .claimOwnerLease("writer", java.time.Duration.ofMinutes(1))
                                .toCompletableFuture()
                                .join());
        var writer = new ZLinkWriterLease();
        writer.hold(claimed.token());
        return writer;
    }

    @Test
    void missingSealedAggregateRootRejectsInventoryLoad() {
        var vector = nodes(GOLDEN.required("cases")).findFirst().orElseThrow();
        var request = goldenRequest(vector);
        var fence = new ZLinkAggregateFence(request.aggregateId(), request.aggregateGeneration());
        var provider = new ZLinkInMemoryProviderLocationStore();
        var store = new ZLinkAggregateInventoryStore(provider);
        store.store(request, () -> false).toCompletableFuture().join();
        provider.write(
                        new ZLinkStoreWriteRequest(
                                List.of(),
                                List.of(
                                        new ZLinkStoreDelete(
                                                ZLinkLocationGolden.providerKey(
                                                        vector.required("root")
                                                                .required("key")
                                                                .asText())))),
                        () -> false)
                .toCompletableFuture()
                .join();

        var failure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                store.load(
                                                fence,
                                                request.participants().size(),
                                                request.inventoryDigest(),
                                                () -> false)
                                        .toCompletableFuture()
                                        .join());
        assertInstanceOf(
                ZLinkAggregateRelocationCoordinator.RelocationDataLostException.class,
                failure.getCause());
    }

    @Test
    void legacyInventoryCleanupDeletesRecordsBeforeAggregateMarker() {
        JsonNode vector = nodes(GOLDEN.get("cases")).findFirst().orElseThrow();
        var request = goldenRequest(vector);
        var fence = new ZLinkAggregateFence(request.aggregateId(), request.aggregateGeneration());
        var provider = new ZLinkInMemoryProviderLocationStore();
        var store = new ZLinkAggregateInventoryStore(provider);
        store.store(fence, request.participants(), () -> false).toCompletableFuture().join();
        provider.write(
                        new ZLinkStoreWriteRequest(
                                List.of(),
                                List.of(
                                        new ZLinkStorePut(
                                                ZLinkProviderAuthorityRepository.aggregateKey(
                                                        fence),
                                                new byte[] {1},
                                                null))),
                        () -> false)
                .toCompletableFuture()
                .join();

        store.delete(fence, () -> false).toCompletableFuture().join();

        var scan =
                (ZLinkStoreScanPageResult)
                        provider.scan(
                                        new ZLinkStoreScanRequest(
                                                "zlink:v11:aggregate-inventory:"
                                                        + fence.aggregateId()
                                                        + ":"
                                                        + fence.aggregateGeneration()
                                                        + ":",
                                                null,
                                                1_000),
                                        () -> false)
                                .toCompletableFuture()
                                .join();
        assertTrue(scan.value().items().isEmpty());
    }

    static Stream<String> acceptedCases() {
        return nodes(GOLDEN.get("cases")).map(vector -> vector.get("name").asText());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("acceptedCases")
    void writesCanonicalGoldenInventory(String name) {
        JsonNode vector = named("cases", name);
        var request = goldenRequest(vector);
        var fence = new ZLinkAggregateFence(request.aggregateId(), request.aggregateGeneration());
        var provider = new ZLinkInMemoryProviderLocationStore();
        var store = new ZLinkAggregateInventoryStore(provider);
        byte[] digest =
                store.store(fence, request.participants(), () -> false)
                        .toCompletableFuture()
                        .join();
        assertArrayEquals(request.inventoryDigest(), digest);
        assertEquals(
                ZLinkLocationGolden.providerKey(vector.get("aggregate").get("key").asText()),
                ZLinkProviderAuthorityRepository.aggregateKey(fence));
        assertArrayEquals(
                HEX.parseHex(vector.get("aggregate").get("jcsHex").asText()),
                ZLinkProviderAuthorityRepository.encodeAggregate(
                        ZLinkProviderAuthorityRepository.AGGREGATE_PREPARED, request));
        for (var value :
                Stream.concat(Stream.of(vector.get("root")), nodes(vector.get("pages"))).toList()) {
            assertArrayEquals(
                    HEX.parseHex(value.get("jcsHex").asText()),
                    read(provider, ZLinkLocationGolden.providerKey(value.get("key").asText())));
        }
        for (int index = 0; index < request.participants().size(); index++) {
            var participant = request.participants().get(index);
            String prefix =
                    vector.get("root")
                            .get("key")
                            .asText()
                            .replaceFirst("root$", "participant:" + index + ":");
            assertArrayEquals(
                    participant.authorityPayload(),
                    read(provider, ZLinkLocationGolden.providerKey(prefix + "authorityPayload")));
            assertArrayEquals(
                    participant.membershipMutation(),
                    read(provider, ZLinkLocationGolden.providerKey(prefix + "membershipMutation")));
        }
        assertEquals(
                request.participants().size(),
                store.load(fence, request.participants().size(), digest, () -> false)
                        .toCompletableFuture()
                        .join()
                        .size());
    }

    private static ZLinkAggregatePrepareRequest goldenRequest(JsonNode vector) {
        var aggregate = vector.get("aggregate").get("decoded");
        var participants = ZLinkLocationGolden.participants(vector);
        var descriptor = aggregate.get("targetDescriptor");
        return new ZLinkAggregatePrepareRequest(
                UUID.fromString(aggregate.get("aggregateId").asText()),
                Long.parseLong(aggregate.get("aggregateGeneration").asText()),
                participants,
                HEX.parseHex(aggregate.get("inventoryDigestSha256").asText()),
                new ZLinkMeshNodeDescriptorKey(
                        descriptor.get("meshName").asText(),
                        RoutingId.fromHex(descriptor.get("routingIdHex").asText())),
                Long.parseUnsignedLong(
                        aggregate.get("targetDescriptorLifecycleGeneration").asText()),
                ZLinkPlacementCapacityBundle.actor(participants.size()),
                new ZLinkLocationOwnerToken(
                        aggregate.get("targetOwner").get("ownerId").asText(),
                        Long.parseLong(
                                aggregate
                                        .get("targetOwner")
                                        .get("ownerLeaseGeneration")
                                        .asText())));
    }

    private static byte[] read(ZLinkInMemoryProviderLocationStore provider, ZLinkStoreKey key) {
        return assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(key, () -> false).toCompletableFuture().join())
                .value()
                .bytes();
    }

    @Test
    void highBitDescriptorLifecycleTokenIsAcceptedByStoreRequests() {
        long highBit = Long.MIN_VALUE;
        var descriptor = new ZLinkMeshNodeDescriptorKey("game", RoutingId.from("node-b"));
        var owner = new ZLinkLocationOwnerToken("owner-b", 1);
        assertEquals(
                highBit,
                new ZLinkObjectReservation(
                                "authority",
                                "store",
                                1,
                                1,
                                "reservation",
                                descriptor,
                                highBit,
                                owner)
                        .targetDescriptorLifecycleGeneration());
        assertEquals(
                highBit,
                new ZLinkAggregatePrepareRequest(
                                UUID.randomUUID(),
                                1,
                                List.of(
                                        new ZLinkAggregateParticipant(
                                                "authority",
                                                1,
                                                1,
                                                "store",
                                                ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                                new byte[0],
                                                new byte[0])),
                                new byte[32],
                                descriptor,
                                highBit,
                                ZLinkPlacementCapacityBundle.actor(1),
                                owner)
                        .targetDescriptorLifecycleGeneration());
        assertEquals(
                highBit,
                new ZLinkAggregateRelocationCoordinator.Request(
                                UUID.randomUUID(),
                                1,
                                2,
                                List.of(
                                        new ZLinkAggregateRelocationCoordinator.Participant(
                                                "authority",
                                                systems.zlink.framework.locations
                                                        .ZLinkPlacementObjectKind.ACTOR,
                                                1,
                                                1,
                                                "store",
                                                ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                                new byte[0],
                                                new byte[0])),
                                ZLinkRelocationStreamFixture.placeholder(),
                                descriptor,
                                highBit,
                                ZLinkPlacementCapacityBundle.actor(1),
                                owner,
                                "store")
                        .targetDescriptorLifecycleGeneration());
    }

    @Test
    void sealedInventoryRetryLeavesPartiallyCleanedRecordsMissing() {
        var provider = new RecordingLocationStore(false);
        var inventory = new ZLinkAggregateInventoryStore(provider);
        var participants = participants(2, 1);
        var fence = new ZLinkAggregateFence(UUID.randomUUID(), 1);
        ZLinkStoreCancellation cancellation = () -> false;
        inventory.store(fence, participants, cancellation).toCompletableFuture().join();

        var payload = provider.writes.getFirst().mutations().getFirst().key();
        var page = provider.writes.get(1).mutations().getFirst().key();
        var root = provider.writes.getLast().mutations().getFirst().key();
        provider.delegate
                .write(
                        new ZLinkStoreWriteRequest(
                                List.of(),
                                List.of(new ZLinkStoreDelete(payload), new ZLinkStoreDelete(page))),
                        cancellation)
                .toCompletableFuture()
                .join();
        assertInstanceOf(
                ZLinkStoreReadFound.class,
                provider.read(root, cancellation).toCompletableFuture().join());

        provider.writes.clear();
        inventory.store(fence, participants, cancellation).toCompletableFuture().join();
        for (var key : List.of(payload, page)) {
            assertInstanceOf(
                    ZLinkStoreReadMissing.class,
                    provider.read(key, cancellation).toCompletableFuture().join());
        }
        assertTrue(provider.writes.isEmpty());
    }

    @Test
    void inventoryWriteBatchesSplitAfter2048UniqueKeys() {
        var provider = new RecordingLocationStore(false);
        var participants = participants(1_025, 1);
        var fence = new ZLinkAggregateFence(UUID.randomUUID(), 1);

        new ZLinkAggregateInventoryStore(provider)
                .store(fence, participants, () -> false)
                .toCompletableFuture()
                .join();

        assertEquals(2_047, uniqueKeys(provider.writes.get(0)));
        assertEquals(2_046, provider.writes.get(0).mutations().size());
        assertEquals(5, uniqueKeys(provider.writes.get(1)));
        assertWithinBatchLimits(provider.writes);
    }

    @Test
    void inventoryWriteUsesTwentyTwoProviderWritesFor10100Participants() {
        var provider = new RecordingLocationStore(false);
        var participants = participants(10_100, 1);
        var fence = new ZLinkAggregateFence(UUID.randomUUID(), 1);

        new ZLinkAggregateInventoryStore(provider)
                .store(fence, participants, () -> false)
                .toCompletableFuture()
                .join();

        assertEquals(22, provider.writes.size());
        assertTrue(
                provider.writes.subList(0, 10).stream()
                        .allMatch(
                                request ->
                                        request.mutations().stream()
                                                .allMatch(
                                                        mutation ->
                                                                mutation.key()
                                                                        .value()
                                                                        .contains(
                                                                                ":participant:"))));
        assertTrue(
                provider.writes.subList(10, 21).stream()
                        .allMatch(
                                request ->
                                        request.mutations()
                                                .getFirst()
                                                .key()
                                                .value()
                                                .contains(":page:")));
        assertTrue(
                provider.writes.getLast().mutations().getFirst().key().value().endsWith(":root"));
    }

    @Test
    void inventoryWriteBatchesSplitAtFourMiBEncodedRequestLimit() {
        var provider = new RecordingLocationStore(false);
        var participants = participants(3, 750_000);
        var fence = new ZLinkAggregateFence(UUID.randomUUID(), 1);

        new ZLinkAggregateInventoryStore(provider)
                .store(fence, participants, () -> false)
                .toCompletableFuture()
                .join();

        assertEquals(4, provider.writes.get(0).mutations().size());
        assertEquals(2, provider.writes.get(1).mutations().size());
        assertWithinBatchLimits(provider.writes);
    }

    @Test
    void batchConflictAcceptsIdenticalExistingValueAndRetriesOnlyMissingKeys() {
        var provider = new RecordingLocationStore(true);
        var participants = participants(3, 1);
        var fence = new ZLinkAggregateFence(UUID.randomUUID(), 1);

        new ZLinkAggregateInventoryStore(provider)
                .store(fence, participants, () -> false)
                .toCompletableFuture()
                .join();

        assertEquals(6, provider.writes.get(0).mutations().size());
        assertEquals(5, provider.writes.get(1).mutations().size());
    }

    @Test
    void batchConflictRejectsDifferentExistingValue() {
        var provider = new RecordingLocationStore(false);
        provider.seedDifferentValueOnFirstWrite = true;
        var participants = participants(3, 1);
        var fence = new ZLinkAggregateFence(UUID.randomUUID(), 1);

        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                new ZLinkAggregateInventoryStore(provider)
                                        .store(fence, participants, () -> false)
                                        .toCompletableFuture()
                                        .join());

        assertInstanceOf(
                ZLinkAggregateInventoryStore.InventoryConflictException.class, failure.getCause());
        assertEquals(1, provider.writes.size());
    }

    private static List<ZLinkAggregateParticipant> participants(int count, int bodyBytes) {
        var result = new ArrayList<ZLinkAggregateParticipant>(count);
        for (int index = 0; index < count; index++) {
            result.add(
                    new ZLinkAggregateParticipant(
                            ZLinkAuthorityKeyCodec.actor(String.format("actor-%05d", index)),
                            1,
                            1,
                            "v1",
                            ZLinkAuthorityGenerationTransition.PRESERVE,
                            new byte[bodyBytes],
                            new byte[bodyBytes]));
        }
        result.sort(Comparator.comparing(ZLinkAggregateParticipant::authorityKey));
        return result;
    }

    private static int uniqueKeys(ZLinkStoreWriteRequest request) {
        var keys = new HashSet<ZLinkStoreKey>();
        request.conditions().forEach(condition -> keys.addAll(condition.keys()));
        request.mutations().forEach(mutation -> keys.add(mutation.key()));
        return keys.size();
    }

    private static void assertWithinBatchLimits(List<ZLinkStoreWriteRequest> writes) {
        for (var request : writes) {
            assertTrue(uniqueKeys(request) <= 2_048);
            assertEquals(
                    systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits
                            .BatchLimit.WITHIN_LIMITS,
                    systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits
                            .batchLimit(request));
        }
    }

    private static final class RecordingLocationStore implements ZLinkLocationStore {
        private final ZLinkInMemoryProviderLocationStore delegate =
                new ZLinkInMemoryProviderLocationStore();
        private final List<ZLinkStoreWriteRequest> writes = new ArrayList<>();
        private boolean seedDifferentValueOnFirstWrite;
        private final boolean seedIdenticalValueOnFirstWrite;
        private boolean seeded;

        private RecordingLocationStore(boolean seedIdenticalValueOnFirstWrite) {
            this.seedIdenticalValueOnFirstWrite = seedIdenticalValueOnFirstWrite;
        }

        @Override
        public java.util.concurrent.CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation);
        }

        @Override
        public java.util.concurrent.CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            if (!seeded && (seedIdenticalValueOnFirstWrite || seedDifferentValueOnFirstWrite)) {
                var first = (ZLinkStorePut) request.mutations().getFirst();
                byte[] bytes = first.bytes();
                if (seedDifferentValueOnFirstWrite) bytes[0] ^= 1;
                delegate.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(new ZLinkStoreMissingCondition(first.key())),
                                        List.of(new ZLinkStorePut(first.key(), bytes, null))),
                                cancellation)
                        .toCompletableFuture()
                        .join();
                seeded = true;
            }
            writes.add(request);
            return delegate.write(request, cancellation);
        }

        @Override
        public java.util.concurrent.CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }

    @Test
    void storesAndReadsInventoryAcrossTheLeafPageBound() {
        List<ZLinkAggregateParticipant> participants = new ArrayList<>();
        for (int index = 0; index < 2_050; index++) {
            participants.add(
                    new ZLinkAggregateParticipant(
                            "zla1:a:9:test-%04d".formatted(index),
                            index + 1L,
                            index + 2L,
                            "version-" + index,
                            ZLinkAuthorityGenerationTransition.NEW_OWNER,
                            new byte[] {(byte) index, 1, 2},
                            new byte[] {(byte) index, 3}));
        }
        var request =
                new ZLinkAggregatePrepareRequest(
                        UUID.randomUUID(),
                        1,
                        participants,
                        new ZLinkMeshNodeDescriptorKey("game", RoutingId.from("node-b")),
                        1,
                        ZLinkPlacementCapacityBundle.actor(2_050),
                        new ZLinkLocationOwnerToken("owner-b", 1));
        var fence = new ZLinkAggregateFence(request.aggregateId(), request.aggregateGeneration());
        var store = new ZLinkAggregateInventoryStore(new ZLinkInMemoryProviderLocationStore());

        store.store(request, () -> false).toCompletableFuture().join();
        var loaded =
                store.load(
                                fence,
                                participants.size(),
                                ZLinkAggregateInventoryStore.digest(participants),
                                () -> false)
                        .toCompletableFuture()
                        .join();

        assertEquals(participants.size(), loaded.size());
        for (int index = 0; index < participants.size(); index++) {
            assertEquals(participants.get(index).authorityKey(), loaded.get(index).authorityKey());
            assertEquals(
                    participants.get(index).expectedStoreVersion(),
                    loaded.get(index).expectedStoreVersion());
            assertArrayEquals(
                    participants.get(index).authorityPayload(),
                    loaded.get(index).authorityPayload());
            assertArrayEquals(
                    participants.get(index).membershipMutation(),
                    loaded.get(index).membershipMutation());
        }
    }

    @Test
    void cleanupUsesSmallScanPagesAndDeletesEveryInventoryValue() {
        var backing = new ZLinkInMemoryProviderLocationStore();
        var provider = new ScanLimitProvider(backing);
        var participants = new ArrayList<ZLinkAggregateParticipant>();
        for (int index = 0; index < 1_001; index++) {
            participants.add(
                    new ZLinkAggregateParticipant(
                            ZLinkAuthorityKeyCodec.actor("page-%03d".formatted(index)),
                            index + 1L,
                            index + 2L,
                            "v" + index,
                            ZLinkAuthorityGenerationTransition.NEW_OWNER,
                            new byte[] {(byte) index},
                            new byte[] {(byte) (index + 1)}));
        }
        var request =
                new ZLinkAggregatePrepareRequest(
                        UUID.randomUUID(),
                        3,
                        participants,
                        new ZLinkMeshNodeDescriptorKey("game", RoutingId.from("node-b")),
                        1,
                        ZLinkPlacementCapacityBundle.actor(1_001),
                        new ZLinkLocationOwnerToken("owner-b", 1));
        var fence = new ZLinkAggregateFence(request.aggregateId(), 3);
        var store = new ZLinkAggregateInventoryStore(provider);
        store.store(request, () -> false).toCompletableFuture().join();
        store.delete(fence, () -> false).toCompletableFuture().join();
        store.delete(fence, () -> false).toCompletableFuture().join();
        assertTrue(provider.maxLimit <= 64);
        assertTrue(
                backing.scan(
                                                new ZLinkStoreScanRequest(
                                                        "zlink:v11:aggregate-inventory:"
                                                                + fence.aggregateId()
                                                                + ":3:",
                                                        null,
                                                        1_000),
                                                () -> false)
                                        .toCompletableFuture()
                                        .join()
                                instanceof ZLinkStoreScanPageResult page
                        && page.value().items().isEmpty());
    }

    @Test
    void cleanupBoundsConcurrentParticipantReads() {
        var backing = new ZLinkInMemoryProviderLocationStore();
        var participants = new ArrayList<ZLinkAggregateParticipant>();
        for (int index = 0; index < 40; index++) {
            participants.add(
                    new ZLinkAggregateParticipant(
                            ZLinkAuthorityKeyCodec.actor("read-%03d".formatted(index)),
                            index + 1L,
                            index + 2L,
                            "v" + index,
                            ZLinkAuthorityGenerationTransition.NEW_OWNER,
                            new byte[] {(byte) index},
                            new byte[] {(byte) (index + 1)}));
        }
        var fence = new ZLinkAggregateFence(UUID.randomUUID(), 4);
        byte[] digest =
                new ZLinkAggregateInventoryStore(backing)
                        .store(fence, participants, () -> false)
                        .toCompletableFuture()
                        .join();
        var provider = new ReadConcurrencyProvider(backing);

        new ZLinkAggregateInventoryStore(provider)
                .delete(fence, digest, () -> false)
                .toCompletableFuture()
                .join();

        assertTrue(provider.maxConcurrentReads <= 1);
    }

    @Test
    void cleanupRestartLimitIsUnavailable() {
        var backing = new ZLinkInMemoryProviderLocationStore();
        var participant =
                new ZLinkAggregateParticipant(
                        ZLinkAuthorityKeyCodec.actor("restart-limit"),
                        1,
                        2,
                        "v1",
                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                        new byte[] {1},
                        new byte[] {2});
        var fence = new ZLinkAggregateFence(UUID.randomUUID(), 5);
        new ZLinkAggregateInventoryStore(backing)
                .store(fence, List.of(participant), () -> false)
                .toCompletableFuture()
                .join();
        var provider = new ExpiredScanProvider(backing);

        var failure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                new ZLinkAggregateInventoryStore(provider)
                                        .delete(fence, null, () -> false)
                                        .toCompletableFuture()
                                        .join());

        var frameworkFailure =
                assertInstanceOf(
                        systems.zlink.framework.errors.ZLinkFrameworkException.class,
                        failure.getCause());
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                frameworkFailure.kind());
    }

    @Test
    void cleanupReverifiesWhenParticipantVersionChangesBeforeDelete() {
        var backing = new ZLinkInMemoryProviderLocationStore();
        var fence = new ZLinkAggregateFence(UUID.randomUUID(), 6);
        var participants =
                List.of(
                        new ZLinkAggregateParticipant(
                                ZLinkAuthorityKeyCodec.actor("version-race"),
                                1,
                                2,
                                "v1",
                                ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                new byte[] {1},
                                new byte[] {2}));
        byte[] digest =
                new ZLinkAggregateInventoryStore(backing)
                        .store(fence, participants, () -> false)
                        .toCompletableFuture()
                        .join();
        var provider = new ParticipantVersionRaceProvider(backing, false, false);

        new ZLinkAggregateInventoryStore(provider)
                .delete(fence, digest, () -> false)
                .toCompletableFuture()
                .join();

        assertEquals(1, provider.versionBumps);
        assertTrue(
                provider.rootReadCount > 2,
                "version conflict must restart inventory verification: root reads="
                        + provider.rootReadCount);
        assertTrue(
                provider.targetReadCount >= 2,
                "changed participant must be read again before deletion: reads="
                        + provider.targetReadCount);
        assertTrue(
                provider.targetReadAfterVersionBump,
                "participant re-verification read must follow its version change");
        assertTrue(inventoryItems(backing, fence).isEmpty());
    }

    @Test
    void cleanupRejectsParticipantBytesChangedBeforeReverification() {
        var backing = new ZLinkInMemoryProviderLocationStore();
        var fence = new ZLinkAggregateFence(UUID.randomUUID(), 8);
        var participants =
                List.of(
                        new ZLinkAggregateParticipant(
                                ZLinkAuthorityKeyCodec.actor("version-race-bytes"),
                                1,
                                2,
                                "v1",
                                ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                new byte[] {1},
                                new byte[] {2}));
        byte[] digest =
                new ZLinkAggregateInventoryStore(backing)
                        .store(fence, participants, () -> false)
                        .toCompletableFuture()
                        .join();
        var provider = new ParticipantVersionRaceProvider(backing, false, true);

        var failure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                new ZLinkAggregateInventoryStore(provider)
                                        .delete(fence, digest, () -> false)
                                        .toCompletableFuture()
                                        .join());

        var frameworkFailure =
                assertInstanceOf(
                        systems.zlink.framework.errors.ZLinkFrameworkException.class,
                        failure.getCause());
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.DATA_LOST,
                frameworkFailure.kind());
        assertTrue(
                provider.targetReadAfterVersionBump,
                "changed participant bytes must be read again before deletion");
        assertInventoryUnchanged(
                provider.inventoryAtLastVersionBump, inventoryItems(backing, fence));
    }

    @Test
    void cleanupVersionChangesBeyondRestartLimitAreUnavailableAndPreserved() {
        var backing = new ZLinkInMemoryProviderLocationStore();
        var fence = new ZLinkAggregateFence(UUID.randomUUID(), 7);
        var participants =
                List.of(
                        new ZLinkAggregateParticipant(
                                ZLinkAuthorityKeyCodec.actor("version-race-limit"),
                                1,
                                2,
                                "v1",
                                ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                new byte[] {1},
                                new byte[] {2}));
        byte[] digest =
                new ZLinkAggregateInventoryStore(backing)
                        .store(fence, participants, () -> false)
                        .toCompletableFuture()
                        .join();
        var provider = new ParticipantVersionRaceProvider(backing, true, false);

        var failure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                new ZLinkAggregateInventoryStore(provider)
                                        .delete(fence, digest, () -> false)
                                        .toCompletableFuture()
                                        .join());

        var frameworkFailure =
                assertInstanceOf(
                        systems.zlink.framework.errors.ZLinkFrameworkException.class,
                        failure.getCause());
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                frameworkFailure.kind());
        assertTrue(provider.versionBumps > 1);
        assertInventoryUnchanged(
                provider.inventoryAtLastVersionBump, inventoryItems(backing, fence));
    }

    @Test
    void cleanupSharesRestartLimitAcrossScanExpiryAndVersionChanges() {
        var backing = new ZLinkInMemoryProviderLocationStore();
        var fence = new ZLinkAggregateFence(UUID.randomUUID(), 9);
        var participant =
                new ZLinkAggregateParticipant(
                        ZLinkAuthorityKeyCodec.actor("mixed-restart-limit"),
                        1,
                        2,
                        "v1",
                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                        new byte[] {1},
                        new byte[] {2});
        byte[] digest =
                new ZLinkAggregateInventoryStore(backing)
                        .store(fence, List.of(participant), () -> false)
                        .toCompletableFuture()
                        .join();
        var race = new ParticipantVersionRaceProvider(backing, true, false, 4);
        var provider = new ExpiringScanWrapper(race, 5);

        var failure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                new ZLinkAggregateInventoryStore(provider)
                                        .delete(fence, digest, () -> false)
                                        .toCompletableFuture()
                                        .join());

        var frameworkFailure =
                assertInstanceOf(
                        systems.zlink.framework.errors.ZLinkFrameworkException.class,
                        failure.getCause());
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                frameworkFailure.kind());
        assertEquals(4, race.versionBumps);
        assertEquals(5, provider.expirations);
    }

    private static List<systems.zlink.framework.locationprovider.ZLinkStoreScanItem> inventoryItems(
            ZLinkLocationStore provider, ZLinkAggregateFence fence) {
        return ((ZLinkStoreScanPageResult)
                        provider.scan(
                                        new ZLinkStoreScanRequest(
                                                "zlink:v11:aggregate-inventory:"
                                                        + fence.aggregateId()
                                                        + ":"
                                                        + fence.aggregateGeneration()
                                                        + ":",
                                                null,
                                                1_000),
                                        () -> false)
                                .toCompletableFuture()
                                .join())
                .value()
                .items();
    }

    private static void assertInventoryUnchanged(
            List<systems.zlink.framework.locationprovider.ZLinkStoreScanItem> expected,
            List<systems.zlink.framework.locationprovider.ZLinkStoreScanItem> actual) {
        assertEquals(expected.size(), actual.size(), "failed cleanup must preserve inventory");
        for (int index = 0; index < expected.size(); index++) {
            var before = expected.get(index);
            var after = actual.get(index);
            assertEquals(before.key(), after.key());
            assertEquals(before.value().version(), after.value().version());
            assertTrue(java.util.Arrays.equals(before.value().bytes(), after.value().bytes()));
        }
    }

    private static final class ParticipantVersionRaceProvider implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private final boolean changeEveryDelete;
        private final boolean changeBytes;
        private final int maxVersionBumps;
        private ZLinkStoreScanItem target;
        private ZLinkStoreKey targetKey;
        private int rootReadCount;
        private int versionBumps;
        private int targetReadCount;
        private boolean targetReadAfterVersionBump;
        private List<ZLinkStoreScanItem> inventoryAtLastVersionBump = List.of();

        private ParticipantVersionRaceProvider(
                ZLinkLocationStore delegate, boolean changeEveryDelete, boolean changeBytes) {
            this(delegate, changeEveryDelete, changeBytes, Integer.MAX_VALUE);
        }

        private ParticipantVersionRaceProvider(
                ZLinkLocationStore delegate,
                boolean changeEveryDelete,
                boolean changeBytes,
                int maxVersionBumps) {
            this.delegate = delegate;
            this.changeEveryDelete = changeEveryDelete;
            this.changeBytes = changeBytes;
            this.maxVersionBumps = maxVersionBumps;
        }

        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation c) {
            if (key.value().endsWith(":root")) rootReadCount++;
            if (targetKey == null && key.value().endsWith(":authorityPayload")) {
                targetKey = key;
            }
            if (key.equals(targetKey)) {
                targetReadCount++;
                if (versionBumps > 0) targetReadAfterVersionBump = true;
            }
            return delegate.read(key, c)
                    .thenApply(
                            result -> {
                                if (target == null
                                        && key.value().endsWith(":authorityPayload")
                                        && result instanceof ZLinkStoreReadFound found) {
                                    target = new ZLinkStoreScanItem(key, found.value());
                                }
                                return result;
                            });
        }

        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation c) {
            boolean deletingTarget =
                    target != null
                            && request.mutations().stream()
                                    .anyMatch(
                                            mutation ->
                                                    mutation instanceof ZLinkStoreDelete delete
                                                            && delete.key().equals(target.key()));
            if (deletingTarget
                    && versionBumps < maxVersionBumps
                    && (versionBumps == 0 || changeEveryDelete)) {
                versionBumps++;
                delegate.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(),
                                        List.of(
                                                new ZLinkStorePut(
                                                        target.key(),
                                                        changeBytes
                                                                ? new byte[] {9}
                                                                : target.value().bytes(),
                                                        null))),
                                c)
                        .toCompletableFuture()
                        .join();
                String key = target.key().value();
                String prefix = key.substring(0, key.indexOf("participant:"));
                inventoryAtLastVersionBump =
                        ((ZLinkStoreScanPageResult)
                                        delegate.scan(
                                                        new ZLinkStoreScanRequest(
                                                                prefix, null, 1_000),
                                                        c)
                                                .toCompletableFuture()
                                                .join())
                                .value()
                                .items();
            }
            return delegate.write(request, c);
        }

        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation c) {
            return delegate.scan(request, c);
        }
    }

    private static final class ReadConcurrencyProvider implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private int activeReads;
        private int maxConcurrentReads;

        private ReadConcurrencyProvider(ZLinkLocationStore delegate) {
            this.delegate = delegate;
        }

        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation c) {
            synchronized (this) {
                maxConcurrentReads = Math.max(maxConcurrentReads, ++activeReads);
            }
            return delegate.read(key, c)
                    .whenComplete(
                            (ignored, failure) -> {
                                synchronized (this) {
                                    activeReads--;
                                }
                            });
        }

        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation c) {
            return delegate.write(request, c);
        }

        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation c) {
            return delegate.scan(request, c);
        }
    }

    private static final class ExpiredScanProvider implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;

        private ExpiredScanProvider(ZLinkLocationStore delegate) {
            this.delegate = delegate;
        }

        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation c) {
            return delegate.read(key, c);
        }

        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation c) {
            return delegate.write(request, c);
        }

        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation c) {
            return java.util.concurrent.CompletableFuture.completedFuture(
                    new systems.zlink.framework.locationprovider.ZLinkStoreScanExpired());
        }
    }

    private static final class ExpiringScanWrapper implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private int remainingExpirations;
        private int expirations;

        private ExpiringScanWrapper(ZLinkLocationStore delegate, int expirations) {
            this.delegate = delegate;
            this.remainingExpirations = expirations;
        }

        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation c) {
            return delegate.read(key, c);
        }

        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation c) {
            return delegate.write(request, c);
        }

        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation c) {
            if (remainingExpirations > 0) {
                remainingExpirations--;
                expirations++;
                return java.util.concurrent.CompletableFuture.completedFuture(
                        new systems.zlink.framework.locationprovider.ZLinkStoreScanExpired());
            }
            return delegate.scan(request, c);
        }
    }

    private static final class ScanLimitProvider implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private int maxLimit;

        private ScanLimitProvider(ZLinkLocationStore delegate) {
            this.delegate = delegate;
        }

        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation c) {
            return delegate.read(key, c);
        }

        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation c) {
            return delegate.write(request, c);
        }

        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation c) {
            maxLimit = Math.max(maxLimit, request.limit());
            return delegate.scan(request, c);
        }
    }

    private static Stream<JsonNode> nodes(JsonNode array) {
        return java.util.stream.StreamSupport.stream(array.spliterator(), false);
    }

    private static JsonNode named(String group, String name) {
        return nodes(GOLDEN.get(group))
                .filter(vector -> vector.get("name").asText().equals(name))
                .findFirst()
                .orElseThrow();
    }
}
