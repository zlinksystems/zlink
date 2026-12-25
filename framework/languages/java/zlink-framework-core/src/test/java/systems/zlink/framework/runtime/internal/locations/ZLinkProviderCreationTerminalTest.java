package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreAdd;
import systems.zlink.framework.locationprovider.ZLinkStoreDelete;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreMissingCondition;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanPageResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreVersionCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteConflict;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkObjectCapability;
import systems.zlink.framework.locations.ZLinkObjectMaintenancePolicyKind;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;

final class ZLinkProviderCreationTerminalTest {
    @Test
    void unreadableCreationTerminalIsDataLost() {
        var codec = new ZLinkServiceM6BWireCodec();
        for (byte[] invalid : new byte[][] {{1}, {8, 1}}) {
            var error =
                    assertThrows(
                            ZLinkFrameworkException.class,
                            () ->
                                    codec.decodeCreationOperationTerminal(
                                            invalid,
                                            "canonical-mesh",
                                            RoutingId.from("canonical-node")));
            assertEquals(ZLinkFrameworkErrorKind.DATA_LOST, error.kind());
        }
    }

    private static final ZLinkCreationOperationIdentity OPERATION =
            new ZLinkCreationOperationIdentity(
                    RoutingId.from(new byte[] {0, (byte) 0xff, 0x10}), 7L, 1L, 0xabcdefL);
    static final Duration ORIGINAL_DEADLINE = Duration.ofSeconds(17);
    private static final Duration RETENTION = Duration.ofMinutes(5);

    @ParameterizedTest
    @EnumSource(ZLinkCreationTerminalState.class)
    void publishesAuthorityCapacityAndTerminalTogetherAndReplaysFromStore(
            ZLinkCreationTerminalState state) {
        var fixture = new Fixture();
        var terminal = fixture.terminal(state);

        assertEquals(applied(state), fixture.complete(terminal));
        assertEquals(1, fixture.provider.writes.size());
        var write = fixture.provider.writes.getFirst();
        boolean activated = state == ZLinkCreationTerminalState.CREATED;
        assertEquals(activated ? 5 : 4, write.mutations().size());
        assertTrue(write.mutations().contains(new ZLinkStoreDelete(fixture.requestKey())));
        assertEquals(0, fixture.creationRequestCount());
        assertTrue(
                write.mutations().contains(new ZLinkStoreAdd(fixture.capacityKey("pending"), -1)));
        assertEquals(
                activated,
                write.mutations().contains(new ZLinkStoreAdd(fixture.capacityKey("active"), 1)));
        var terminalPuts = fixture.provider.terminalPuts();
        assertEquals(1, terminalPuts.size());
        var terminalPut = terminalPuts.getFirst();
        assertEquals(
                "creation-terminal\0" + "00ff10\0" + "7\0" + "00000000000000010000000000abcdef",
                terminalPut.key().value());
        assertTrue(write.conditions().contains(new ZLinkStoreMissingCondition(terminalPut.key())));
        assertEquals(ORIGINAL_DEADLINE.plus(RETENTION), terminalPut.retention());
        assertArrayEquals(terminal.terminalEnvelope(), terminalPut.bytes());

        var replay = new ZLinkProviderLocationRepository(fixture.provider);
        assertTerminal(terminal, await(replay.readCreationTerminal(OPERATION, () -> false)));
        if (state == ZLinkCreationTerminalState.CREATED) {
            var authority =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            await(replay.read(fixture.reservation.authorityKey(), () -> false)));
            assertArrayEquals(fixture.readyPayload(), authority.payload());
            assertEquals(ZLinkPlacementAllocationState.ACTIVE, authority.allocation().state());
            assertTrue(authority.pendingCreation().isEmpty());
            assertInstanceOf(
                    ZLinkPlacementCapacityExhausted.class,
                    await(fixture.repository.reserve(fixture.request("next"), () -> false)));
        } else {
            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    await(replay.read(fixture.reservation.authorityKey(), () -> false)));
            assertInstanceOf(
                    ZLinkObjectReserved.class,
                    await(fixture.repository.reserve(fixture.request("next"), () -> false)));
        }
    }

    @Test
    void readsNodeProductionSchemaTerminalBytesFromTheCanonicalKey() {
        var fixture = new Fixture();
        byte[] nodeTerminal =
                java.util.HexFormat.of()
                        .parseHex("08011a1512130a0f6163746f722d63616e6f6e6963616c1001");
        var key =
                new ZLinkStoreKey(
                        "creation-terminal\0"
                                + "00ff10\0"
                                + "7\0"
                                + "00000000000000010000000000abcdef");
        await(
                fixture.provider.delegate.write(
                        new ZLinkStoreWriteRequest(
                                List.of(), List.of(new ZLinkStorePut(key, nodeTerminal, null))),
                        () -> false));

        byte[] stored =
                assertInstanceOf(
                                ZLinkCreationTerminalFound.class,
                                await(
                                        fixture.repository.readCreationTerminal(
                                                OPERATION, () -> false)))
                        .terminalEnvelope();
        assertArrayEquals(nodeTerminal, stored);
        var codec = new ZLinkServiceM6BWireCodec();
        assertArrayEquals(
                nodeTerminal,
                codec.encodeCreationOperationTerminal(
                        new ZLinkServiceM6BWireCodec.ActorCreationTerminal(
                                0,
                                FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                                new ZLinkServiceM6BWireCodec.ActorCreateTerminal(
                                        ZLinkServiceM6BWireCodec.ActorCreateResult.CREATED,
                                        new ActorRef(
                                                "actor-canonical",
                                                1L,
                                                "canonical-mesh",
                                                RoutingId.from("canonical-node"))),
                                null)));
        var decoded =
                codec.decodeCreationOperationTerminal(
                        stored, "canonical-mesh", RoutingId.from("canonical-node"));
        assertEquals("actor-canonical", decoded.creation().actor().actorId());
        assertEquals(1L, decoded.creation().actor().objectGeneration());
    }

    @ParameterizedTest
    @EnumSource(ZLinkCreationTerminalState.class)
    void authorityVersionConflictPublishesNeitherTerminalNorStateTransition(
            ZLinkCreationTerminalState state) {
        var fixture = new Fixture();
        fixture.provider.conflictNextWrite =
                request -> {
                    var key =
                            request.conditions().stream()
                                    .filter(ZLinkStoreVersionCondition.class::isInstance)
                                    .map(ZLinkStoreVersionCondition.class::cast)
                                    .findFirst()
                                    .orElseThrow()
                                    .key();
                    var current =
                            assertInstanceOf(
                                    ZLinkStoreReadFound.class,
                                    await(fixture.provider.delegate.read(key, () -> false)));
                    await(
                            fixture.provider.delegate.write(
                                    new ZLinkStoreWriteRequest(
                                            List.of(),
                                            List.of(
                                                    new ZLinkStorePut(
                                                            key, current.value().bytes(), null))),
                                    () -> false));
                };

        assertEquals(stale(state), fixture.complete(fixture.terminal(state)));
        assertEquals(1, fixture.provider.writes.size());
        assertInstanceOf(
                ZLinkCreationTerminalMissing.class,
                await(fixture.repository.readCreationTerminal(OPERATION, () -> false)));
        var authority =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        await(
                                fixture.repository.read(
                                        fixture.reservation.authorityKey(), () -> false)));
        assertNotEquals(fixture.reservation.storeVersion(), authority.storeVersion());
        assertEquals(ZLinkPlacementAllocationState.PENDING, authority.allocation().state());
        assertTrue(authority.pendingCreation().isPresent());
        assertInstanceOf(
                ZLinkPlacementCapacityExhausted.class,
                await(fixture.repository.reserve(fixture.request("next"), () -> false)));
    }

    @Test
    void completionRejectsReservationWithStaleAuthorityStoreVersion() {
        var fixture = new Fixture();
        var reservation = fixture.reservation;
        var stale =
                new ZLinkObjectReservation(
                        reservation.authorityKey(),
                        "stale-store-version",
                        reservation.objectGeneration(),
                        reservation.authorityOwnerGeneration(),
                        reservation.reservationVersion(),
                        reservation.targetDescriptor(),
                        reservation.targetDescriptorLifecycleGeneration(),
                        reservation.targetOwner());

        assertEquals(
                ZLinkObjectCommitResult.STALE,
                await(fixture.repository.commit(stale, fixture.readyPayload(), null, () -> false)));
        assertTrue(fixture.provider.writes.isEmpty());
        var authority =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        await(fixture.repository.read(reservation.authorityKey(), () -> false)));
        assertEquals(reservation.storeVersion(), authority.storeVersion());
        assertEquals(ZLinkPlacementAllocationState.PENDING, authority.allocation().state());
        assertTrue(authority.pendingCreation().isPresent());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3})
    void identityMismatchIsMissingEvenWhenProviderReturnsAnotherOperationsRecord(int changedField) {
        var fixture = new Fixture();
        var terminal = fixture.terminal(ZLinkCreationTerminalState.FAILED);
        assertEquals(ZLinkObjectAbortResult.ABORTED, fixture.complete(terminal));
        var stored = fixture.provider.terminalPuts().getFirst();
        var other =
                new ZLinkCreationOperationIdentity(
                        changedField == 0 ? RoutingId.from("other") : OPERATION.sourceNodeRid(),
                        changedField == 1 ? 1 : OPERATION.sourceLifecycleGeneration(),
                        changedField == 2 ? 2 : OPERATION.operationIdHigh(),
                        changedField == 3 ? 1 : OPERATION.operationIdLow());

        assertInstanceOf(
                ZLinkCreationTerminalMissing.class,
                await(fixture.repository.readCreationTerminal(other, () -> false)));
        fixture.reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                await(
                                        fixture.repository.reserve(
                                                fixture.request("actor"), () -> false)))
                        .reservation();
        fixture.provider.writes.clear();
        var otherTerminal =
                new ZLinkCreationOperationTerminal(
                        other,
                        fixture.reservation,
                        terminal.state(),
                        terminal.terminalEnvelope(),
                        terminal.expiresAt());
        assertEquals(ZLinkObjectAbortResult.ABORTED, fixture.complete(otherTerminal));
        var otherKey = fixture.provider.terminalPuts().getFirst().key();
        await(
                fixture.provider.delegate.write(
                        new ZLinkStoreWriteRequest(
                                List.of(),
                                List.of(new ZLinkStorePut(otherKey, stored.bytes(), null))),
                        () -> false));
        assertArrayEquals(
                terminal.terminalEnvelope(),
                assertInstanceOf(
                                ZLinkCreationTerminalFound.class,
                                await(fixture.repository.readCreationTerminal(other, () -> false)))
                        .terminalEnvelope());
        assertTerminal(
                terminal, await(fixture.repository.readCreationTerminal(OPERATION, () -> false)));
    }

    @ParameterizedTest
    @EnumSource(ZLinkCreationTerminalState.class)
    void retentionEndsAtOriginalDeadlinePlusFiveMinutes(ZLinkCreationTerminalState state) {
        var fixture = new Fixture();
        var terminal = fixture.terminal(state);
        fixture.clock.advance(Duration.ofSeconds(7));
        assertEquals(applied(state), fixture.complete(terminal));
        var terminalPuts = fixture.provider.terminalPuts();
        var stored = terminalPuts.getFirst();
        assertEquals(Duration.ofSeconds(10).plus(RETENTION), stored.retention());

        fixture.clock.advance(stored.retention().minusMillis(1));
        assertTerminal(
                terminal, await(fixture.repository.readCreationTerminal(OPERATION, () -> false)));
        fixture.clock.advance(Duration.ofMillis(1));
        for (var put : terminalPuts) {
            assertInstanceOf(
                    ZLinkStoreReadMissing.class,
                    await(fixture.provider.read(put.key(), () -> false)));
        }
        assertInstanceOf(
                ZLinkCreationTerminalMissing.class,
                await(fixture.repository.readCreationTerminal(OPERATION, () -> false)));

        // A provider may retain expired bytes until its cleanup runs.
        for (var put : terminalPuts) {
            await(
                    fixture.provider.delegate.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(),
                                    List.of(new ZLinkStorePut(put.key(), put.bytes(), null))),
                            () -> false));
        }
        assertArrayEquals(
                terminal.terminalEnvelope(),
                assertInstanceOf(
                                ZLinkCreationTerminalFound.class,
                                await(
                                        fixture.repository.readCreationTerminal(
                                                OPERATION, () -> false)))
                        .terminalEnvelope());
    }

    @ParameterizedTest
    @EnumSource(ZLinkCreationTerminalState.class)
    void terminalTransitionRebuildsQualifiedConflict(ZLinkCreationTerminalState state) {
        var fixture = new Fixture();
        fixture.provider.conflictNextWrite = ignored -> {};
        var terminal = fixture.terminal(state);
        assertEquals(applied(state), fixture.complete(terminal));
        assertEquals(2, fixture.provider.writes.size());
        assertTerminal(
                terminal, await(fixture.repository.readCreationTerminal(OPERATION, () -> false)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void terminalFreeTransitionRebuildsQualifiedConflict(boolean abort) {
        var fixture = new Fixture();
        fixture.provider.conflictNextWrite = ignored -> {};
        if (abort) {
            assertEquals(
                    ZLinkObjectAbortResult.ABORTED,
                    await(fixture.repository.abort(fixture.reservation, () -> false)));
        } else {
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    await(
                            fixture.repository.commit(
                                    fixture.reservation, fixture.readyPayload(), () -> false)));
        }
        assertEquals(2, fixture.provider.writes.size());
        assertInstanceOf(
                ZLinkCreationTerminalMissing.class,
                await(fixture.repository.readCreationTerminal(OPERATION, () -> false)));
    }

    @Test
    void recoveryAbortHasNoTerminalWhileFailureAbortPublishesFailed() {
        var fixture = new Fixture();
        assertEquals(
                ZLinkObjectAbortResult.ABORTED,
                await(fixture.repository.abort(fixture.reservation, () -> false)));
        assertEquals(1, fixture.provider.writes.size());
        assertEquals(3, fixture.provider.writes.getFirst().mutations().size());
        assertEquals(0, fixture.creationRequestCount());
        assertInstanceOf(
                ZLinkCreationTerminalMissing.class,
                await(fixture.repository.readCreationTerminal(OPERATION, () -> false)));

        fixture.reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                await(
                                        fixture.repository.reserve(
                                                fixture.request("actor"), () -> false)))
                        .reservation();
        fixture.provider.writes.clear();
        var failed = fixture.terminal(ZLinkCreationTerminalState.FAILED);
        assertEquals(ZLinkObjectAbortResult.ABORTED, fixture.complete(failed));
        assertEquals(1, fixture.provider.writes.size());
        assertEquals(4, fixture.provider.writes.getFirst().mutations().size());
        assertEquals(0, fixture.creationRequestCount());
        assertTerminal(
                failed, await(fixture.repository.readCreationTerminal(OPERATION, () -> false)));
    }

    @Test
    void existingTerminalCannotBeOverwrittenByAnotherReservation() {
        var fixture = new Fixture();
        var original = fixture.terminal(ZLinkCreationTerminalState.FAILED);
        assertEquals(ZLinkObjectAbortResult.ABORTED, fixture.complete(original));
        fixture.reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                await(
                                        fixture.repository.reserve(
                                                fixture.request("actor"), () -> false)))
                        .reservation();
        fixture.provider.writes.clear();

        assertEquals(
                ZLinkObjectCommitResult.STALE,
                fixture.complete(fixture.terminal(ZLinkCreationTerminalState.CREATED)));
        assertEquals(1, fixture.provider.writes.size());
        assertTerminal(
                original, await(fixture.repository.readCreationTerminal(OPERATION, () -> false)));
        var authority =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        await(
                                fixture.repository.read(
                                        fixture.reservation.authorityKey(), () -> false)));
        assertEquals(fixture.reservation.storeVersion(), authority.storeVersion());
    }

    @Test
    void productionCreationTerminalKeyMatchesGoldenVector() throws Exception {
        var fixture = new Fixture();
        var operation =
                new ZLinkCreationOperationIdentity(RoutingId.fromHex("01020304"), 7L, 0x2aL, 1L);
        var original = fixture.terminal(ZLinkCreationTerminalState.CREATED);
        var terminal =
                new ZLinkCreationOperationTerminal(
                        operation,
                        original.reservation(),
                        original.state(),
                        original.terminalEnvelope(),
                        original.expiresAt());

        assertEquals(ZLinkObjectCommitResult.COMMITTED, fixture.complete(terminal));
        String preimage = fixture.provider.terminalPuts().getFirst().key().value();
        JsonNode fixtureJson = new ObjectMapper().readTree(Files.readString(sharedFixturePath()));
        JsonNode vector = goldenKeyVector(fixtureJson, "creation-terminal");
        assertEquals(vector.path("preimagePrintable").asText().replace("\\u0000", "\0"), preimage);
        assertEquals(
                vector.path("preimageHex").asText(),
                java.util.HexFormat.of().formatHex(preimage.getBytes(StandardCharsets.UTF_8)));
        assertEquals(
                vector.path("sha256Hex").asText(),
                java.util.HexFormat.of()
                        .formatHex(
                                MessageDigest.getInstance("SHA-256")
                                        .digest(preimage.getBytes(StandardCharsets.UTF_8))));
    }

    @ParameterizedTest
    @EnumSource(ZLinkCreationTerminalState.class)
    void alreadyExpiredTerminalCannotPublishUsingLocalWallTime(ZLinkCreationTerminalState state) {
        var fixture = new Fixture();
        var terminal = fixture.terminal(state);
        fixture.clock.advance(ORIGINAL_DEADLINE.plus(RETENTION));

        var failure = assertThrows(CompletionException.class, () -> fixture.complete(terminal));
        assertInstanceOf(IllegalArgumentException.class, failure.getCause());
        assertEquals(
                "terminal expiresAt must be later than provider store time",
                failure.getCause().getMessage());
        assertTrue(fixture.provider.writes.isEmpty());
        assertInstanceOf(
                ZLinkCreationTerminalMissing.class,
                await(fixture.repository.readCreationTerminal(OPERATION, () -> false)));
    }

    @Test
    void terminalMustMatchItsReservationAndCompletionState() {
        var fixture = new Fixture();
        var created = fixture.terminal(ZLinkCreationTerminalState.CREATED);
        var failed = fixture.terminal(ZLinkCreationTerminalState.FAILED);

        assertThrows(
                IllegalArgumentException.class,
                () ->
                        await(
                                fixture.repository.commit(
                                        fixture.reservation,
                                        fixture.readyPayload(),
                                        failed,
                                        () -> false)));
        assertThrows(
                IllegalArgumentException.class,
                () -> await(fixture.repository.reject(fixture.reservation, created, () -> false)));
        assertThrows(
                IllegalArgumentException.class,
                () -> await(fixture.repository.abort(fixture.reservation, created, () -> false)));
        var reservation = fixture.reservation;
        var anotherReservation =
                new ZLinkObjectReservation(
                        reservation.authorityKey(),
                        reservation.storeVersion(),
                        reservation.objectGeneration(),
                        reservation.authorityOwnerGeneration(),
                        "another-reservation",
                        reservation.targetDescriptor(),
                        reservation.targetDescriptorLifecycleGeneration(),
                        reservation.targetOwner());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        await(
                                fixture.repository.commit(
                                        anotherReservation,
                                        fixture.readyPayload(),
                                        created,
                                        () -> false)));
        assertTrue(fixture.provider.writes.isEmpty());
    }

    @ParameterizedTest
    @EnumSource(ZLinkCreationTerminalState.class)
    void maximumEnvelopeFitsProviderValueLimit(ZLinkCreationTerminalState state) {
        var fixture = new Fixture();
        var original = fixture.terminal(state);
        byte[] envelope = new byte[ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES];
        Arrays.fill(envelope, (byte) 0x5a);
        var terminal =
                new ZLinkCreationOperationTerminal(
                        OPERATION, fixture.reservation, state, envelope, original.expiresAt());

        assertEquals(applied(state), fixture.complete(terminal));
        assertEquals(1, fixture.provider.writes.size());
        assertTerminal(
                terminal, await(fixture.repository.readCreationTerminal(OPERATION, () -> false)));
    }

    @Test
    void readsStoredEnvelopeBytesAndMissingEnvelopeIsMissing() {
        var fixture = new Fixture();
        var terminal = fixture.terminal(ZLinkCreationTerminalState.CREATED);
        assertEquals(ZLinkObjectCommitResult.COMMITTED, fixture.complete(terminal));
        var payload = fixture.provider.terminalPuts().getLast();
        byte[] corrupted = payload.bytes();
        corrupted[0] ^= 1;
        await(
                fixture.provider.delegate.write(
                        new ZLinkStoreWriteRequest(
                                List.of(),
                                List.of(new ZLinkStorePut(payload.key(), corrupted, null))),
                        () -> false));

        assertArrayEquals(
                corrupted,
                assertInstanceOf(
                                ZLinkCreationTerminalFound.class,
                                await(
                                        fixture.repository.readCreationTerminal(
                                                OPERATION, () -> false)))
                        .terminalEnvelope());

        await(
                fixture.provider.delegate.write(
                        new ZLinkStoreWriteRequest(
                                List.of(), List.of(new ZLinkStoreDelete(payload.key()))),
                        () -> false));
        assertInstanceOf(
                ZLinkCreationTerminalMissing.class,
                await(fixture.repository.readCreationTerminal(OPERATION, () -> false)));
    }

    private static void assertTerminal(
            ZLinkCreationOperationTerminal expected, ZLinkCreationTerminalReadResult read) {
        var actual = assertInstanceOf(ZLinkCreationTerminalFound.class, read);
        assertArrayEquals(expected.terminalEnvelope(), actual.terminalEnvelope());
    }

    private static Object applied(ZLinkCreationTerminalState state) {
        return switch (state) {
            case CREATED -> ZLinkObjectCommitResult.COMMITTED;
            case REJECTED -> ZLinkObjectRejectResult.REJECTED;
            case FAILED -> ZLinkObjectAbortResult.ABORTED;
        };
    }

    private static Object stale(ZLinkCreationTerminalState state) {
        return switch (state) {
            case CREATED -> ZLinkObjectCommitResult.STALE;
            case REJECTED -> ZLinkObjectRejectResult.STALE;
            case FAILED -> ZLinkObjectAbortResult.STALE;
        };
    }

    private static Path sharedFixturePath() {
        return ZLinkWireFiles.golden("store-record-v1.json");
    }

    private static JsonNode goldenKeyVector(JsonNode golden, String recordName) {
        for (JsonNode candidate : golden.path("keyDerivation")) {
            if (recordName.equals(candidate.path("record").asText())) {
                return candidate;
            }
        }
        throw new AssertionError(recordName + " golden key vector is missing");
    }

    @Test
    void productionCreationRequestKeyMatchesGoldenVector() throws Exception {
        var golden = new ObjectMapper().readTree(Files.readString(sharedFixturePath()));
        var vector = goldenKeyVector(golden, "creation-request");
        byte[] preimage = HexFormat.of().parseHex(vector.path("preimageHex").asText());
        String keyValue = new String(preimage, StandardCharsets.UTF_8);
        assertEquals(vector.path("preimagePrintable").asText().replace("\\u0000", "\0"), keyValue);
        String keySha256 =
                HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(preimage));
        assertEquals(vector.path("sha256Hex").asText(), keySha256);
        assertEquals(
                vector.path("redisKey").asText(),
                golden.path("prefixExample").asText()
                        + ":"
                        + golden.path("namespace").asText()
                        + ":"
                        + keySha256);

        var fixture = new Fixture();
        var request = fixture.request("actor");
        byte[] payload = request.creationRequest();
        var pending = request.describeCreation("r1");
        assertEquals("record-v1", pending.requestContentReference());
        assertEquals(payload.length, pending.requestEncodedSize());
        assertArrayEquals(
                MessageDigest.getInstance("SHA-256").digest(payload), pending.requestSha256());
        await(
                fixture.provider.delegate.write(
                        new ZLinkStoreWriteRequest(
                                List.of(),
                                List.of(
                                        new ZLinkStorePut(
                                                new ZLinkStoreKey(keyValue), payload, null))),
                        () -> false));

        assertArrayEquals(
                payload,
                await(ZLinkCreationRequest.read(fixture.repository, pending, () -> false))
                        .orElseThrow());
    }

    @ParameterizedTest
    @EnumSource(
            value = ZLinkPlacementObjectKind.class,
            names = {"ACTOR", "USER_SPOT", "INSTANCE_SPOT"})
    void reservationRetainsOnlyTheDataRequiredByItsObjectKind(ZLinkPlacementObjectKind kind) {
        var fixture = new Fixture(kind);
        var write = fixture.reservationWrite;
        var key = fixture.requestKey();
        var requestConditions =
                write.conditions().stream()
                        .filter(
                                condition ->
                                        condition.keys().stream()
                                                .anyMatch(
                                                        candidate ->
                                                                candidate
                                                                        .value()
                                                                        .startsWith(
                                                                                "creation-request\0")))
                        .toList();
        var requestMutations =
                write.mutations().stream()
                        .filter(mutation -> mutation.key().value().startsWith("creation-request\0"))
                        .toList();
        if (kind == ZLinkPlacementObjectKind.INSTANCE_SPOT) {
            assertEquals(List.of(), requestConditions);
            assertEquals(List.of(), requestMutations);
            assertEquals(0, fixture.creationRequestCount());
            var snapshot =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            await(
                                    fixture.repository.read(
                                            fixture.reservation.authorityKey(), () -> false)));
            var pending = snapshot.pendingCreation().orElseThrow();
            assertTrue(!pending.reservationId().isBlank());
            assertNull(pending.requestContentReference());
            assertArrayEquals(new byte[0], pending.requestSha256());
            assertEquals(0, pending.requestEncodedSize());
        } else {
            assertEquals(List.of(new ZLinkStoreMissingCondition(key)), requestConditions);
            assertEquals(1, requestMutations.size());
            var put = assertInstanceOf(ZLinkStorePut.class, requestMutations.getFirst());
            assertEquals(key, put.key());
            assertArrayEquals(fixture.request("actor").creationRequest(), put.bytes());
            assertNull(put.retention());
            assertEquals(1, fixture.creationRequestCount());
        }
    }

    @Test
    void staleReclaimDeletesCreationRequestInAuthorityBatch() {
        var fixture = new Fixture();
        fixture.clock.advance(Duration.ofHours(2));
        assertCleanedInAuthorityBatch(
                fixture,
                () ->
                        assertTrue(
                                await(
                                        fixture.repository.releaseEndedReservation(
                                                fixture.reservation.authorityKey(),
                                                fixture.reservation.storeVersion(),
                                                () -> false))));
    }

    @Test
    void removingOwnerDeletesCreationRequestInAuthorityBatch() {
        var fixture = new Fixture();
        assertCleanedInAuthorityBatch(
                fixture,
                () -> assertEquals(1L, await(fixture.repository.removeAllByOwner(fixture.owner))));
    }

    private static void assertCleanedInAuthorityBatch(Fixture fixture, Runnable cleanup) {
        assertEquals(1, fixture.creationRequestCount());
        cleanup.run();
        assertEquals(0, fixture.creationRequestCount());
        assertEquals(1, fixture.provider.writes.size());
        var mutations = fixture.provider.writes.getFirst().mutations();
        assertTrue(mutations.contains(new ZLinkStoreDelete(fixture.requestKey())));
        assertTrue(
                mutations.contains(
                        new ZLinkStoreDelete(
                                ZLinkAuthorityKeyCodec.storeKey(
                                        fixture.reservation.authorityKey()))));
    }

    @Test
    void storesAuthorityForExactlyOneMiBCreationRequest() throws Exception {
        var fixture = new Fixture();
        // Free the pending slot taken by the fixture's own reservation.
        fixture.complete(fixture.terminal(ZLinkCreationTerminalState.FAILED));
        var repository = fixture.repository;

        byte[] content = new byte[ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES];
        for (int index = 0; index < content.length; index++) {
            content[index] = (byte) (index * 31 + 7);
        }
        byte[] sha256 = MessageDigest.getInstance("SHA-256").digest(content);
        var request =
                new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.ACTOR,
                        ZLinkAuthorityKeyCodec.actor("one-mib"),
                        "actor",
                        content,
                        new ZLinkMeshNodeDescriptorKey(
                                fixture.descriptor.meshName(), fixture.descriptor.rid()),
                        fixture.descriptor.lifecycleGeneration(),
                        fixture.owner,
                        fixture.payload("one-mib", false),
                        ZLinkPlacementCapacityBundle.actor(1));

        var reserved =
                assertInstanceOf(
                        ZLinkObjectReserved.class, await(repository.reserve(request, () -> false)));
        var stored =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        await(repository.read(request.authorityKey(), () -> false)));
        var pending = stored.pendingCreation().orElseThrow();
        assertEquals(content.length, pending.requestEncodedSize());
        assertArrayEquals(sha256, pending.requestSha256());
        assertEquals("record-v1", pending.requestContentReference());
        var recordKey = ZLinkOpaqueRecordKey.of("creation-request", pending.reservationId());
        var record =
                assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                await(fixture.provider.delegate.read(recordKey, () -> false)))
                        .value();
        assertArrayEquals(content, record.bytes());
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                await(
                        repository.commit(
                                reserved.reservation(),
                                fixture.payload("one-mib", true),
                                () -> false)));
        var committed =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        await(repository.read(request.authorityKey(), () -> false)));
        assertTrue(committed.pendingCreation().isEmpty());
    }

    // Location runtime §3.2 (PM decision 12-11 #19-2): the whole authority record value must fit
    // the
    // Store value limit; over it, the request is a caller error and nothing is written.
    @Test
    void authorityRecordOverTheStoreValueLimitIsRejectedAsCallerErrorWithoutWriting() {
        var fixture = new Fixture();
        fixture.complete(fixture.terminal(ZLinkCreationTerminalState.FAILED));
        fixture.provider.writes.clear();
        // base64 expands the payload by 4/3, so 800000 bytes encode to more than 1 MiB.
        var oversized = authorityRequest(fixture, "authority-over-limit", new byte[800_000]);

        var failure =
                assertThrows(
                        CompletionException.class,
                        () -> await(fixture.repository.reserve(oversized, () -> false)));
        assertInstanceOf(IllegalArgumentException.class, failure.getCause());
        assertTrue(fixture.provider.writes.isEmpty());
        assertInstanceOf(
                ZLinkAuthorityMissing.class,
                await(fixture.repository.read(oversized.authorityKey(), () -> false)));
    }

    @Test
    void authorityRecordWithinTheStoreValueLimitIsReserved() {
        var fixture = new Fixture();
        fixture.complete(fixture.terminal(ZLinkCreationTerminalState.FAILED));
        var request = authorityRequest(fixture, "authority-within-limit", new byte[700_000]);

        assertInstanceOf(
                ZLinkObjectReserved.class, await(fixture.repository.reserve(request, () -> false)));
    }

    private static ZLinkObjectReservationRequest authorityRequest(
            Fixture fixture, String actorId, byte[] creatingPayload) {
        return new ZLinkObjectReservationRequest(
                ZLinkPlacementObjectKind.ACTOR,
                ZLinkAuthorityKeyCodec.actor(actorId),
                "actor",
                new byte[] {1},
                new ZLinkMeshNodeDescriptorKey(
                        fixture.descriptor.meshName(), fixture.descriptor.rid()),
                fixture.descriptor.lifecycleGeneration(),
                fixture.owner,
                creatingPayload,
                ZLinkPlacementCapacityBundle.actor(1));
    }

    private static <T> T await(CompletionStage<T> stage) {
        return stage.toCompletableFuture().join();
    }

    static final class Fixture {
        final StoreClock clock = new StoreClock();
        final RecordingProvider provider = new RecordingProvider(clock);
        final ZLinkProviderLocationRepository repository =
                new ZLinkProviderLocationRepository(provider);
        final ZLinkLocationOwnerToken owner;
        final ZLinkMeshNodeDescriptor descriptor;
        ZLinkObjectReservation reservation;
        final ZLinkStoreWriteRequest reservationWrite;

        final ZLinkPlacementObjectKind objectKind;

        Fixture() {
            this(ZLinkPlacementObjectKind.ACTOR);
        }

        Fixture(ZLinkPlacementObjectKind objectKind) {
            this.objectKind = objectKind;
            owner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    await(repository.claimOwnerLease("owner", Duration.ofHours(1))))
                            .token();
            descriptor =
                    new ZLinkMeshNodeDescriptor(
                            "game",
                            RoutingId.from("target"),
                            objectKind == ZLinkPlacementObjectKind.ACTOR ? Long.MIN_VALUE : 8,
                            1,
                            "tcp://127.0.0.1:7100",
                            Map.of(),
                            1,
                            List.of(
                                    new ZLinkObjectCapability(
                                            objectKind,
                                            "actor",
                                            ZLinkObjectMaintenancePolicyKind.DISABLED,
                                            false,
                                            0)),
                            ZLinkMeshNodeObjectRole.SERVER,
                            Optional.of("entry"),
                            100,
                            new ZLinkPlacementCapacity(
                                    new ZLinkCapacityUsage(0, 0, 1),
                                    new ZLinkCapacityUsage(0, 0, 1),
                                    objectKind == ZLinkPlacementObjectKind.ACTOR
                                            ? List.of()
                                            : List.of(
                                                    new systems.zlink.framework.locations
                                                            .ZLinkSpotTypeCapacity(
                                                            objectKind,
                                                            "actor",
                                                            new ZLinkCapacityUsage(0, 0, 1)))),
                            new ZLinkActivationConcurrency(0, 64),
                            Optional.empty(),
                            ZLinkFrameworkRuntimeState.SERVING,
                            "security",
                            owner.ownerId(),
                            owner.leaseGeneration(),
                            clock.instant());
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    await(repository.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM))
                            .status());
            reservation =
                    assertInstanceOf(
                                    ZLinkObjectReserved.class,
                                    await(repository.reserve(request("actor"), () -> false)))
                            .reservation();
            reservationWrite = provider.writes.getLast();
            provider.writes.clear();
        }

        ZLinkStoreKey requestKey() {
            return ZLinkOpaqueRecordKey.of("creation-request", reservation.reservationVersion());
        }

        int creationRequestCount() {
            return assertInstanceOf(
                            ZLinkStoreScanPageResult.class,
                            await(
                                    provider.scan(
                                            new ZLinkStoreScanRequest(
                                                    "creation-request\0", null, 10),
                                            () -> false)))
                    .value()
                    .items()
                    .size();
        }

        ZLinkStoreKey capacityKey(String state) {
            String dimension = objectKind == ZLinkPlacementObjectKind.ACTOR ? "actors" : "spots";
            return new ZLinkStoreKey(
                    "zlink:v12:capacity\0"
                            + descriptor.meshName()
                            + '\0'
                            + descriptor.rid().toHex()
                            + '\0'
                            + dimension
                            + '\0'
                            + state);
        }

        ZLinkObjectReservationRequest request(String id) {
            return new ZLinkObjectReservationRequest(
                    objectKind,
                    objectKind == ZLinkPlacementObjectKind.ACTOR
                            ? ZLinkAuthorityKeyCodec.actor(id)
                            : ZLinkAuthorityKeyCodec.spot(id),
                    "actor",
                    objectKind == ZLinkPlacementObjectKind.INSTANCE_SPOT
                            ? new byte[0]
                            : new byte[4],
                    new ZLinkMeshNodeDescriptorKey(descriptor.meshName(), descriptor.rid()),
                    descriptor.lifecycleGeneration(),
                    owner,
                    payload(id, false),
                    objectKind == ZLinkPlacementObjectKind.ACTOR
                            ? ZLinkPlacementCapacityBundle.actor(1)
                            : ZLinkPlacementCapacityBundle.spot(objectKind, "actor", 1));
        }

        byte[] readyPayload() {
            return payload(ZLinkAuthorityKeyCodec.decode(reservation.authorityKey()).id(), true);
        }

        private byte[] payload(String id, boolean ready) {
            if (objectKind == ZLinkPlacementObjectKind.ACTOR) {
                return new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ready
                                        ? ZLinkActorAuthorityPayloadCodec.State.READY
                                        : ZLinkActorAuthorityPayloadCodec.State.CREATING,
                                "actor",
                                id,
                                "entry",
                                1,
                                1,
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                descriptor.meshName(),
                                descriptor.rid(),
                                descriptor.lifecycleGeneration());
            }
            return new ZLinkServiceAuthorityPayloadCodec()
                    .encodeUser(
                            ready
                                    ? ZLinkServiceAuthorityPayloadCodec.State.READY
                                    : ZLinkServiceAuthorityPayloadCodec.State.CREATING,
                            "actor",
                            id,
                            owner.ownerId(),
                            owner.leaseGeneration(),
                            descriptor.meshName(),
                            descriptor.rid(),
                            descriptor.lifecycleGeneration());
        }

        ZLinkCreationOperationTerminal terminal(ZLinkCreationTerminalState state) {
            byte[] envelope = new byte[] {0, 1, (byte) 0xff, (byte) state.ordinal()};
            return new ZLinkCreationOperationTerminal(
                    OPERATION,
                    reservation,
                    state,
                    envelope,
                    clock.instant().plus(ORIGINAL_DEADLINE).plus(RETENTION));
        }

        Object complete(ZLinkCreationOperationTerminal terminal) {
            return switch (terminal.state()) {
                case CREATED ->
                        await(
                                repository.commit(
                                        reservation, readyPayload(), terminal, () -> false));
                case REJECTED -> await(repository.reject(reservation, terminal, () -> false));
                case FAILED -> await(repository.abort(reservation, terminal, () -> false));
            };
        }
    }

    static final class RecordingProvider implements ZLinkLocationStore {
        final StoreClock clock;
        final ZLinkInMemoryProviderLocationStore delegate;
        final List<ZLinkStoreWriteRequest> writes = new ArrayList<>();
        Consumer<ZLinkStoreWriteRequest> conflictNextWrite;
        Consumer<ZLinkStoreWriteRequest> beforeNextWrite;

        RecordingProvider(StoreClock clock) {
            this.clock = clock;
            delegate = new ZLinkInMemoryProviderLocationStore(clock);
        }

        List<ZLinkStorePut> terminalPuts() {
            return writes.getFirst().mutations().stream()
                    .filter(ZLinkStorePut.class::isInstance)
                    .map(ZLinkStorePut.class::cast)
                    .filter(put -> put.retention() != null)
                    .toList();
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            for (var mutation : request.mutations()) {
                if (mutation instanceof ZLinkStorePut put
                        && put.bytes().length > ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES) {
                    throw new IllegalArgumentException("provider value exceeds 1 MiB");
                }
            }
            writes.add(request);
            if (beforeNextWrite != null) {
                var action = beforeNextWrite;
                beforeNextWrite = null;
                action.accept(request);
            }
            if (conflictNextWrite != null) {
                var conflict = conflictNextWrite;
                conflictNextWrite = null;
                conflict.accept(request);
                return CompletableFuture.completedFuture(
                        new ZLinkStoreWriteConflict(clock.instant()));
            }
            return delegate.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }

    static final class StoreClock extends Clock {
        private final Instant origin = Instant.parse("2040-01-01T00:00:00Z");
        private long elapsedNanos;

        void advance(Duration elapsed) {
            if (elapsed.isNegative()) {
                throw new IllegalArgumentException("elapsed must be non-negative");
            }
            elapsedNanos = Math.addExact(elapsedNanos, elapsed.toNanos());
        }

        /** The Store was restored to an earlier point. */
        void goBack(Duration elapsed) {
            elapsedNanos = Math.subtractExact(elapsedNanos, elapsed.toNanos());
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return Clock.fixed(instant(), zone);
        }

        @Override
        public Instant instant() {
            return origin.plusNanos(elapsedNanos);
        }
    }
}
