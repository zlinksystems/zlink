package systems.zlink.framework.locations.redis;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.lettuce.core.ScriptOutputType;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locationprovider.ZLinkStoreDelete;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkObjectCapability;
import systems.zlink.framework.locations.ZLinkObjectMaintenancePolicyKind;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.locations.ZLinkSpotTypeCapacity;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationOperationIdentity;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationOperationTerminal;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationTerminalState;
import systems.zlink.framework.runtime.internal.locations.ZLinkFanoutPublisherDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCommitResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservationRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserved;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;
import systems.zlink.framework.testsupport.ZLinkTestRedis;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletionException;

/**
 * Drives the PRODUCTION Redis write/read path (not a from-scratch decoder) against {@code
 * golden/store-record-v1.json} (checklist C-4, item 5).
 *
 * <p>Version and expiresAtMs are runtime-generated (a random version token, a wall-clock expiry) so
 * the full record cannot be byte-pinned against the fixture's synthetic values the way the
 * pure-function test can. What this test pins instead, against a real redis-server, using the
 * store's public write/read API plus a raw byte-value probe of the stored ZSET member:
 *
 * <ul>
 *   <li>Redis key derivation ({@link ZLinkRedisLocationKeys#opaqueRecordKey}) matches the golden
 *       {@code keyDerivation} vectors exactly.
 *   <li>The stored member carries the {@code 0x01} format tag as a raw byte outside the cmsgpack
 *       payload.
 *   <li>{@code rawBytes} (the caller's value bytes) round-trip byte-for-byte with no base64
 *       sub-layer -- verified by writing the exact {@code jsonBytesHex} payload from the fixture
 *       and reading it back both through the opaque store's public read() and through a raw
 *       ZREVRANGE probe.
 *   <li>Tombstones (delete) are encoded with {@code expiresAtMs == 0} and a genuine msgpack boolean
 *       tag ({@code 0xc3}), matching the {@code ownerLease-tombstone} vector's tail bytes.
 *   <li>An unrecognized leading format tag is an explicit failure, not a silent miss (clean break,
 *       no read-old).
 * </ul>
 */
final class ZLinkRedisStoreRecordGoldenConformanceTest {

    @Test
    void productionWritePathMatchesGoldenKeysAndWireShape() throws IOException {
        String endpoint = ZLinkTestRedis.endpoint();

        JsonNode fixture = readTree(sharedFixturePath());
        String prefix = fixture.path("prefixExample").asText();
        ZLinkRedisLocationKeys keys = new ZLinkRedisLocationKeys(prefix);

        for (JsonNode key : fixture.path("keyDerivation")) {
            String originalKey = key.path("preimagePrintable").asText().replace("\\u0000", "\0");
            // The fixture's preimage for opaque records is
            // "<recordKind>\0<...>", identical to the store's original key.
            // Owner ruling (2026-08-19): the Redis Cluster hashtag braces
            // around the domain tag are canonical
            // ("{prefix}:{zlink-location-v3}:opaque:{sha256hex}"); the
            // on-disk golden's brace-less redisKey field predates that
            // ruling and is being corrected separately, so the expected key
            // here is rebuilt with braces rather than compared verbatim
            // against the stale fixture field. The sha256hex component is
            // still the fixture's normative byte truth.
            String expectedKey =
                    prefix + ":{zlink-location-v3}:opaque:" + key.path("sha256Hex").asText();
            assertEquals(
                    expectedKey,
                    keys.opaqueRecordKey(originalKey),
                    "redis key derivation mismatch: " + key.path("record").asText());
        }

        String storePrefix = "goldenconf:" + UUID.randomUUID();
        ZLinkRedisLocationKeys storeKeys = new ZLinkRedisLocationKeys(storePrefix);
        try (var store =
                new ZLinkRedisLocationStore(
                        new ZLinkRedisLocationOptions()
                                .setConnectionString(endpoint)
                                .setKeyPrefix(storePrefix))) {

            Iterator<JsonNode> vectors =
                    fixture.path("valueVectors").path("genericOpaqueRecord").elements();
            while (vectors.hasNext()) {
                JsonNode vector = vectors.next();
                if (vector.path("tombstone").asBoolean()) {
                    continue;
                }
                String name = vector.path("name").asText();
                String originalKey = vector.path("originalKey").asText().replace("\\u0000", "\0");
                byte[] jsonBytes = HexFormat.of().parseHex(vector.path("jsonBytesHex").asText());

                var key = new ZLinkStoreKey(originalKey);
                var applied =
                        assertInstanceOf(
                                ZLinkStoreWriteApplied.class,
                                store.write(
                                                new ZLinkStoreWriteRequest(
                                                        List.of(),
                                                        List.of(
                                                                new ZLinkStorePut(
                                                                        key, jsonBytes, null))),
                                                () -> false)
                                        .toCompletableFuture()
                                        .join(),
                                "write did not apply: " + name);
                assertTrue(applied.putVersions().containsKey(key));

                var found =
                        assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                store.read(key, () -> false).toCompletableFuture().join(),
                                "record not readable back: " + name);
                assertArrayEquals(
                        jsonBytes,
                        found.value().bytes(),
                        "raw payload round-trip mismatch (no base64 layer): " + name);

                byte[] member = readRawZsetMember(endpoint, storeKeys.opaqueRecordKey(originalKey));
                assertEquals((byte) 0x01, member[0], "format tag mismatch: " + name);
                OpaqueMember decoded = decodeOpaqueMember(member, 1, member.length);
                assertEquals(originalKey, decoded.originalKey, "originalKey mismatch: " + name);
                assertArrayEquals(
                        jsonBytes,
                        decoded.rawBytes,
                        "cmsgpack str-family payload mismatch: " + name);
                assertFalse(decoded.tombstone, "unexpected tombstone: " + name);

                store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(), List.of(new ZLinkStoreDelete(key))),
                                () -> false)
                        .toCompletableFuture()
                        .join();

                byte[] tombstoneMember =
                        readRawZsetMember(endpoint, storeKeys.opaqueRecordKey(originalKey));
                OpaqueMember tombstone =
                        decodeOpaqueMember(tombstoneMember, 1, tombstoneMember.length);
                assertTrue(
                        tombstone.tombstone, "delete did not set the tombstone boolean: " + name);
                assertEquals(
                        0L,
                        tombstone.expiresAtMs,
                        "tombstone expiresAtMs sentinel must be 0: " + name);
                assertInstanceOf(
                        ZLinkStoreReadMissing.class,
                        store.read(key, () -> false).toCompletableFuture().join(),
                        "tombstoned record still reads as found: " + name);
            }
        }
    }

    /**
     * Drives {@code ZLinkProviderLocationRepository.updateMeshNode} -- the actual production
     * MeshNode descriptor writer, not a from-scratch encoder -- against the full-field {@code
     * meshNodeDescriptor-normal} vector (21-location-runtime.md#2.4), then reads the raw stored
     * bytes back and structurally compares them to the fixture's {@code decoded} JSON. {@code
     * leaseGeneration} is the one field the fixture can't pin ahead of time (it's issued by the
     * live owner-lease claim, still on its own pre-migration encoding until that record type's
     * turn), so it is substituted with the real claimed value on both sides before the comparison.
     */
    @Test
    void productionMeshNodeDescriptorWriteMatchesFullFieldVector() throws Exception {
        String endpoint = ZLinkTestRedis.endpoint();

        JsonNode fixture = readTree(sharedFixturePath());
        JsonNode keyVector = keyDerivationVector(fixture, "mesh-node-descriptor");
        JsonNode expectedRecord = valueVector(fixture, "meshNodeDescriptor-normal").path("decoded");
        JsonNode expectedDescriptor = expectedRecord.path("descriptor");

        String storePrefix = "goldenconf-mesh:" + UUID.randomUUID();
        try (var store =
                new ZLinkRedisLocationStore(
                        new ZLinkRedisLocationOptions()
                                .setConnectionString(endpoint)
                                .setKeyPrefix(storePrefix))) {
            var repository = new ZLinkProviderLocationRepository(store);
            var owner =
                    assertInstanceOf(
                            ZLinkOwnerLeaseClaimed.class,
                            repository
                                    .claimOwnerLease(
                                            expectedRecord.path("ownerId").asText(),
                                            Duration.ofMinutes(5))
                                    .toCompletableFuture()
                                    .get());

            var descriptor =
                    new ZLinkMeshNodeDescriptor(
                            expectedDescriptor.path("meshName").asText(),
                            RoutingId.fromHex(expectedDescriptor.path("routingIdHex").asText()),
                            Long.parseLong(expectedDescriptor.path("lifecycleGeneration").asText()),
                            Long.parseLong(expectedDescriptor.path("descriptorRevision").asText()),
                            expectedDescriptor.path("endpoint").asText(),
                            toChannelWeights(expectedDescriptor.path("channelWeights")),
                            Long.parseLong(expectedDescriptor.path("applicationVersion").asText()),
                            toCapabilities(expectedDescriptor.path("objectCapabilities")),
                            ZLinkMeshNodeObjectRole.SERVER,
                            Optional.of(expectedDescriptor.path("entrySpotId").asText()),
                            expectedDescriptor.path("placementWeight").asInt(),
                            toCapacity(expectedDescriptor.path("capacity")),
                            new ZLinkActivationConcurrency(
                                    expectedDescriptor
                                            .path("activationConcurrency")
                                            .path("active")
                                            .asInt(),
                                    expectedDescriptor
                                            .path("activationConcurrency")
                                            .path("limit")
                                            .asInt()),
                            Optional.empty(),
                            ZLinkFrameworkRuntimeState.SERVING,
                            expectedDescriptor.path("securityIdentity").asText(),
                            owner.token().ownerId(),
                            owner.token().leaseGeneration(),
                            Instant.ofEpochMilli(
                                    Long.parseLong(
                                            expectedDescriptor.path("updatedAtEpochMs").asText())));

            var written =
                    repository
                            .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                            .toCompletableFuture()
                            .get();
            assertEquals(ZLinkLocationWriteStatus.STORED, written.status());

            String preimage =
                    "mesh-node\0" + descriptor.meshName() + "\0" + descriptor.rid().toHex();
            assertEquals(
                    keyVector.path("preimagePrintable").asText().replace("\\u0000", "\0"),
                    preimage,
                    "mesh-node preimage does not match the golden vector");

            var raw =
                    assertInstanceOf(
                            ZLinkStoreReadFound.class,
                            store.read(new ZLinkStoreKey(preimage), () -> false)
                                    .toCompletableFuture()
                                    .get());
            JsonNode actual = new ObjectMapper().readTree(raw.value().bytes());

            String leaseGeneration = Long.toString(owner.token().leaseGeneration());
            ObjectNode expected = expectedRecord.deepCopy();
            expected.put("leaseGeneration", leaseGeneration);
            ((ObjectNode) expected.path("descriptor")).put("leaseGeneration", leaseGeneration);

            assertEquals(
                    expected, actual, "canonical JSON field mismatch against the golden vector");
        }
    }

    /**
     * Drives {@code ZLinkProviderLocationRepository.claimOwnerLease} -- the real production
     * owner-lease writer -- against the {@code ownerLease-expired} vector
     * (21-location-runtime.md#2.4), then reads the raw stored bytes back and structurally compares
     * them to the fixture's {@code decoded} JSON. {@code leaseGeneration} is issued by the live
     * Store-wide sequence, so it's substituted with the real claimed value on both sides before the
     * comparison, mirroring the MeshNode descriptor conformance test above.
     */
    @Test
    void productionOwnerLeaseClaimMatchesFullFieldVector() throws Exception {
        String endpoint = ZLinkTestRedis.endpoint();

        JsonNode fixture = readTree(sharedFixturePath());
        JsonNode keyVector = keyDerivationVector(fixture, "owner-lease");
        JsonNode expected = valueVector(fixture, "ownerLease-expired").path("decoded").deepCopy();
        String ownerId = expected.path("ownerId").asText();

        String storePrefix = "goldenconf-owner:" + UUID.randomUUID();
        try (var store =
                new ZLinkRedisLocationStore(
                        new ZLinkRedisLocationOptions()
                                .setConnectionString(endpoint)
                                .setKeyPrefix(storePrefix))) {
            var repository = new ZLinkProviderLocationRepository(store);
            var claimed =
                    assertInstanceOf(
                            ZLinkOwnerLeaseClaimed.class,
                            repository
                                    .claimOwnerLease(ownerId, Duration.ofMinutes(5))
                                    .toCompletableFuture()
                                    .get());

            String preimage = "owner-lease\0" + ownerId;
            assertEquals(
                    keyVector.path("preimagePrintable").asText().replace("\\u0000", "\0"),
                    preimage,
                    "owner-lease preimage does not match the golden vector");

            var raw =
                    assertInstanceOf(
                            ZLinkStoreReadFound.class,
                            store.read(new ZLinkStoreKey(preimage), () -> false)
                                    .toCompletableFuture()
                                    .get());
            JsonNode actual = new ObjectMapper().readTree(raw.value().bytes());

            ((ObjectNode) expected)
                    .put("leaseGeneration", Long.toString(claimed.token().leaseGeneration()));

            assertEquals(
                    expected, actual, "canonical JSON field mismatch against the golden vector");
        }
    }

    /**
     * Drives {@code ZLinkProviderLocationRepository.updateClientServer} -- the real production
     * ClientServer server descriptor writer -- against the full-field {@code
     * clientServerDescriptor-normal} vector (21-location-runtime.md#2.4), same pattern as the
     * MeshNode descriptor and owner-lease conformance tests above.
     */
    @Test
    void productionClientServerDescriptorWriteMatchesFullFieldVector() throws Exception {
        String endpoint = ZLinkTestRedis.endpoint();

        JsonNode fixture = readTree(sharedFixturePath());
        JsonNode keyVector = keyDerivationVector(fixture, "client-server-descriptor");
        JsonNode expectedRecord =
                valueVector(fixture, "clientServerDescriptor-normal").path("decoded");
        JsonNode expectedDescriptor = expectedRecord.path("descriptor");

        String storePrefix = "goldenconf-clientserver:" + UUID.randomUUID();
        try (var store =
                new ZLinkRedisLocationStore(
                        new ZLinkRedisLocationOptions()
                                .setConnectionString(endpoint)
                                .setKeyPrefix(storePrefix))) {
            var repository = new ZLinkProviderLocationRepository(store);
            var owner =
                    assertInstanceOf(
                            ZLinkOwnerLeaseClaimed.class,
                            repository
                                    .claimOwnerLease(
                                            expectedRecord.path("ownerId").asText(),
                                            Duration.ofMinutes(5))
                                    .toCompletableFuture()
                                    .get());

            var descriptor =
                    new ZLinkClientServerServerDescriptor(
                            expectedDescriptor.path("channelName").asText(),
                            RoutingId.fromHex(
                                    expectedDescriptor.path("serverRoutingIdHex").asText()),
                            Long.parseLong(expectedDescriptor.path("lifecycleGeneration").asText()),
                            Long.parseLong(expectedDescriptor.path("descriptorRevision").asText()),
                            expectedDescriptor.path("endpoint").asText(),
                            expectedDescriptor.path("weight").asInt(),
                            ZLinkFrameworkRuntimeState.SERVING,
                            expectedDescriptor.path("securityIdentity").asText(),
                            owner.token().ownerId(),
                            owner.token().leaseGeneration(),
                            Instant.ofEpochMilli(
                                    Long.parseLong(
                                            expectedDescriptor.path("updatedAtEpochMs").asText())));

            var written =
                    repository
                            .updateClientServer(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                            .toCompletableFuture()
                            .get();
            assertEquals(ZLinkLocationWriteStatus.STORED, written.status());

            String preimage =
                    "client-server\0"
                            + descriptor.channelName()
                            + "\0"
                            + descriptor.serverRid().toHex();
            assertEquals(
                    keyVector.path("preimagePrintable").asText().replace("\\u0000", "\0"),
                    preimage,
                    "client-server preimage does not match the golden vector");

            var raw =
                    assertInstanceOf(
                            ZLinkStoreReadFound.class,
                            store.read(new ZLinkStoreKey(preimage), () -> false)
                                    .toCompletableFuture()
                                    .get());
            JsonNode actual = new ObjectMapper().readTree(raw.value().bytes());

            String leaseGeneration = Long.toString(owner.token().leaseGeneration());
            ObjectNode expected = expectedRecord.deepCopy();
            expected.put("leaseGeneration", leaseGeneration);
            ((ObjectNode) expected.path("descriptor")).put("leaseGeneration", leaseGeneration);

            assertEquals(
                    expected, actual, "canonical JSON field mismatch against the golden vector");
        }
    }

    /**
     * Drives {@code ZLinkProviderLocationRepository.updateFanoutPublisher} -- the real production
     * fanout publisher descriptor writer -- against the full-field {@code
     * fanoutPublisherDescriptor-normal} vector (21-location-runtime.md#2.4), same pattern as the
     * MeshNode/ ClientServer descriptor and owner-lease conformance tests above.
     */
    @Test
    void productionFanoutPublisherDescriptorWriteMatchesFullFieldVector() throws Exception {
        String endpoint = ZLinkTestRedis.endpoint();

        JsonNode fixture = readTree(sharedFixturePath());
        JsonNode keyVector = keyDerivationVector(fixture, "fanout-publisher-descriptor");
        JsonNode expectedRecord =
                valueVector(fixture, "fanoutPublisherDescriptor-normal").path("decoded");
        JsonNode expectedDescriptor = expectedRecord.path("descriptor");

        String storePrefix = "goldenconf-fanout:" + UUID.randomUUID();
        try (var store =
                new ZLinkRedisLocationStore(
                        new ZLinkRedisLocationOptions()
                                .setConnectionString(endpoint)
                                .setKeyPrefix(storePrefix))) {
            var repository = new ZLinkProviderLocationRepository(store);
            var owner =
                    assertInstanceOf(
                            ZLinkOwnerLeaseClaimed.class,
                            repository
                                    .claimOwnerLease(
                                            expectedRecord.path("ownerId").asText(),
                                            Duration.ofMinutes(5))
                                    .toCompletableFuture()
                                    .get());

            var descriptor =
                    new ZLinkFanoutPublisherDescriptor(
                            expectedDescriptor.path("channelName").asText(),
                            RoutingId.fromHex(
                                    expectedDescriptor.path("publisherRoutingIdHex").asText()),
                            Long.parseLong(expectedDescriptor.path("lifecycleGeneration").asText()),
                            Long.parseLong(expectedDescriptor.path("descriptorRevision").asText()),
                            expectedDescriptor.path("endpoint").asText(),
                            ZLinkFrameworkRuntimeState.SERVING,
                            expectedDescriptor.path("securityIdentity").asText(),
                            owner.token().ownerId(),
                            owner.token().leaseGeneration(),
                            Instant.ofEpochMilli(
                                    Long.parseLong(
                                            expectedDescriptor.path("updatedAtEpochMs").asText())));

            var written =
                    repository
                            .updateFanoutPublisher(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                            .toCompletableFuture()
                            .get();
            assertEquals(ZLinkLocationWriteStatus.STORED, written.status());

            String preimage =
                    "fanout-publisher\0"
                            + descriptor.channelName()
                            + "\0"
                            + descriptor.publisherRid().toHex();
            assertEquals(
                    keyVector.path("preimagePrintable").asText().replace("\\u0000", "\0"),
                    preimage,
                    "fanout-publisher preimage does not match the golden" + " vector");

            var raw =
                    assertInstanceOf(
                            ZLinkStoreReadFound.class,
                            store.read(new ZLinkStoreKey(preimage), () -> false)
                                    .toCompletableFuture()
                                    .get());
            JsonNode actual = new ObjectMapper().readTree(raw.value().bytes());

            String leaseGeneration = Long.toString(owner.token().leaseGeneration());
            ObjectNode expected = expectedRecord.deepCopy();
            expected.put("leaseGeneration", leaseGeneration);
            ((ObjectNode) expected.path("descriptor")).put("leaseGeneration", leaseGeneration);

            assertEquals(
                    expected, actual, "canonical JSON field mismatch against the golden vector");
        }
    }

    /**
     * Drives {@code ZLinkProviderLocationRepository.reserve}/{@code commit} -- the real production
     * authority writer, not a from-scratch encoder -- against the full-field {@code
     * authority-actor-normal} vector (21-location-runtime.md#2.4): reserve then commit transitions
     * {@code allocation.state} from {@code reserved} to {@code active} and clears {@code
     * pendingCreation}, matching the fixture. {@code objectGeneration}/{@code
     * authorityOwnerGeneration} are issued from the live Store-wide sequence, so their exact values
     * can't be pinned ahead of time -- only their shape (positive integer strings) is asserted,
     * mirroring how {@code leaseGeneration} is handled in the descriptor conformance tests above.
     */
    @Test
    void productionAuthorityActorReserveCommitMatchesFullFieldVector() throws Exception {
        String endpoint = ZLinkTestRedis.endpoint();

        JsonNode fixture = readTree(sharedFixturePath());
        JsonNode keyVector = keyDerivationVector(fixture, "authority-actor");
        JsonNode expectedRecord = valueVector(fixture, "authority-actor-normal").path("decoded");
        JsonNode allocationNode = expectedRecord.path("allocation");
        JsonNode descriptorNode = allocationNode.path("descriptor");
        JsonNode capacityNode = allocationNode.path("capacity");

        String storePrefix = "goldenconf-authority-actor:" + UUID.randomUUID();
        try (var store =
                new ZLinkRedisLocationStore(
                        new ZLinkRedisLocationOptions()
                                .setConnectionString(endpoint)
                                .setKeyPrefix(storePrefix))) {
            var repository = new ZLinkProviderLocationRepository(store);
            var owner =
                    assertInstanceOf(
                            ZLinkOwnerLeaseClaimed.class,
                            repository
                                    .claimOwnerLease(
                                            expectedRecord.path("ownerId").asText(),
                                            Duration.ofMinutes(5))
                                    .toCompletableFuture()
                                    .get());

            var targetDescriptorKey =
                    new ZLinkMeshNodeDescriptorKey(
                            descriptorNode.path("meshName").asText(),
                            RoutingId.fromHex(descriptorNode.path("routingIdHex").asText()));
            long descriptorLifecycleGeneration =
                    Long.parseLong(allocationNode.path("descriptorLifecycleGeneration").asText());
            String stableType = allocationNode.path("stableType").asText();

            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    repository
                            .updateMeshNode(
                                    unlimitedMeshDescriptor(
                                            targetDescriptorKey,
                                            descriptorLifecycleGeneration,
                                            ZLinkPlacementObjectKind.ACTOR,
                                            stableType,
                                            owner.token()),
                                    ZLinkLocationWriteIntent.NEW_CLAIM)
                            .toCompletableFuture()
                            .get()
                            .status());

            String authorityContractKey = ZLinkAuthorityKeyCodec.actor("user:42");
            var request =
                    new ZLinkObjectReservationRequest(
                            ZLinkPlacementObjectKind.ACTOR,
                            authorityContractKey,
                            stableType,
                            new systems.zlink.framework.runtime.internal.locations
                                    .ZLinkCreationOperationIdentity(
                                    targetDescriptorKey.rid(),
                                    descriptorLifecycleGeneration,
                                    1,
                                    1),
                            targetDescriptorKey,
                            descriptorLifecycleGeneration,
                            owner.token(),
                            actorAuthority(
                                    ZLinkActorAuthorityPayloadCodec.State.CREATING,
                                    "user:42",
                                    stableType,
                                    owner.token(),
                                    targetDescriptorKey,
                                    descriptorLifecycleGeneration),
                            ZLinkPlacementCapacityBundle.actor(
                                    capacityNode.path("actors").asInt()));
            var reserved =
                    assertInstanceOf(
                            ZLinkObjectReserved.class,
                            repository.reserve(request, () -> false).toCompletableFuture().get());

            byte[] payload =
                    actorAuthority(
                            ZLinkActorAuthorityPayloadCodec.State.READY,
                            "user:42",
                            stableType,
                            owner.token(),
                            targetDescriptorKey,
                            descriptorLifecycleGeneration);
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    repository
                            .commit(reserved.reservation(), payload, () -> false)
                            .toCompletableFuture()
                            .get());

            String preimage = keyVector.path("preimagePrintable").asText().replace("\\u0000", "\0");
            var raw =
                    assertInstanceOf(
                            ZLinkStoreReadFound.class,
                            store.read(new ZLinkStoreKey(preimage), () -> false)
                                    .toCompletableFuture()
                                    .get());
            JsonNode actual = new ObjectMapper().readTree(raw.value().bytes());

            assertGenerationShape(actual, "objectGeneration");
            assertGenerationShape(actual, "authorityOwnerGeneration");
            ObjectNode expected = expectedRecord.deepCopy();
            expected.put("objectGeneration", actual.path("objectGeneration").asText());
            expected.put(
                    "authorityOwnerGeneration", actual.path("authorityOwnerGeneration").asText());
            expected.put("ownerLeaseGeneration", Long.toString(owner.token().leaseGeneration()));

            // The shared JSON fixture uses a placeholder for its nested payload.
            expected.put("payload", Base64.getEncoder().encodeToString(payload));

            assertEquals(
                    expected, actual, "canonical JSON field mismatch against the golden vector");
        }
    }

    /**
     * Drives {@code ZLinkProviderLocationRepository.reserve} -- without a commit -- against the
     * full-field {@code authority-spot-normal} vector: a reservation left pending matches the
     * fixture's {@code allocation.state == "reserved"} and populated {@code pendingCreation}.
     * {@code pendingCreation.reservationId} is a UUID minted by the live reserve() call, so it's
     * substituted the same way the dynamic generation fields are above.
     */
    @Test
    void productionAuthoritySpotReserveMatchesFullFieldVector() throws Exception {
        String endpoint = ZLinkTestRedis.endpoint();

        JsonNode fixture = readTree(sharedFixturePath());
        JsonNode keyVector = keyDerivationVector(fixture, "authority-spot");
        JsonNode expectedRecord = valueVector(fixture, "authority-spot-normal").path("decoded");
        JsonNode allocationNode = expectedRecord.path("allocation");
        JsonNode descriptorNode = allocationNode.path("descriptor");
        JsonNode capacityNode = allocationNode.path("capacity");

        String storePrefix = "goldenconf-authority-spot:" + UUID.randomUUID();
        try (var store =
                new ZLinkRedisLocationStore(
                        new ZLinkRedisLocationOptions()
                                .setConnectionString(endpoint)
                                .setKeyPrefix(storePrefix))) {
            var repository = new ZLinkProviderLocationRepository(store);
            var owner =
                    assertInstanceOf(
                            ZLinkOwnerLeaseClaimed.class,
                            repository
                                    .claimOwnerLease(
                                            expectedRecord.path("ownerId").asText(),
                                            Duration.ofMinutes(5))
                                    .toCompletableFuture()
                                    .get());

            var targetDescriptorKey =
                    new ZLinkMeshNodeDescriptorKey(
                            descriptorNode.path("meshName").asText(),
                            RoutingId.fromHex(descriptorNode.path("routingIdHex").asText()));
            long descriptorLifecycleGeneration =
                    Long.parseLong(allocationNode.path("descriptorLifecycleGeneration").asText());
            String stableType = allocationNode.path("stableType").asText();

            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    repository
                            .updateMeshNode(
                                    unlimitedMeshDescriptor(
                                            targetDescriptorKey,
                                            descriptorLifecycleGeneration,
                                            ZLinkPlacementObjectKind.USER_SPOT,
                                            stableType,
                                            owner.token()),
                                    ZLinkLocationWriteIntent.NEW_CLAIM)
                            .toCompletableFuture()
                            .get()
                            .status());

            String authorityContractKey = ZLinkAuthorityKeyCodec.spot("room:1");
            var request =
                    new ZLinkObjectReservationRequest(
                            ZLinkPlacementObjectKind.USER_SPOT,
                            authorityContractKey,
                            stableType,
                            new systems.zlink.framework.runtime.internal.locations
                                    .ZLinkCreationOperationIdentity(
                                    targetDescriptorKey.rid(),
                                    descriptorLifecycleGeneration,
                                    1,
                                    2),
                            targetDescriptorKey,
                            descriptorLifecycleGeneration,
                            owner.token(),
                            Base64.getDecoder().decode(expectedRecord.path("payload").asText()),
                            ZLinkPlacementCapacityBundle.spot(
                                    ZLinkPlacementObjectKind.USER_SPOT,
                                    stableType,
                                    capacityNode.path("spots").asInt()));
            var reserved =
                    assertInstanceOf(
                            ZLinkObjectReserved.class,
                            repository.reserve(request, () -> false).toCompletableFuture().get());

            String preimage = keyVector.path("preimagePrintable").asText().replace("\\u0000", "\0");
            var raw =
                    assertInstanceOf(
                            ZLinkStoreReadFound.class,
                            store.read(new ZLinkStoreKey(preimage), () -> false)
                                    .toCompletableFuture()
                                    .get());
            JsonNode actual = new ObjectMapper().readTree(raw.value().bytes());

            assertGenerationShape(actual, "objectGeneration");
            assertGenerationShape(actual, "authorityOwnerGeneration");
            ObjectNode expected = expectedRecord.deepCopy();
            expected.put("objectGeneration", actual.path("objectGeneration").asText());
            expected.put(
                    "authorityOwnerGeneration", actual.path("authorityOwnerGeneration").asText());
            expected.put("ownerLeaseGeneration", Long.toString(owner.token().leaseGeneration()));
            ObjectNode pendingExpected = (ObjectNode) expected.path("pendingCreation");
            pendingExpected.removeAll();
            pendingExpected.put("reservationId", reserved.reservation().reservationVersion());
            // The fixture's authority-spot-normal vector pairs
            // allocation.state == "active" with a populated
            // pendingCreation to exercise the wire codec's field
            // combinations broadly -- production reserve()/commit()
            // cannot reach that exact combination in one write (commit()
            // clears pendingCreation when it activates the allocation), so
            // this real, reserve()-only call is compared against the
            // fixture's other fields with allocation.state overridden to
            // "reserved" (the state a real pending reservation actually
            // has).
            ((ObjectNode) expected.path("allocation")).put("state", "reserved");

            assertEquals(
                    expected, actual, "canonical JSON field mismatch against the golden vector");
        }
    }

    @Test
    void productionCreationTerminalMatchesGoldenKeyAndRawValue() throws Exception {
        String endpoint = ZLinkTestRedis.endpoint();

        JsonNode fixture = readTree(sharedFixturePath());
        JsonNode keyVector = keyDerivationVector(fixture, "creation-terminal");
        String preimage = keyVector.path("preimagePrintable").asText().replace("\\u0000", "\0");
        var terminalFixture =
                readTree(ZLinkWireFiles.golden("creation-operation-terminal-v2.json"));
        var terminalGolden = terminalFixture.required("canonical").required(0);
        assertEquals("creationTerminalEmpty", terminalGolden.required("name").asText());
        byte[] envelope =
                HexFormat.of().parseHex(terminalGolden.required("framesHex").required(0).asText());
        String storePrefix = "goldenconf-creation-terminal:" + UUID.randomUUID();

        try (var store =
                new ZLinkRedisLocationStore(
                        new ZLinkRedisLocationOptions()
                                .setConnectionString(endpoint)
                                .setKeyPrefix(storePrefix))) {
            var repository = new ZLinkProviderLocationRepository(store);
            var owner =
                    assertInstanceOf(
                            ZLinkOwnerLeaseClaimed.class,
                            repository
                                    .claimOwnerLease(
                                            "creation-terminal-owner", Duration.ofMinutes(5))
                                    .toCompletableFuture()
                                    .get());
            var descriptorKey =
                    new ZLinkMeshNodeDescriptorKey(
                            "creation-terminal-mesh", RoutingId.fromHex("01020304"));
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    repository
                            .updateMeshNode(
                                    unlimitedMeshDescriptor(
                                            descriptorKey,
                                            1L,
                                            ZLinkPlacementObjectKind.ACTOR,
                                            "creation-terminal-actor",
                                            owner.token()),
                                    ZLinkLocationWriteIntent.NEW_CLAIM)
                            .toCompletableFuture()
                            .get()
                            .status());
            var reserved =
                    assertInstanceOf(
                            ZLinkObjectReserved.class,
                            repository
                                    .reserve(
                                            new ZLinkObjectReservationRequest(
                                                    ZLinkPlacementObjectKind.ACTOR,
                                                    ZLinkAuthorityKeyCodec.actor(
                                                            "creation-terminal-golden"),
                                                    "creation-terminal-actor",
                                                    new systems.zlink.framework.runtime.internal
                                                            .locations
                                                            .ZLinkCreationOperationIdentity(
                                                            descriptorKey.rid(), 1L, 1, 3),
                                                    descriptorKey,
                                                    1L,
                                                    owner.token(),
                                                    actorAuthority(
                                                            ZLinkActorAuthorityPayloadCodec.State
                                                                    .CREATING,
                                                            "creation-terminal-golden",
                                                            "creation-terminal-actor",
                                                            owner.token(),
                                                            descriptorKey,
                                                            1L),
                                                    ZLinkPlacementCapacityBundle.actor(1)),
                                            () -> false)
                                    .toCompletableFuture()
                                    .get());
            var operation =
                    new ZLinkCreationOperationIdentity(
                            RoutingId.fromHex("01020304"), 7L, 0x2aL, 1L);
            var terminal =
                    new ZLinkCreationOperationTerminal(
                            operation,
                            reserved.reservation(),
                            ZLinkCreationTerminalState.CREATED,
                            envelope,
                            Instant.now().plus(Duration.ofMinutes(5)));

            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    repository
                            .commit(
                                    reserved.reservation(),
                                    actorAuthority(
                                            ZLinkActorAuthorityPayloadCodec.State.READY,
                                            "creation-terminal-golden",
                                            "creation-terminal-actor",
                                            owner.token(),
                                            descriptorKey,
                                            1L),
                                    terminal,
                                    () -> false)
                            .toCompletableFuture()
                            .get());
            var raw =
                    assertInstanceOf(
                            ZLinkStoreReadFound.class,
                            store.read(new ZLinkStoreKey(preimage), () -> false)
                                    .toCompletableFuture()
                                    .get());
            assertArrayEquals(envelope, raw.value().bytes());
            var decoded =
                    new ZLinkServiceM6BWireCodec()
                            .decodeCreationOperationTerminal(
                                    raw.value().bytes(),
                                    "canonical-mesh",
                                    RoutingId.from("canonical-node"));
            assertEquals("actor-a", decoded.creation().actor().actorId());
            assertEquals(1L, decoded.creation().actor().objectGeneration());
            assertInstanceOf(
                    ZLinkStoreReadMissing.class,
                    store.read(new ZLinkStoreKey(preimage + ":payload"), () -> false)
                            .toCompletableFuture()
                            .get());
        }
    }

    private static byte[] actorAuthority(
            ZLinkActorAuthorityPayloadCodec.State state,
            String id,
            String type,
            ZLinkLocationOwnerToken owner,
            ZLinkMeshNodeDescriptorKey descriptor,
            long generation) {
        return new ZLinkActorAuthorityPayloadCodec()
                .encode(
                        state,
                        type,
                        id,
                        "entry",
                        1,
                        1,
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        descriptor.meshName(),
                        descriptor.rid(),
                        generation);
    }

    @Test
    void unrecognizedFormatTagFailsExplicitlyInsteadOfSilentlyMissing() throws IOException {
        String endpoint = ZLinkTestRedis.endpoint();

        String prefix = "goldenconf-tag:" + UUID.randomUUID();
        ZLinkRedisLocationKeys keys = new ZLinkRedisLocationKeys(prefix);
        var key = new ZLinkStoreKey("mesh-node\0main\0" + "01020304");
        String redisKey = keys.opaqueRecordKey(key.value());

        var connection =
                ZLinkRedisLocationConnection.forBytes(
                        new ZLinkRedisLocationOptions().setConnectionString(endpoint).redisUri());
        try {
            byte[] corrupted = new byte[] {0x02, (byte) 0x90};
            connection
                    .commands()
                    .thenCompose(
                            commands ->
                                    commands.<Long>eval(
                                            "return redis.call('ZADD', KEYS[1], 1, ARGV[1])",
                                            ScriptOutputType.INTEGER,
                                            new String[] {redisKey},
                                            corrupted))
                    .toCompletableFuture()
                    .join();

            try (var store =
                    new ZLinkRedisLocationStore(
                            new ZLinkRedisLocationOptions()
                                    .setConnectionString(endpoint)
                                    .setKeyPrefix(prefix))) {
                CompletionException failure =
                        assertThrows(
                                CompletionException.class,
                                () -> store.read(key, () -> false).toCompletableFuture().join());
                assertTrue(
                        failure.getCause() != null
                                && failure.getCause().getMessage() != null
                                && failure.getCause()
                                        .getMessage()
                                        .contains("zlink-opaque-record-tag"),
                        "expected an explicit tag-format failure, got: " + failure);
            }
        } finally {
            connection.closeAsync().toCompletableFuture().join();
        }
    }

    private static byte[] readRawZsetMember(String endpoint, String redisKey) {
        var connection =
                ZLinkRedisLocationConnection.<byte[]>forBytes(
                        new ZLinkRedisLocationOptions().setConnectionString(endpoint).redisUri());
        try {
            List<Object> members =
                    connection
                            .commands()
                            .thenCompose(
                                    commands ->
                                            commands.<List<Object>>eval(
                                                    "return redis.call('ZREVRANGE', KEYS[1], 0, 0)",
                                                    ScriptOutputType.MULTI,
                                                    new String[] {redisKey}))
                            .toCompletableFuture()
                            .join();
            return (byte[]) members.get(0);
        } finally {
            connection.closeAsync().toCompletableFuture().join();
        }
    }

    private record OpaqueMember(
            String originalKey,
            byte[] rawBytes,
            String version,
            long expiresAtMs,
            boolean tombstone) {}

    private static OpaqueMember decodeOpaqueMember(byte[] bytes, int offset, int end) {
        int[] cursor = {offset};
        int count = readArrayHead(bytes, cursor);
        if (count != 5) {
            throw new IllegalStateException("invalid opaque member arity: " + count);
        }
        String originalKey = new String(readStr(bytes, cursor), StandardCharsets.UTF_8);
        byte[] rawBytes = readStr(bytes, cursor);
        String version = new String(readStr(bytes, cursor), StandardCharsets.UTF_8);
        long expiresAtMs = readUint(bytes, cursor);
        boolean tombstone = readBool(bytes, cursor);
        if (cursor[0] != end) {
            throw new IllegalStateException("trailing byte after opaque member");
        }
        return new OpaqueMember(originalKey, rawBytes, version, expiresAtMs, tombstone);
    }

    private static int nextByte(byte[] bytes, int[] cursor) {
        return bytes[cursor[0]++] & 0xff;
    }

    private static int readArrayHead(byte[] bytes, int[] cursor) {
        int tag = nextByte(bytes, cursor);
        if ((tag & 0xf0) == 0x90) {
            return tag & 0x0f;
        }
        if (tag == 0xdc) {
            return (nextByte(bytes, cursor) << 8) | nextByte(bytes, cursor);
        }
        if (tag == 0xdd) {
            int v = 0;
            for (int i = 0; i < 4; i++) {
                v = (v << 8) | nextByte(bytes, cursor);
            }
            return v;
        }
        throw new IllegalStateException("invalid msgpack array tag: " + tag);
    }

    private static byte[] readStr(byte[] bytes, int[] cursor) {
        int tag = nextByte(bytes, cursor);
        int length;
        if ((tag & 0xe0) == 0xa0) {
            length = tag & 0x1f;
        } else if (tag == 0xd9) {
            length = nextByte(bytes, cursor);
        } else if (tag == 0xda) {
            length = (nextByte(bytes, cursor) << 8) | nextByte(bytes, cursor);
        } else if (tag == 0xdb) {
            length = 0;
            for (int i = 0; i < 4; i++) {
                length = (length << 8) | nextByte(bytes, cursor);
            }
        } else {
            throw new IllegalStateException("invalid msgpack str tag: " + tag);
        }
        byte[] value = java.util.Arrays.copyOfRange(bytes, cursor[0], cursor[0] + length);
        cursor[0] += length;
        return value;
    }

    private static long readUint(byte[] bytes, int[] cursor) {
        int tag = nextByte(bytes, cursor);
        if ((tag & 0x80) == 0) {
            return tag;
        }
        if (tag == 0xcc) {
            return nextByte(bytes, cursor);
        }
        if (tag == 0xcd) {
            return ((long) nextByte(bytes, cursor) << 8) | nextByte(bytes, cursor);
        }
        if (tag == 0xce) {
            long v = 0;
            for (int i = 0; i < 4; i++) {
                v = (v << 8) | nextByte(bytes, cursor);
            }
            return v;
        }
        if (tag == 0xcf) {
            long v = 0;
            for (int i = 0; i < 8; i++) {
                v = (v << 8) | nextByte(bytes, cursor);
            }
            return v;
        }
        throw new IllegalStateException("invalid msgpack uint tag: " + tag);
    }

    private static boolean readBool(byte[] bytes, int[] cursor) {
        int tag = nextByte(bytes, cursor);
        if (tag == 0xc2) {
            return false;
        }
        if (tag == 0xc3) {
            return true;
        }
        throw new IllegalStateException("invalid msgpack bool tag: " + tag);
    }

    private static JsonNode keyDerivationVector(JsonNode fixture, String record) {
        for (JsonNode key : fixture.path("keyDerivation")) {
            if (record.equals(key.path("record").asText())) {
                return key;
            }
        }
        throw new IllegalStateException("no keyDerivation vector named: " + record);
    }

    private static JsonNode valueVector(JsonNode fixture, String name) {
        for (JsonNode vector : fixture.path("valueVectors").path("genericOpaqueRecord")) {
            if (name.equals(vector.path("name").asText())) {
                return vector;
            }
        }
        throw new IllegalStateException("no value vector named: " + name);
    }

    private static Map<String, Integer> toChannelWeights(JsonNode node) {
        Map<String, Integer> weights = new LinkedHashMap<>();
        node.fields()
                .forEachRemaining(entry -> weights.put(entry.getKey(), entry.getValue().asInt()));
        return weights;
    }

    private static List<ZLinkObjectCapability> toCapabilities(JsonNode node) {
        List<ZLinkObjectCapability> capabilities = new ArrayList<>();
        node.forEach(
                capability ->
                        capabilities.add(
                                new ZLinkObjectCapability(
                                        objectKindFromWire(capability.path("objectKind").asText()),
                                        capability.path("stableType").asText(),
                                        policyFromWire(capability.path("policy").asText()),
                                        capability.path("hasSnapshotAdapter").asBoolean(),
                                        capability.path("limit").asInt(),
                                        capability.path("entryAccepted").asBoolean())));
        return capabilities;
    }

    private static ZLinkPlacementCapacity toCapacity(JsonNode node) {
        List<ZLinkSpotTypeCapacity> spotTypes = new ArrayList<>();
        node.path("spotTypes")
                .forEach(
                        spotType ->
                                spotTypes.add(
                                        new ZLinkSpotTypeCapacity(
                                                objectKindFromWire(
                                                        spotType.path("objectKind").asText()),
                                                spotType.path("stableType").asText(),
                                                toUsage(spotType))));
        return new ZLinkPlacementCapacity(
                toUsage(node.path("actors")), toUsage(node.path("spots")), spotTypes);
    }

    private static ZLinkCapacityUsage toUsage(JsonNode node) {
        return new ZLinkCapacityUsage(
                node.path("active").asInt(),
                node.path("reserved").asInt(),
                node.path("limit").asInt());
    }

    private static ZLinkPlacementObjectKind objectKindFromWire(String value) {
        return switch (value) {
            case "actor" -> ZLinkPlacementObjectKind.ACTOR;
            case "userSpot" -> ZLinkPlacementObjectKind.USER_SPOT;
            case "instanceSpot" -> ZLinkPlacementObjectKind.INSTANCE_SPOT;
            default -> throw new IllegalStateException("unrecognized objectKind: " + value);
        };
    }

    private static ZLinkObjectMaintenancePolicyKind policyFromWire(String value) {
        return switch (value) {
            case "disabled" -> ZLinkObjectMaintenancePolicyKind.DISABLED;
            case "recreate" -> ZLinkObjectMaintenancePolicyKind.RECREATE;
            case "snapshot" -> ZLinkObjectMaintenancePolicyKind.SNAPSHOT;
            default -> throw new IllegalStateException("unrecognized policy: " + value);
        };
    }

    // A MeshNode descriptor with unlimited (limit == 0) actor/spot capacity
    // and one matching object capability, so an authority reserve() against
    // it never hits ZLinkPlacementCapacityExhausted regardless of the
    // bundle size the golden vector asks for.
    private static ZLinkMeshNodeDescriptor unlimitedMeshDescriptor(
            ZLinkMeshNodeDescriptorKey key,
            long lifecycleGeneration,
            ZLinkPlacementObjectKind objectKind,
            String stableType,
            ZLinkLocationOwnerToken owner) {
        return new ZLinkMeshNodeDescriptor(
                key.meshName(),
                key.rid(),
                lifecycleGeneration,
                1,
                "tcp://127.0.0.1:7000",
                Map.of(),
                1,
                List.of(
                        new ZLinkObjectCapability(
                                objectKind,
                                stableType,
                                ZLinkObjectMaintenancePolicyKind.SNAPSHOT,
                                true,
                                0)),
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.of("entry-" + key.rid()),
                100,
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, 0),
                        new ZLinkCapacityUsage(0, 0, 0),
                        List.of()),
                new ZLinkActivationConcurrency(0, 128),
                Optional.empty(),
                ZLinkFrameworkRuntimeState.SERVING,
                "security",
                owner.ownerId(),
                owner.leaseGeneration(),
                Instant.now());
    }

    private static void assertGenerationShape(JsonNode record, String field) {
        String value = record.path(field).asText();
        assertTrue(record.path(field).isTextual(), field + " must be a JSON string");
        assertTrue(Long.parseLong(value) > 0, field + " must be a positive integer string");
    }

    private static Path sharedFixturePath() {
        return ZLinkWireFiles.golden("store-record-v1.json");
    }

    private static JsonNode readTree(Path path) throws IOException {
        return new ObjectMapper().readTree(Files.readString(path));
    }
}
