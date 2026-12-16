package systems.zlink.framework.locations.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkObjectCapability;
import systems.zlink.framework.locations.ZLinkObjectMaintenancePolicyKind;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityDelete;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityDeleted;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityExpectFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectAbortResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCommitResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectConflict;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservationRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserved;
import systems.zlink.framework.runtime.internal.locations.ZLinkOpaqueRecordKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRecordCodec;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReleaseResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRenewStale;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRenewed;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityExhausted;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.spots.ZLinkSpotKind;
import systems.zlink.framework.testsupport.ZLinkTestRedis;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Live-Redis behavioral oracle for the production Location Store path ({@link
 * ZLinkRedisLocationStore} wrapped by {@code ZLinkProviderLocationRepository}), independent of the
 * dead dedicated-Lua/HASH stack (the now-deleted {@code ZLinkRedisLocationRepository} and friends).
 *
 * <p>Before this test existed, live-Redis behavioral coverage of lease claim/renew/release/expiry,
 * descriptor publish/list/takeover fencing, authority reserve/commit/CAS, and capacity admission
 * only ran against the legacy Lua/HASH stack, which the live production wiring ({@link
 * ZLinkRedisLocationStore} constructed directly by every sample and e2e app) never uses. This class
 * is that missing oracle, and is a prerequisite for safely deleting the legacy stack.
 */
final class ZLinkRedisProviderLocationRepositoryLiveTest {
    private static final Instant UPDATED_AT = Instant.parse("2026-07-03T00:00:00Z");
    private static final RoutingId NODE_A = RoutingId.from(new byte[] {0x01});

    @Test
    void ownerLeaseClaimRenewReleaseAndExpiryAreFenced() throws Exception {
        try (var handle = liveRepository("owner-lease-live")) {
            ZLinkLocationRepository store = handle.repository();
            var claimed =
                    assertInstanceOf(
                            ZLinkOwnerLeaseClaimed.class,
                            store.claimOwnerLease("owner-live-a", Duration.ofSeconds(30))
                                    .toCompletableFuture()
                                    .get());
            var token = claimed.token();

            var found =
                    assertInstanceOf(
                            ZLinkOwnerLeaseFound.class,
                            store.readOwnerLease("owner-live-a").toCompletableFuture().get());
            assertEquals(token, found.token());

            assertInstanceOf(
                    ZLinkOwnerLeaseRenewed.class,
                    store.renewOwnerLease(token, Duration.ofSeconds(30))
                            .toCompletableFuture()
                            .get());

            var staleToken =
                    new ZLinkLocationOwnerToken(token.ownerId(), token.leaseGeneration() + 1);
            assertInstanceOf(
                    ZLinkOwnerLeaseRenewStale.class,
                    store.renewOwnerLease(staleToken, Duration.ofSeconds(30))
                            .toCompletableFuture()
                            .get());
            assertEquals(
                    ZLinkOwnerLeaseReleaseResult.STALE,
                    store.releaseOwnerLease(staleToken).toCompletableFuture().get());

            assertEquals(
                    ZLinkOwnerLeaseReleaseResult.RELEASED,
                    store.releaseOwnerLease(token).toCompletableFuture().get());
            assertInstanceOf(
                    ZLinkOwnerLeaseMissing.class,
                    store.readOwnerLease("owner-live-a").toCompletableFuture().get());
            assertEquals(
                    ZLinkOwnerLeaseReleaseResult.STALE,
                    store.releaseOwnerLease(token).toCompletableFuture().get());

            var shortLeaseDuration = Duration.ofMillis(300);
            var shortLived =
                    assertInstanceOf(
                            ZLinkOwnerLeaseClaimed.class,
                            store.claimOwnerLease("owner-live-a", shortLeaseDuration)
                                    .toCompletableFuture()
                                    .get());
            assertEquals(
                    shortLived.storeNow().plus(shortLeaseDuration), shortLived.leaseExpiresAt());
            assertEquals(
                    token.leaseGeneration() + 1,
                    shortLived.token().leaseGeneration(),
                    "generation must remain monotonic across release+reclaim");
            assertLeaseExpires(handle.store(), shortLived, shortLeaseDuration);
        }
    }

    private static void assertLeaseExpires(
            ZLinkRedisLocationStore store, ZLinkOwnerLeaseClaimed lease, Duration leaseDuration) {
        var key = ZLinkOwnerLeaseRecordCodec.key(lease.token().ownerId());
        assertTimeoutPreemptively(
                leaseDuration.plus(RedisProviderContractBackend.COMMAND_TIMEOUT),
                () -> {
                    // Compare expiry with the Store time returned by the same exact read.
                    while (true) {
                        var read = store.read(key, () -> false).toCompletableFuture().get();
                        if (read instanceof ZLinkStoreReadMissing missing) {
                            assertFalse(
                                    missing.storeNow().isBefore(lease.leaseExpiresAt()),
                                    "lease disappeared before its expiry");
                            return;
                        }
                        var value = assertInstanceOf(ZLinkStoreReadFound.class, read).value();
                        assertEquals(lease.leaseExpiresAt(), value.expiresAt());
                        assertTrue(
                                value.storeNow().isBefore(value.expiresAt()),
                                "exact read returned an expired lease");
                        Thread.sleep(Duration.ofMillis(10));
                    }
                });
    }

    @Test
    void meshNodeDescriptorPublishListTakeoverAndCapacityAreFenced() throws Exception {
        try (var handle = liveRepository("mesh-descriptor-live")) {
            ZLinkLocationRepository store = handle.repository();
            var owner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    store.claimOwnerLease(
                                                    "descriptor-owner-live", Duration.ofSeconds(30))
                                            .toCompletableFuture()
                                            .get())
                            .token();

            var initial = descriptor(NODE_A, 11, 1, owner, "player", 2, 1);
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    store.updateMeshNode(initial, ZLinkLocationWriteIntent.NEW_CLAIM)
                            .toCompletableFuture()
                            .get()
                            .status());
            // A renew must strictly advance descriptorRevision -- replaying
            // the exact same revision is not idempotent, it is stale.
            var renewed = descriptor(NODE_A, 11, 2, owner, "player", 2, 1);
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    store.updateMeshNode(renewed, ZLinkLocationWriteIntent.RENEW)
                            .toCompletableFuture()
                            .get()
                            .status());

            var page =
                    store.listMeshNodes("game", ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get();
            var stored = page.items().getFirst();
            assertEquals(renewed.meshName(), stored.meshName());
            assertEquals(renewed.objectCapabilities(), stored.objectCapabilities());
            assertEquals(renewed.capacity(), stored.capacity());

            // Same descriptorRevision as the currently stored row is not a
            // valid renew, and a live owner lease blocks a takeover: the
            // write must be ignored, not silently overwrite state.
            var sameRevisionDifferentBytes =
                    descriptor(NODE_A, 11, 2, owner, "different-type", 2, 1);
            assertEquals(
                    ZLinkLocationWriteStatus.IGNORED_STALE,
                    store.updateMeshNode(sameRevisionDifferentBytes, ZLinkLocationWriteIntent.RENEW)
                            .toCompletableFuture()
                            .get()
                            .status());

            // A different owner cannot take over while the current lease
            // is still live.
            var otherOwner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    store.claimOwnerLease(
                                                    "descriptor-owner-live-2",
                                                    Duration.ofSeconds(30))
                                            .toCompletableFuture()
                                            .get())
                            .token();
            var takeoverAttempt = descriptor(NODE_A, 11, 3, otherOwner, "player", 2, 1);
            assertEquals(
                    ZLinkLocationWriteStatus.IGNORED_STALE,
                    store.updateMeshNode(takeoverAttempt, ZLinkLocationWriteIntent.TAKEOVER)
                            .toCompletableFuture()
                            .get()
                            .status());

            var mutableUpdate = descriptor(NODE_A, 11, 3, owner, "player", 2, 1);
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    store.updateMeshNode(mutableUpdate, ZLinkLocationWriteIntent.RENEW)
                            .toCompletableFuture()
                            .get()
                            .status());

            String firstKey = ZLinkAuthorityKeyCodec.actor("descriptor-capacity-live-1");
            var first =
                    assertInstanceOf(
                            ZLinkObjectReserved.class,
                            store.reserve(
                                            reservationRequest(
                                                    firstKey, mutableUpdate, owner, "player"),
                                            () -> false)
                                    .toCompletableFuture()
                                    .get());
            var second =
                    assertInstanceOf(
                            ZLinkObjectReserved.class,
                            store.reserve(
                                            reservationRequest(
                                                    ZLinkAuthorityKeyCodec.actor(
                                                            "descriptor-capacity-live-2"),
                                                    mutableUpdate,
                                                    owner,
                                                    "player"),
                                            () -> false)
                                    .toCompletableFuture()
                                    .get());
            assertInstanceOf(
                    ZLinkPlacementCapacityExhausted.class,
                    store.reserve(
                                    reservationRequest(
                                            ZLinkAuthorityKeyCodec.actor(
                                                    "descriptor-capacity-live-3"),
                                            mutableUpdate,
                                            owner,
                                            "player"),
                                    () -> false)
                            .toCompletableFuture()
                            .get());
            assertEquals(
                    ZLinkObjectAbortResult.ABORTED,
                    store.abort(second.reservation(), () -> false).toCompletableFuture().get());
            assertInstanceOf(
                    ZLinkObjectConflict.class,
                    store.reserve(
                                    reservationRequest(
                                            ZLinkAuthorityKeyCodec.actor(
                                                    "descriptor-unsupported-type-live"),
                                            mutableUpdate,
                                            owner,
                                            "unsupported"),
                                    () -> false)
                            .toCompletableFuture()
                            .get());

            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    store.removeMeshNode(new ZLinkMeshNodeDescriptorKey("game", NODE_A), owner)
                            .toCompletableFuture()
                            .get());
            var replacement = descriptor(NODE_A, 12, 1, owner, "player", 3, 1);
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    store.updateMeshNode(replacement, ZLinkLocationWriteIntent.NEW_CLAIM)
                            .toCompletableFuture()
                            .get()
                            .status());
            // Location runtime §6.1 (#1432): creation transitions verify the target owner lease and
            // the target MeshNode descriptor's StoreVersion, so a reservation captured against a
            // since-replaced descriptor (new lifecycleGeneration) no longer commits.
            assertEquals(
                    ZLinkObjectCommitResult.STALE,
                    store.commit(first.reservation(), new byte[] {2}, () -> false)
                            .toCompletableFuture()
                            .get());
            assertEquals(
                    ZLinkObjectAbortResult.STALE,
                    store.abort(first.reservation(), () -> false).toCompletableFuture().get());
            assertEquals(
                    1,
                    store.listMeshNodes("game", ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get()
                            .items()
                            .getFirst()
                            .capacity()
                            .actors()
                            .reserved());
            assertEquals(1L, store.removeAllByOwner(owner).toCompletableFuture().get());
            assertInstanceOf(
                    systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing.class,
                    store.read(firstKey, () -> false).toCompletableFuture().get());
            assertEquals(
                    0,
                    store.listMeshNodes("game", ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get()
                            .items()
                            .getFirst()
                            .capacity()
                            .actors()
                            .reserved());
            // removeAllByOwner only reclaims authority rows (reservations
            // and active allocations); mesh node descriptors are a
            // separate lifecycle removed only through removeMeshNode.
            assertEquals(
                    1,
                    store.listMeshNodes("game", ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get()
                            .items()
                            .size());
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    store.removeMeshNode(new ZLinkMeshNodeDescriptorKey("game", NODE_A), owner)
                            .toCompletableFuture()
                            .get());
            assertEquals(
                    List.of(),
                    store.listMeshNodes("game", ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get()
                            .items());
        }
    }

    @Test
    void authorityReserveCommitAndCompareExchangeAreFenced() throws Exception {
        try (var handle = liveRepository("authority-cas-live")) {
            ZLinkLocationRepository store = handle.repository();
            var owner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    store.claimOwnerLease(
                                                    "authority-owner-live", Duration.ofSeconds(30))
                                            .toCompletableFuture()
                                            .get())
                            .token();
            var descriptor = descriptor(NODE_A, 1, 1, owner, "player", 1, 0);
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    store.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                            .toCompletableFuture()
                            .get()
                            .status());

            var first =
                    reservationRequest(
                            ZLinkAuthorityKeyCodec.actor("authority-cas-live-1"),
                            descriptor,
                            owner,
                            "player");
            var second =
                    reservationRequest(
                            ZLinkAuthorityKeyCodec.actor("authority-cas-live-2"),
                            descriptor,
                            owner,
                            "player");

            var reservation =
                    assertInstanceOf(
                                    ZLinkObjectReserved.class,
                                    store.reserve(first, () -> false).toCompletableFuture().get())
                            .reservation();
            assertInstanceOf(
                    ZLinkPlacementCapacityExhausted.class,
                    store.reserve(second, () -> false).toCompletableFuture().get());
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    store.commit(
                                    reservation,
                                    actorPayload(
                                            first.authorityKey(),
                                            descriptor,
                                            owner,
                                            "player",
                                            ZLinkActorAuthorityPayloadCodec.State.READY),
                                    () -> false)
                            .toCompletableFuture()
                            .get());
            assertInstanceOf(
                    ZLinkPlacementCapacityExhausted.class,
                    store.reserve(second, () -> false).toCompletableFuture().get());

            var current =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            store.read(first.authorityKey(), () -> false)
                                    .toCompletableFuture()
                                    .get());
            assertInstanceOf(
                    ZLinkAuthorityDeleted.class,
                    store.compareExchange(
                                    first.authorityKey(),
                                    new ZLinkAuthorityExpectFound(current.storeVersion()),
                                    new ZLinkAuthorityDelete(),
                                    () -> false)
                            .toCompletableFuture()
                            .get());
            // Now that the row is gone, the freed capacity admits a new
            // reservation.
            assertInstanceOf(
                    ZLinkObjectReserved.class,
                    store.reserve(second, () -> false).toCompletableFuture().get());
        }
    }

    @Test
    void oneMiBCreationRequestAuthorityIsStoredAndCommitted() throws Exception {
        try (var handle = liveRepository("one-mib-creation-live")) {
            ZLinkLocationRepository store = handle.repository();
            var owner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    store.claimOwnerLease(
                                                    "one-mib-owner-live", Duration.ofSeconds(30))
                                            .toCompletableFuture()
                                            .get())
                            .token();
            var descriptor = descriptor(NODE_A, 1, 1, owner, "player", 1, 0);
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    store.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                            .toCompletableFuture()
                            .get()
                            .status());

            byte[] content = new byte[ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES];
            for (int index = 0; index < content.length; index++) {
                content[index] = (byte) (index * 31 + 7);
            }
            byte[] sha256 = java.security.MessageDigest.getInstance("SHA-256").digest(content);
            String key = ZLinkAuthorityKeyCodec.actor("one-mib-live");
            var request =
                    new ZLinkObjectReservationRequest(
                            ZLinkPlacementObjectKind.ACTOR,
                            key,
                            "player",
                            content,
                            new ZLinkMeshNodeDescriptorKey(descriptor.meshName(), descriptor.rid()),
                            descriptor.lifecycleGeneration(),
                            owner,
                            actorPayload(
                                    key,
                                    descriptor,
                                    owner,
                                    "player",
                                    ZLinkActorAuthorityPayloadCodec.State.CREATING),
                            ZLinkPlacementCapacityBundle.actor(1));

            var reserved =
                    assertInstanceOf(
                            ZLinkObjectReserved.class,
                            store.reserve(request, () -> false).toCompletableFuture().get());
            var stored =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            store.read(request.authorityKey(), () -> false)
                                    .toCompletableFuture()
                                    .get());
            var pending = stored.pendingCreation().orElseThrow();
            assertEquals(content.length, pending.requestEncodedSize());
            org.junit.jupiter.api.Assertions.assertArrayEquals(sha256, pending.requestSha256());
            assertEquals("record-v1", pending.requestContentReference());
            var recordKey = ZLinkOpaqueRecordKey.of("creation-request", pending.reservationId());
            var record =
                    assertInstanceOf(
                                    ZLinkStoreReadFound.class,
                                    handle.store()
                                            .read(recordKey, () -> false)
                                            .toCompletableFuture()
                                            .get())
                            .value();
            org.junit.jupiter.api.Assertions.assertArrayEquals(content, record.bytes());
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    store.commit(
                                    reserved.reservation(),
                                    actorPayload(
                                            key,
                                            descriptor,
                                            owner,
                                            "player",
                                            ZLinkActorAuthorityPayloadCodec.State.READY),
                                    () -> false)
                            .toCompletableFuture()
                            .get());
            assertEquals(
                    true,
                    assertInstanceOf(
                                    ZLinkAuthoritySnapshot.class,
                                    store.read(request.authorityKey(), () -> false)
                                            .toCompletableFuture()
                                            .get())
                            .pendingCreation()
                            .isEmpty());
        }
    }

    @Test
    void fullRangeU64GenerationsAndDecimalCounterInteropLive() throws Exception {
        // Cross-language interop regression (java->dotnet relocation):
        // 1) dotnet publishes lifecycleGeneration as a random full-range
        //    u64 decimal string; java must read it back without a signed
        //    NumberFormatException ("18282048283864059584").
        // 2) the shared "zlink:v11:owner-counter" row must be a UTF-8
        //    decimal string (dotnet/cpp/node parse it as one), never raw
        //    big-endian bytes.
        long lifecycleGeneration = Long.parseUnsignedLong("18282048283864059584");
        try (var handle = liveRepository("u64-interop-live")) {
            ZLinkLocationRepository store = handle.repository();
            var owner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    store.claimOwnerLease("u64-owner-live", Duration.ofSeconds(30))
                                            .toCompletableFuture()
                                            .get())
                            .token();

            var counterRow =
                    assertInstanceOf(
                            systems.zlink.framework.locationprovider.ZLinkStoreReadFound.class,
                            handle.store()
                                    .read(
                                            new systems.zlink.framework.locationprovider
                                                    .ZLinkStoreKey("zlink:v11:owner-counter"),
                                            () -> false)
                                    .toCompletableFuture()
                                    .get());
            byte[] counterBytes = counterRow.value().bytes();
            org.junit.jupiter.api.Assertions.assertArrayEquals(
                    Long.toString(owner.leaseGeneration() + 1)
                            .getBytes(java.nio.charset.StandardCharsets.UTF_8),
                    counterBytes,
                    "owner counter must be a UTF-8 decimal string");
            for (byte b : counterBytes) {
                org.junit.jupiter.api.Assertions.assertTrue(
                        b >= '0' && b <= '9', "owner counter must contain only ASCII digits");
            }

            var published = descriptor(NODE_A, lifecycleGeneration, 1, owner, "player", 2, 1);
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    store.updateMeshNode(published, ZLinkLocationWriteIntent.NEW_CLAIM)
                            .toCompletableFuture()
                            .get()
                            .status());
            var listed =
                    store.listMeshNodes("game", ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get()
                            .items()
                            .getFirst();
            assertEquals(lifecycleGeneration, listed.lifecycleGeneration());
            assertEquals(
                    "18282048283864059584", Long.toUnsignedString(listed.lifecycleGeneration()));
        }

        // Relocation Store round trip of a payload embedding the same
        // full-range u64 decimal token (exercises the store's decimal
        // parse helpers against live Redis).
        String endpoint = ZLinkTestRedis.endpoint();
        try (var blobs =
                new ZLinkRedisRelocationStore(
                        new ZLinkRedisRelocationOptions()
                                .setConnectionString(endpoint)
                                .setKeyPrefix("zlink:u64-interop-live:" + UUID.randomUUID()))) {
            var reference =
                    new systems.zlink.framework.locationprovider.ZLinkBlobReference(
                            "u64-blob-" + UUID.randomUUID());
            byte[] payload =
                    "18282048283864059584".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            assertInstanceOf(
                    systems.zlink.framework.locationprovider.ZLinkBlobStored.class,
                    blobs.put(reference, payload, Duration.ofSeconds(30), () -> false)
                            .toCompletableFuture()
                            .get());
            var found =
                    assertInstanceOf(
                            systems.zlink.framework.locationprovider.ZLinkBlobFound.class,
                            blobs.read(reference, () -> false).toCompletableFuture().get());
            org.junit.jupiter.api.Assertions.assertArrayEquals(payload, found.bytes());
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void endedUserSpotReleasesEndedOwnerMembers(boolean liveMember) throws Exception {
        try (var handle = liveRepository("ended-spot-members-" + liveMember)) {
            ZLinkLocationRepository store = handle.repository();
            var oldOwner = claim(store, "ended-spot-old");
            var newOwner = claim(store, "ended-spot-new");
            var oldNode = spotDescriptor(RoutingId.from(new byte[] {0x0a}), oldOwner);
            var newNode = spotDescriptor(RoutingId.from(new byte[] {0x0b}), newOwner);
            for (var node : List.of(oldNode, newNode))
                assertEquals(
                        ZLinkLocationWriteStatus.STORED,
                        store.updateMeshNode(node, ZLinkLocationWriteIntent.NEW_CLAIM)
                                .toCompletableFuture()
                                .get()
                                .status());
            String spotKey = ZLinkAuthorityKeyCodec.spot("ended-spot");
            var spot =
                    assertInstanceOf(
                                    ZLinkObjectReserved.class,
                                    store.reserve(
                                                    spotRequest(spotKey, oldNode, oldOwner),
                                                    () -> false)
                                            .toCompletableFuture()
                                            .get())
                            .reservation();
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    store.commit(
                                    spot,
                                    new systems.zlink.framework.runtime.locations
                                                    .ZLinkServiceAuthorityPayloadCodec()
                                            .encodeUser(
                                                    systems.zlink.framework.runtime.locations
                                                            .ZLinkServiceAuthorityPayloadCodec.State
                                                            .READY,
                                                    "room",
                                                    "ended-spot",
                                                    oldOwner.ownerId(),
                                                    oldOwner.leaseGeneration(),
                                                    "game",
                                                    oldNode.rid(),
                                                    1),
                                    () -> false)
                            .toCompletableFuture()
                            .get());
            var memberNode = liveMember ? newNode : oldNode;
            var memberOwner = liveMember ? newOwner : oldOwner;
            String memberKey = ZLinkAuthorityKeyCodec.actor("ended-spot-member");
            var member =
                    assertInstanceOf(
                                    ZLinkObjectReserved.class,
                                    store.reserve(
                                                    actorRequest(
                                                            memberKey, memberNode, memberOwner),
                                                    () -> false)
                                            .toCompletableFuture()
                                            .get())
                            .reservation();
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    store.commit(
                                    member,
                                    new systems.zlink.framework.runtime.locations
                                                    .ZLinkActorAuthorityPayloadCodec()
                                            .encode(
                                                    systems.zlink.framework.runtime.locations
                                                            .ZLinkActorAuthorityPayloadCodec.State
                                                            .READY,
                                                    "player",
                                                    "ended-spot-member",
                                                    "ended-spot",
                                                    spot.objectGeneration(),
                                                    ZLinkSpotKind.USER.value(),
                                                    memberOwner.ownerId(),
                                                    memberOwner.leaseGeneration(),
                                                    "game",
                                                    memberNode.rid(),
                                                    1),
                                    () -> false)
                            .toCompletableFuture()
                            .get());
            store.releaseOwnerLease(oldOwner).toCompletableFuture().get();
            var next = store.reserve(spotRequest(spotKey, newNode, newOwner), () -> false);
            if (liveMember) {
                var failure =
                        org.junit.jupiter.api.Assertions.assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () -> next.toCompletableFuture().get());
                assertEquals(
                        systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                        assertInstanceOf(
                                        systems.zlink.framework.errors.ZLinkFrameworkException
                                                .class,
                                        failure.getCause())
                                .kind());
                assertEquals(
                        spot.objectGeneration(),
                        assertInstanceOf(
                                        ZLinkAuthoritySnapshot.class,
                                        store.read(spotKey, () -> false)
                                                .toCompletableFuture()
                                                .get())
                                .objectGeneration());
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        store.read(memberKey, () -> false).toCompletableFuture().get());
                return;
            }
            var recreated =
                    assertInstanceOf(ZLinkObjectReserved.class, next.toCompletableFuture().get())
                            .reservation();
            org.junit.jupiter.api.Assertions.assertTrue(
                    recreated.objectGeneration() > spot.objectGeneration());
            assertInstanceOf(
                    systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing.class,
                    store.read(memberKey, () -> false).toCompletableFuture().get());
            assertInstanceOf(
                    ZLinkObjectReserved.class,
                    store.reserve(actorRequest(memberKey, newNode, newOwner), () -> false)
                            .toCompletableFuture()
                            .get());
        }
    }

    private static ZLinkLocationOwnerToken claim(ZLinkLocationRepository store, String ownerId)
            throws Exception {
        return assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        store.claimOwnerLease(ownerId, Duration.ofSeconds(30))
                                .toCompletableFuture()
                                .get())
                .token();
    }

    private static ZLinkMeshNodeDescriptor spotDescriptor(
            RoutingId rid, ZLinkLocationOwnerToken owner) {
        return new ZLinkMeshNodeDescriptor(
                "game",
                rid,
                1,
                1,
                "tcp://127.0.0.1:7000",
                Map.of("game", 100),
                1,
                List.of(
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.USER_SPOT,
                                "room",
                                ZLinkObjectMaintenancePolicyKind.DISABLED,
                                false,
                                1),
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.ACTOR,
                                "player",
                                ZLinkObjectMaintenancePolicyKind.DISABLED,
                                false,
                                0)),
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.of("entry-" + rid),
                100,
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, 1),
                        new ZLinkCapacityUsage(0, 0, 1),
                        List.of()),
                new ZLinkActivationConcurrency(0, 128),
                Optional.empty(),
                systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState.SERVING,
                "security",
                owner.ownerId(),
                owner.leaseGeneration(),
                UPDATED_AT);
    }

    private static ZLinkObjectReservationRequest spotRequest(
            String key, ZLinkMeshNodeDescriptor descriptor, ZLinkLocationOwnerToken owner) {
        return new ZLinkObjectReservationRequest(
                ZLinkPlacementObjectKind.USER_SPOT,
                key,
                "room",
                new byte[32],
                new ZLinkMeshNodeDescriptorKey(descriptor.meshName(), descriptor.rid()),
                descriptor.lifecycleGeneration(),
                owner,
                new ZLinkServiceAuthorityPayloadCodec()
                        .encodeUser(
                                ZLinkServiceAuthorityPayloadCodec.State.CREATING,
                                "room",
                                ZLinkAuthorityKeyCodec.decode(key).id(),
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                descriptor.meshName(),
                                descriptor.rid(),
                                descriptor.lifecycleGeneration()),
                ZLinkPlacementCapacityBundle.spot(ZLinkPlacementObjectKind.USER_SPOT, "room", 1));
    }

    private static ZLinkObjectReservationRequest actorRequest(
            String key, ZLinkMeshNodeDescriptor descriptor, ZLinkLocationOwnerToken owner) {
        return reservationRequest(key, descriptor, owner, "player");
    }

    private static LiveRepository liveRepository(String label) {
        String endpoint = ZLinkTestRedis.endpoint();
        ZLinkRedisLocationStore store =
                new ZLinkRedisLocationStore(
                        new ZLinkRedisLocationOptions()
                                .setConnectionString(endpoint)
                                .setKeyPrefix("zlink:" + label + "-test:" + UUID.randomUUID()));
        return new LiveRepository(store, new ZLinkProviderLocationRepository(store));
    }

    private record LiveRepository(ZLinkRedisLocationStore store, ZLinkLocationRepository repository)
            implements AutoCloseable {
        @Override
        public void close() {
            store.close();
        }
    }

    private static ZLinkObjectReservationRequest reservationRequest(
            String authorityKey,
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkLocationOwnerToken owner,
            String stableType) {
        return new ZLinkObjectReservationRequest(
                ZLinkPlacementObjectKind.ACTOR,
                authorityKey,
                stableType,
                new byte[32],
                new ZLinkMeshNodeDescriptorKey(descriptor.meshName(), descriptor.rid()),
                descriptor.lifecycleGeneration(),
                owner,
                actorPayload(
                        authorityKey,
                        descriptor,
                        owner,
                        stableType,
                        ZLinkActorAuthorityPayloadCodec.State.CREATING),
                ZLinkPlacementCapacityBundle.actor(1));
    }

    private static byte[] actorPayload(
            String key,
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkLocationOwnerToken owner,
            String type,
            ZLinkActorAuthorityPayloadCodec.State state) {
        return new ZLinkActorAuthorityPayloadCodec()
                .encode(
                        state,
                        type,
                        ZLinkAuthorityKeyCodec.decode(key).id(),
                        descriptor.entrySpotId().orElse("entry"),
                        1,
                        ZLinkSpotKind.ENTRY.value(),
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        descriptor.meshName(),
                        descriptor.rid(),
                        descriptor.lifecycleGeneration());
    }

    private static ZLinkMeshNodeDescriptor descriptor(
            RoutingId rid,
            long lifecycleGeneration,
            long descriptorRevision,
            ZLinkLocationOwnerToken owner,
            String stableType,
            int activeLimit,
            int pendingLimit) {
        return new ZLinkMeshNodeDescriptor(
                "game",
                rid,
                lifecycleGeneration,
                descriptorRevision,
                "tcp://127.0.0.1:7000",
                Map.of("game", 100),
                1,
                List.of(
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.ACTOR,
                                stableType,
                                ZLinkObjectMaintenancePolicyKind.SNAPSHOT,
                                true,
                                0)),
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.of("entry-" + rid),
                100,
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, activeLimit),
                        new ZLinkCapacityUsage(0, 0, 0),
                        List.of()),
                new ZLinkActivationConcurrency(0, 128),
                Optional.empty(),
                systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState.SERVING,
                "security",
                owner.ownerId(),
                owner.leaseGeneration(),
                UPDATED_AT);
    }
}
