package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import static systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec.State.CLOSING;
import static systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec.State.CREATING;
import static systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec.State.READY;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkObjectCapability;
import systems.zlink.framework.locations.ZLinkObjectMaintenancePolicyKind;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityConflict;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityDelete;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityDeleted;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityExpectFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMutation;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityPut;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityRestore;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityStored;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationOperationIdentity;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationOperationTerminal;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationTerminalFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationTerminalMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationTerminalState;
import systems.zlink.framework.runtime.internal.locations.ZLinkFanoutPublisherDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkFanoutPublisherDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCommitResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectRejectResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservation;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservationRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserved;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimConflict;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReleaseResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRenewStale;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRenewed;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

class ZLinkInMemoryLocationStoreTest {
    private static final Instant NOW = Instant.parse("2026-07-03T00:00:00Z");
    private static final RoutingId NODE_A = RoutingId.from(new byte[] {0x01});

    @Test
    void oneMiBCreationRequestAuthorityIsStoredAndCommitted() throws Exception {
        var store = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("one-mib-owner", Duration.ofSeconds(30))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptor = meshNodeDescriptor(owner, 1, "tcp://127.0.0.1:7000");
        store.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        byte[] content = new byte[ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES];
        for (int index = 0; index < content.length; index++) {
            content[index] = (byte) (index * 31 + 7);
        }
        byte[] sha256 = java.security.MessageDigest.getInstance("SHA-256").digest(content);
        String key = ZLinkAuthorityKeyCodec.actor("one-mib-actor");
        var payloadCodec = new ZLinkActorAuthorityPayloadCodec();
        byte[] creating =
                payloadCodec.encode(
                        CREATING,
                        "player",
                        "one-mib-actor",
                        descriptor.entrySpotId().orElseThrow(),
                        1,
                        systems.zlink.framework.spots.ZLinkSpotKind.ENTRY.value(),
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        descriptor.meshName(),
                        descriptor.rid(),
                        descriptor.lifecycleGeneration());
        byte[] ready =
                payloadCodec.encode(
                        READY,
                        "player",
                        "one-mib-actor",
                        descriptor.entrySpotId().orElseThrow(),
                        1,
                        systems.zlink.framework.spots.ZLinkSpotKind.ENTRY.value(),
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        descriptor.meshName(),
                        descriptor.rid(),
                        descriptor.lifecycleGeneration());
        var reserved =
                assertInstanceOf(
                        ZLinkObjectReserved.class,
                        store.reserve(
                                        new ZLinkObjectReservationRequest(
                                                ZLinkPlacementObjectKind.ACTOR,
                                                key,
                                                "player",
                                                content,
                                                new ZLinkMeshNodeDescriptorKey("mesh", NODE_A),
                                                7,
                                                owner,
                                                creating,
                                                ZLinkPlacementCapacityBundle.actor(1)),
                                        () -> false)
                                .toCompletableFuture()
                                .get());
        var stored =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        store.read(key, () -> false).toCompletableFuture().get());
        var pending = stored.pendingCreation().orElseThrow();
        assertEquals("record-v1", pending.requestContentReference());
        org.junit.jupiter.api.Assertions.assertArrayEquals(
                content,
                store.readCreationRequest(pending.reservationId(), () -> false)
                        .toCompletableFuture()
                        .get()
                        .orElseThrow());
        assertEquals(content.length, pending.requestEncodedSize());
        org.junit.jupiter.api.Assertions.assertArrayEquals(sha256, pending.requestSha256());
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                store.commit(reserved.reservation(), ready, () -> false)
                        .toCompletableFuture()
                        .get());
        assertEquals(
                true,
                assertInstanceOf(
                                ZLinkAuthoritySnapshot.class,
                                store.read(key, () -> false).toCompletableFuture().get())
                        .pendingCreation()
                        .isEmpty());
        assertEquals(
                Optional.empty(),
                store.readCreationRequest(pending.reservationId(), () -> false)
                        .toCompletableFuture()
                        .get());
    }

    @Test
    void forceStop2646ReplacementLeasePreservesOldGeneration() throws Exception {
        var store = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("replacement-owner", Duration.ofSeconds(30))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptor = meshNodeDescriptor(owner, 1, "tcp://127.0.0.1:7000");
        store.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        String key = ZLinkAuthorityKeyCodec.actor("replacement-actor");
        assertInstanceOf(
                ZLinkObjectReserved.class,
                store.reserve(
                                new ZLinkObjectReservationRequest(
                                        ZLinkPlacementObjectKind.ACTOR,
                                        key,
                                        "player",
                                        new byte[32],
                                        new ZLinkMeshNodeDescriptorKey("mesh", NODE_A),
                                        7,
                                        owner,
                                        actorPayload(key, owner, NODE_A, CREATING, 1),
                                        ZLinkPlacementCapacityBundle.actor(1)),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        assertEquals(
                ZLinkOwnerLeaseReleaseResult.RELEASED,
                store.releaseOwnerLease(owner).toCompletableFuture().get());
        var replacement =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease(owner.ownerId(), Duration.ofSeconds(30))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        assertEquals(0L, store.removeAllByOwner(replacement).toCompletableFuture().get());
        assertInstanceOf(
                ZLinkAuthoritySnapshot.class,
                store.read(key, () -> false).toCompletableFuture().get());
        assertEquals(
                ZLinkOwnerLeaseReleaseResult.STALE,
                store.releaseOwnerLease(owner).toCompletableFuture().get());
        assertEquals(
                replacement,
                assertInstanceOf(
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkOwnerLeaseFound.class,
                                store.readOwnerLease(owner.ownerId()).toCompletableFuture().get())
                        .token());
        assertEquals(
                1,
                store.listMeshNodes("mesh", ZLinkPageRequest.firstPage())
                        .toCompletableFuture()
                        .get()
                        .items()
                        .size());
    }

    @Test
    void forceStop2646SweepMatchesOwnerAndPreservesDescriptors() throws Exception {
        var store = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("cleanup-owner", Duration.ofSeconds(30))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var other =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("other-owner", Duration.ofSeconds(30))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        for (var token : List.of(owner, other)) {
            var rid = token.equals(owner) ? NODE_A : RoutingId.from(new byte[] {2});
            var descriptor =
                    meshNodeDescriptor(token, rid, 7, 1, "tcp://127.0.0.1:7000", token.ownerId());
            store.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .get();
            String key = ZLinkAuthorityKeyCodec.actor(token.ownerId());
            assertInstanceOf(
                    ZLinkObjectReserved.class,
                    store.reserve(
                                    new ZLinkObjectReservationRequest(
                                            ZLinkPlacementObjectKind.ACTOR,
                                            key,
                                            "player",
                                            new byte[32],
                                            new ZLinkMeshNodeDescriptorKey("mesh", rid),
                                            7,
                                            token,
                                            actorPayload(key, token, rid, CREATING, 1),
                                            ZLinkPlacementCapacityBundle.actor(1)),
                                    () -> false)
                            .toCompletableFuture()
                            .get());
        }
        assertEquals(1L, store.removeAllByOwner(owner).toCompletableFuture().get());
        assertEquals(
                2,
                store.listMeshNodes("mesh", ZLinkPageRequest.firstPage())
                        .toCompletableFuture()
                        .get()
                        .items()
                        .size());
        assertInstanceOf(
                systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing.class,
                store.read(ZLinkAuthorityKeyCodec.actor(owner.ownerId()), () -> false)
                        .toCompletableFuture()
                        .get());
        assertInstanceOf(
                ZLinkAuthoritySnapshot.class,
                store.read(ZLinkAuthorityKeyCodec.actor(other.ownerId()), () -> false)
                        .toCompletableFuture()
                        .get());
        assertInstanceOf(
                systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound.class,
                store.readOwnerLease(owner.ownerId()).toCompletableFuture().get());
    }

    @Test
    void reincarnatePreservesOwnerAllocationAndFencesThePreviousGeneration() throws Exception {
        var store = newAuthorityStore();
        var owner = new ZLinkLocationOwnerToken("close-owner", 1);
        String key = ZLinkAuthorityKeyCodec.actor("close");
        var before = createActive(store, key, owner);
        byte[] replacementPayload = actorPayload(key, owner, NODE_A, READY, 3);
        var after =
                assertInstanceOf(
                        ZLinkAuthorityStored.class,
                        store.compareExchange(
                                        key,
                                        new ZLinkAuthorityExpectFound(before.storeVersion()),
                                        ZLinkAuthorityMutation.reincarnate(replacementPayload),
                                        () -> false)
                                .toCompletableFuture()
                                .get());
        assertEquals(before.objectGeneration() + 1, after.objectGeneration());
        assertEquals(before.authorityOwnerGeneration() + 1, after.authorityOwnerGeneration());
        assertEquals(before.ownerId(), after.ownerId());
        assertEquals(before.ownerLeaseGeneration(), after.ownerLeaseGeneration());
        assertEquals(before.allocation(), after.allocation());
        assertArrayEquals(replacementPayload, after.payload());
        assertInstanceOf(
                ZLinkAuthorityConflict.class,
                store.compareExchange(
                                key,
                                new ZLinkAuthorityExpectFound(before.storeVersion()),
                                new ZLinkAuthorityDelete(),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        var visible =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        store.read(key, () -> false).toCompletableFuture().get());
        assertEquals(after.storeVersion(), visible.storeVersion());
        assertEquals(after.objectGeneration(), visible.objectGeneration());
    }

    @Test
    void reservedReincarnateDoesNotConsumeGenerations() throws Exception {
        var store = newAuthorityStore();
        var owner = new ZLinkLocationOwnerToken("close-owner", 1);
        String key = ZLinkAuthorityKeyCodec.actor("reserved");
        var reserved = reserveActor(store, key, owner);
        var before =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        store.read(key, () -> false).toCompletableFuture().get());
        assertInstanceOf(
                ZLinkAuthorityConflict.class,
                store.compareExchange(
                                key,
                                new ZLinkAuthorityExpectFound(before.storeVersion()),
                                ZLinkAuthorityMutation.reincarnate(new byte[] {3}),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        var after =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        store.read(key, () -> false).toCompletableFuture().get());
        assertEquals(before.storeVersion(), after.storeVersion());
        assertArrayEquals(before.payload(), after.payload());
        var next = reserveActor(store, ZLinkAuthorityKeyCodec.actor("next"), owner);
        assertEquals(reserved.objectGeneration() + 1, next.objectGeneration());
        assertEquals(reserved.authorityOwnerGeneration() + 1, next.authorityOwnerGeneration());
    }

    @Test
    void expiredOwnerReincarnateLeavesAuthorityUnchanged() throws Exception {
        var leaseLive = new AtomicBoolean(true);
        var store =
                new ZLinkInMemoryAuthorityStore(
                        Clock.fixed(NOW, ZoneOffset.UTC),
                        ignored -> leaseLive.get(),
                        (descriptor, generation, owner) ->
                                meshNodeDescriptor(owner, 1, "tcp://127.0.0.1:7000"));
        var owner = new ZLinkLocationOwnerToken("close-owner", 1);
        String key = ZLinkAuthorityKeyCodec.actor("expired");
        var before = createActive(store, key, owner);
        leaseLive.set(false);
        assertInstanceOf(
                ZLinkAuthorityConflict.class,
                store.compareExchange(
                                key,
                                new ZLinkAuthorityExpectFound(before.storeVersion()),
                                ZLinkAuthorityMutation.reincarnate(new byte[] {3}),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        var after =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        store.read(key, () -> false).toCompletableFuture().get());
        assertEquals(before.storeVersion(), after.storeVersion());
        assertEquals(before.objectGeneration(), after.objectGeneration());
        assertEquals(before.authorityOwnerGeneration(), after.authorityOwnerGeneration());
    }

    @Test
    void creationTerminalsAreScopedToExactOperationAndRejectionReopensReservation()
            throws Exception {
        ZLinkInMemoryAuthorityStore store = newAuthorityStore();
        ZLinkLocationOwnerToken owner = new ZLinkLocationOwnerToken("owner", 1);
        ZLinkCreationOperationIdentity firstOperation =
                new ZLinkCreationOperationIdentity(NODE_A, 7, 1, 2);
        ZLinkCreationOperationIdentity secondOperation =
                new ZLinkCreationOperationIdentity(NODE_A, 7, 1, 3);

        ZLinkObjectReservation first =
                reserveActor(store, ZLinkAuthorityKeyCodec.actor("actor-a"), owner);
        byte[] createdEnvelope = new byte[] {1, 2, 3};
        ZLinkCreationOperationTerminal created =
                terminal(
                        firstOperation, first, ZLinkCreationTerminalState.CREATED, createdEnvelope);
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                store.commit(first, new byte[] {9}, created, () -> false)
                        .toCompletableFuture()
                        .get());
        assertEquals(
                ZLinkObjectCommitResult.ALREADY_COMMITTED,
                store.commit(first, new byte[] {9}, created, () -> false)
                        .toCompletableFuture()
                        .get());
        assertEquals(
                ZLinkObjectCommitResult.STALE,
                store.commit(
                                first,
                                new byte[] {9},
                                terminal(
                                        firstOperation,
                                        first,
                                        ZLinkCreationTerminalState.CREATED,
                                        new byte[] {1, 2, 4}),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        assertArrayEquals(
                createdEnvelope,
                assertInstanceOf(
                                ZLinkCreationTerminalFound.class,
                                store.readCreationTerminal(firstOperation, () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .terminalEnvelope());
        assertInstanceOf(
                ZLinkCreationTerminalMissing.class,
                store.readCreationTerminal(secondOperation, () -> false)
                        .toCompletableFuture()
                        .get());

        ZLinkObjectReservation rejectedReservation =
                reserveActor(store, ZLinkAuthorityKeyCodec.actor("actor-b"), owner);
        ZLinkCreationOperationTerminal rejected =
                terminal(
                        secondOperation,
                        rejectedReservation,
                        ZLinkCreationTerminalState.REJECTED,
                        new byte[] {4});
        assertEquals(
                ZLinkObjectRejectResult.REJECTED,
                store.reject(rejectedReservation, rejected, () -> false)
                        .toCompletableFuture()
                        .get());
        assertInstanceOf(
                ZLinkObjectReserved.class,
                store.reserve(
                                reservationRequest(ZLinkAuthorityKeyCodec.actor("actor-b"), owner),
                                () -> false)
                        .toCompletableFuture()
                        .get());
    }

    @Test
    void fanoutPublisherUsesDedicatedLifecycleAndOwnerFences() throws Exception {
        ZLinkInMemoryLocationStore store =
                new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        ZLinkLocationOwnerToken owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("fanout-owner", Duration.ofSeconds(30))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        ZLinkFanoutPublisherDescriptor initial =
                fanoutPublisher(owner, 7, 1, "tcp://127.0.0.1:7400");

        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                store.updateFanoutPublisher(initial, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        assertEquals(
                ZLinkLocationWriteStatus.IGNORED_STALE,
                store.updateFanoutPublisher(
                                fanoutPublisher(owner, 7, 1, "tcp://127.0.0.1:7401"),
                                ZLinkLocationWriteIntent.RENEW)
                        .toCompletableFuture()
                        .get()
                        .status());
        ZLinkFanoutPublisherDescriptor renewed = fanoutPublisher(owner, 7, 2, initial.endpoint());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                store.updateFanoutPublisher(renewed, ZLinkLocationWriteIntent.RENEW)
                        .toCompletableFuture()
                        .get()
                        .status());
        assertEquals(
                List.of(renewed),
                store.listFanoutPublishers("events", ZLinkPageRequest.firstPage())
                        .toCompletableFuture()
                        .get()
                        .items());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                store.removeFanoutPublisher(
                                new ZLinkFanoutPublisherDescriptorKey("events", NODE_A), owner)
                        .toCompletableFuture()
                        .get());
    }

    @Test
    void descriptorEndpointsAreNormalizedAtConstructionRegardlessOfOrigin() throws Exception {
        // Endpoint notation policy §2.3: normalization happens once, at the
        // point a descriptor is constructed (peer descriptor decode, local
        // assembly, or a Location Store row), not at every comparison site.
        // ZLinkFanoutPublisherDescriptor/ZLinkMeshNodeDescriptor normalize
        // in their compact constructors, so this holds independent of the
        // in-memory store.
        ZLinkInMemoryLocationStore store =
                new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        ZLinkLocationOwnerToken owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("normalization-owner", Duration.ofSeconds(30))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        ZLinkFanoutPublisherDescriptor fanout = fanoutPublisher(owner, 7, 1, "TCP://Host:0080/");
        assertEquals("tcp://host:80", fanout.endpoint());

        ZLinkMeshNodeDescriptor meshNode =
                meshNodeDescriptor(
                        owner,
                        NODE_A,
                        7,
                        1,
                        "TCP://[FE80::1%Eth0]:0080",
                        "mesh-entry-00000000-0000-4000-8000-000000000001");
        assertEquals("tcp://[fe80::1%Eth0]:80", meshNode.endpoint());

        // Write-time normalization also means a RENEW whose incoming
        // descriptor only differs by notation from the stored (already
        // normalized) descriptor compares equal, rather than being
        // spuriously rejected as a conflicting revision.
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                store.updateMeshNode(
                                meshNodeDescriptor(
                                        owner,
                                        NODE_A,
                                        7,
                                        1,
                                        "tcp://[fe80::1%eth0]:80",
                                        "mesh-entry-00000000-0000-4000-8000-000000000001"),
                                ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                store.updateMeshNode(
                                meshNodeDescriptor(
                                        owner,
                                        NODE_A,
                                        7,
                                        2,
                                        "TCP://[FE80::1%eth0]:0080",
                                        "mesh-entry-00000000-0000-4000-8000-000000000001"),
                                ZLinkLocationWriteIntent.RENEW)
                        .toCompletableFuture()
                        .get()
                        .status());
        assertEquals("tcp://[fe80::1%eth0]:80", onlyMeshNode(store).endpoint());
    }

    @Test
    void ownerLeaseUsesExactTokenForReadRenewAndRelease() throws Exception {
        ZLinkInMemoryLocationStore store =
                new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var claimed =
                assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        store.claimOwnerLease("owner-a", Duration.ofSeconds(30))
                                .toCompletableFuture()
                                .get());
        assertInstanceOf(
                ZLinkOwnerLeaseClaimConflict.class,
                store.claimOwnerLease("owner-a", Duration.ofSeconds(30))
                        .toCompletableFuture()
                        .get());
        assertEquals(
                claimed.token(),
                assertInstanceOf(
                                ZLinkOwnerLeaseFound.class,
                                store.readOwnerLease("owner-a").toCompletableFuture().get())
                        .token());
        assertInstanceOf(
                ZLinkOwnerLeaseRenewStale.class,
                store.renewOwnerLease(
                                new ZLinkLocationOwnerToken("owner-a", 99), Duration.ofSeconds(30))
                        .toCompletableFuture()
                        .get());
        assertInstanceOf(
                ZLinkOwnerLeaseRenewed.class,
                store.renewOwnerLease(claimed.token(), Duration.ofSeconds(30))
                        .toCompletableFuture()
                        .get());
        assertEquals(
                ZLinkOwnerLeaseReleaseResult.STALE,
                store.releaseOwnerLease(new ZLinkLocationOwnerToken("owner-a", 99))
                        .toCompletableFuture()
                        .get());
        assertEquals(
                ZLinkOwnerLeaseReleaseResult.RELEASED,
                store.releaseOwnerLease(claimed.token()).toCompletableFuture().get());
        var reclaimed =
                assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        store.claimOwnerLease("owner-a", Duration.ofSeconds(30))
                                .toCompletableFuture()
                                .get());
        assertEquals(claimed.token().leaseGeneration() + 1, reclaimed.token().leaseGeneration());
    }

    @Test
    void meshNodeRenewFencesImmutableFieldsAndProjectsAuthorityCapacity() throws Exception {
        ZLinkInMemoryLocationStore store =
                new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("mesh-owner", Duration.ofSeconds(30))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        ZLinkMeshNodeDescriptor initial = meshNodeDescriptor(owner, 1, "tcp://127.0.0.1:7000");
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                store.updateMeshNode(initial, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());

        assertEquals(
                ZLinkLocationWriteStatus.IGNORED_STALE,
                store.updateMeshNode(
                                meshNodeDescriptor(owner, 2, "tcp://127.0.0.1:7001"),
                                ZLinkLocationWriteIntent.RENEW)
                        .toCompletableFuture()
                        .get()
                        .status());

        String key = ZLinkAuthorityKeyCodec.actor("projected");
        var reserved =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                store.reserve(
                                                new ZLinkObjectReservationRequest(
                                                        ZLinkPlacementObjectKind.ACTOR,
                                                        key,
                                                        "player",
                                                        new byte[32],
                                                        new ZLinkMeshNodeDescriptorKey(
                                                                "mesh", NODE_A),
                                                        7,
                                                        owner,
                                                        actorPayload(
                                                                key, owner, NODE_A, CREATING, 1),
                                                        ZLinkPlacementCapacityBundle.actor(1)),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();
        assertEquals(actorCapacity(0, 1, 8), onlyMeshNode(store).capacity());

        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                store.commit(reserved, actorPayload(key, owner, NODE_A, READY, 2), () -> false)
                        .toCompletableFuture()
                        .get());
        assertEquals(actorCapacity(1, 0, 8), onlyMeshNode(store).capacity());

        var active =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        store.read(key, () -> false).toCompletableFuture().get());
        assertInstanceOf(
                ZLinkAuthorityDeleted.class,
                store.compareExchange(
                                key,
                                new ZLinkAuthorityExpectFound(active.storeVersion()),
                                new ZLinkAuthorityDelete(),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        assertEquals(actorCapacity(0, 0, 8), onlyMeshNode(store).capacity());
    }

    @Test
    void descriptorRemovalIsFencedWhenEntrySpotIdsMatch() throws Exception {
        ZLinkInMemoryLocationStore store =
                new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        ZLinkLocationOwnerToken firstOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("entry-owner-a", Duration.ofSeconds(30))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        ZLinkLocationOwnerToken secondOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("entry-owner-b", Duration.ofSeconds(30))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        String entrySpotId = "mesh-entry-00000000-0000-4000-8000-000000000099";
        ZLinkMeshNodeDescriptor first =
                meshNodeDescriptor(firstOwner, NODE_A, 7, 1, "tcp://127.0.0.1:7000", entrySpotId);
        RoutingId secondRid = RoutingId.from(new byte[] {0x02});
        ZLinkMeshNodeDescriptor second =
                meshNodeDescriptor(
                        secondOwner, secondRid, 8, 1, "tcp://127.0.0.1:7001", entrySpotId);

        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                store.updateMeshNode(first, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                store.updateMeshNode(second, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                store.removeMeshNode(new ZLinkMeshNodeDescriptorKey("mesh", NODE_A), firstOwner)
                        .toCompletableFuture()
                        .get());
        assertEquals(secondRid, onlyMeshNode(store).rid());
        assertEquals(
                ZLinkLocationWriteStatus.IGNORED_STALE,
                store.removeMeshNode(new ZLinkMeshNodeDescriptorKey("mesh", NODE_A), firstOwner)
                        .toCompletableFuture()
                        .get());
    }

    void preservePutCanSealAnActiveAuthorityWithoutChangingItsOwnerFence() throws Exception {
        ZLinkInMemoryAuthorityStore store = newAuthorityStore();
        var owner = new ZLinkLocationOwnerToken("source", 1);
        String key = ZLinkAuthorityKeyCodec.actor("closing");
        var active = createActive(store, key, owner);

        byte[] closingPayload = actorPayload(key, owner, NODE_A, CLOSING, 2);
        var closing =
                assertInstanceOf(
                        ZLinkAuthorityStored.class,
                        store.compareExchange(
                                        key,
                                        new ZLinkAuthorityExpectFound(active.storeVersion()),
                                        new ZLinkAuthorityPut(closingPayload),
                                        () -> false)
                                .toCompletableFuture()
                                .get());

        assertEquals(active.objectGeneration(), closing.objectGeneration());
        assertEquals(active.authorityOwnerGeneration(), closing.authorityOwnerGeneration());
        assertEquals(active.ownerId(), closing.ownerId());
        assertEquals(active.ownerLeaseGeneration(), closing.ownerLeaseGeneration());
        assertArrayEquals(closingPayload, closing.payload());
        assertInstanceOf(
                ZLinkAuthorityConflict.class,
                store.compareExchange(
                                key,
                                new ZLinkAuthorityExpectFound(active.storeVersion()),
                                new ZLinkAuthorityDelete(),
                                () -> false)
                        .toCompletableFuture()
                        .get());
    }

    @Test
    void concurrentCrossNodeSealCasHasOneWinnerAndLoserCannotDeleteIt() throws Exception {
        ZLinkInMemoryAuthorityStore store = newAuthorityStore();
        var owner = new ZLinkLocationOwnerToken("source", 1);
        String key = ZLinkAuthorityKeyCodec.actor("idle-race");
        var ready = createActive(store, key, owner);
        var expected = new ZLinkAuthorityExpectFound(ready.storeVersion());

        CompletableFuture<
                        systems.zlink.framework.runtime.internal.locations
                                .ZLinkAuthorityWriteResult>
                first =
                        CompletableFuture.supplyAsync(
                                () ->
                                        store.compareExchange(
                                                        key,
                                                        expected,
                                                        new ZLinkAuthorityPut(
                                                                actorPayload(
                                                                        key, owner, NODE_A, CLOSING,
                                                                        2)),
                                                        () -> false)
                                                .toCompletableFuture()
                                                .join());
        CompletableFuture<
                        systems.zlink.framework.runtime.internal.locations
                                .ZLinkAuthorityWriteResult>
                second =
                        CompletableFuture.supplyAsync(
                                () ->
                                        store.compareExchange(
                                                        key,
                                                        expected,
                                                        new ZLinkAuthorityPut(
                                                                actorPayload(
                                                                        key, owner, NODE_A, CLOSING,
                                                                        3)),
                                                        () -> false)
                                                .toCompletableFuture()
                                                .join());

        var results = List.of(first.get(), second.get());
        assertEquals(1, results.stream().filter(ZLinkAuthorityStored.class::isInstance).count());
        assertEquals(
                1,
                results.stream()
                        .filter(
                                systems.zlink.framework.runtime.internal.locations
                                                .ZLinkAuthorityConflict.class
                                        ::isInstance)
                        .count());
        var winner =
                results.stream()
                        .filter(ZLinkAuthorityStored.class::isInstance)
                        .map(ZLinkAuthorityStored.class::cast)
                        .findFirst()
                        .orElseThrow();

        // A losing idle-eviction worker still holds the READY version. It
        // must not remove the CLOSING row installed by the winner.
        assertInstanceOf(
                systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityConflict.class,
                store.compareExchange(key, expected, new ZLinkAuthorityDelete(), () -> false)
                        .toCompletableFuture()
                        .get());
        var current =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        store.read(key, () -> false).toCompletableFuture().get());
        assertEquals(winner.storeVersion(), current.storeVersion());
        assertEquals(owner.ownerId(), current.ownerId());
        assertEquals(owner.leaseGeneration(), current.ownerLeaseGeneration());
    }

    @Test
    void restoreRequiresExactOwnerButDoesNotRequireALiveLease() throws Exception {
        var leaseLive = new AtomicBoolean(true);
        ZLinkInMemoryAuthorityStore store =
                new ZLinkInMemoryAuthorityStore(
                        Clock.fixed(NOW, ZoneOffset.UTC),
                        ignored -> leaseLive.get(),
                        (descriptor, generation, owner) ->
                                meshNodeDescriptor(owner, 1, "tcp://127.0.0.1:7000"));
        var owner = new ZLinkLocationOwnerToken("source", 1);
        String key = ZLinkAuthorityKeyCodec.actor("restore");
        var created = createActive(store, key, owner);
        leaseLive.set(false);

        byte[] restoredPayload = actorPayload(key, owner, NODE_A, READY, 9);
        var restored =
                assertInstanceOf(
                        ZLinkAuthorityStored.class,
                        store.compareExchange(
                                        key,
                                        new ZLinkAuthorityExpectFound(created.storeVersion()),
                                        new ZLinkAuthorityRestore(restoredPayload, owner),
                                        () -> false)
                                .toCompletableFuture()
                                .get());

        assertArrayEquals(restoredPayload, restored.payload());
        assertEquals(created.objectGeneration(), restored.objectGeneration());
        assertEquals(created.authorityOwnerGeneration(), restored.authorityOwnerGeneration());
        assertEquals(owner.ownerId(), restored.ownerId());
        assertInstanceOf(
                ZLinkAuthorityConflict.class,
                store.compareExchange(
                                key,
                                new ZLinkAuthorityExpectFound(restored.storeVersion()),
                                new ZLinkAuthorityRestore(
                                        actorPayload(key, owner, NODE_A, READY, 8),
                                        new ZLinkLocationOwnerToken("other", 1)),
                                () -> false)
                        .toCompletableFuture()
                        .get());
    }

    @ParameterizedTest
    @EnumSource(
            value = ZLinkLocationWriteIntent.class,
            names = {"NEW_CLAIM", "RENEW"})
    void repeatedMeshNodeWriteDoesNotMutateDescriptor(ZLinkLocationWriteIntent intent)
            throws Exception {
        var store = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("repeat-owner", Duration.ofSeconds(30))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var first = meshNodeDescriptor(owner, 1, "tcp://127.0.0.1:7000");
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                store.updateMeshNode(first, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        var stored = onlyMeshNode(store);
        var stamp = store.getMeshNodeChangeStamp("mesh").toCompletableFuture().get();
        var retry =
                store.updateMeshNode(
                                copyDescriptorFields(
                                        first,
                                        NOW.plusSeconds(1),
                                        first.entrySpotId(),
                                        first.activationConcurrency()),
                                intent)
                        .toCompletableFuture()
                        .get();
        assertEquals(ZLinkLocationWriteStatus.STORED, retry.status());
        assertEquals(stamp, store.getMeshNodeChangeStamp("mesh").toCompletableFuture().get());
        assertEquals(stored, onlyMeshNode(store));
        assertEquals(
                ZLinkLocationWriteStatus.REJECTED_CONFLICT,
                store.updateMeshNode(
                                meshNodeDescriptor(owner, 2, "tcp://127.0.0.1:7000"),
                                ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        assertEquals(
                ZLinkLocationWriteStatus.REJECTED_CONFLICT,
                store.updateMeshNode(
                                meshNodeDescriptor(owner, 1, "tcp://127.0.0.1:7001"),
                                ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        var other =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("repeat-other", Duration.ofSeconds(30))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        assertEquals(
                ZLinkLocationWriteStatus.REJECTED_CONFLICT,
                store.updateMeshNode(
                                meshNodeDescriptor(other, 1, "tcp://127.0.0.1:7000"),
                                ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        store.releaseOwnerLease(owner).toCompletableFuture().get();
        assertEquals(
                ZLinkLocationWriteStatus.IGNORED_STALE,
                store.updateMeshNode(
                                copyDescriptorFields(
                                        first,
                                        NOW.plusSeconds(1),
                                        first.entrySpotId(),
                                        first.activationConcurrency()),
                                intent)
                        .toCompletableFuture()
                        .get()
                        .status());
    }

    @ParameterizedTest
    @CsvSource({"NEW_CLAIM,true", "NEW_CLAIM,false", "RENEW,true", "RENEW,false"})
    void repeatedMeshNodeWriteRejectsChangedEntrySpotOrActivationConcurrency(
            ZLinkLocationWriteIntent intent, boolean changeEntrySpot) throws Exception {
        var store = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease(
                                                "changed-repeat-owner", Duration.ofSeconds(30))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var first = meshNodeDescriptor(owner, 1, "tcp://127.0.0.1:7000");
        store.updateMeshNode(first, ZLinkLocationWriteIntent.NEW_CLAIM).toCompletableFuture().get();
        var stored = onlyMeshNode(store);
        var stamp = store.getMeshNodeChangeStamp("mesh").toCompletableFuture().get();
        var changed =
                changeEntrySpot
                        ? copyDescriptorFields(
                                first,
                                NOW.plusSeconds(1),
                                Optional.of("changed-entry-00000000-0000-4000-8000-000000000001"),
                                first.activationConcurrency())
                        : copyDescriptorFields(
                                first,
                                NOW.plusSeconds(1),
                                first.entrySpotId(),
                                new ZLinkActivationConcurrency(
                                        0, first.activationConcurrency().limit() + 1));
        if (intent.isNewClaim()) {
            assertEquals(
                    ZLinkLocationWriteStatus.REJECTED_CONFLICT,
                    store.updateMeshNode(changed, intent).toCompletableFuture().get().status());
        } else {
            assertThrows(
                    IllegalArgumentException.class, () -> store.updateMeshNode(changed, intent));
        }
        assertEquals(stored, onlyMeshNode(store));
        assertEquals(stamp, store.getMeshNodeChangeStamp("mesh").toCompletableFuture().get());
    }

    private static ZLinkMeshNodeDescriptor copyDescriptorFields(
            ZLinkMeshNodeDescriptor d,
            Instant at,
            Optional<String> entrySpotId,
            ZLinkActivationConcurrency activationConcurrency) {
        return new ZLinkMeshNodeDescriptor(
                d.meshName(),
                d.rid(),
                d.lifecycleGeneration(),
                d.descriptorRevision(),
                d.endpoint(),
                d.channelWeights(),
                d.applicationVersion(),
                d.objectCapabilities(),
                d.objectRole(),
                entrySpotId,
                d.placementWeight(),
                d.capacity(),
                activationConcurrency,
                d.maintenanceWave(),
                d.state(),
                d.securityIdentity(),
                d.ownerId(),
                d.leaseGeneration(),
                at);
    }

    @Test
    void meshNodeChangeStampTracksOnlyStoredMutations() throws Exception {
        ZLinkInMemoryLocationStore store =
                new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("stamp-owner", Duration.ofSeconds(30))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptor =
                meshNodeDescriptor(
                        owner,
                        NODE_A,
                        7,
                        1,
                        "tcp://127.0.0.1:7000",
                        "mesh-entry-00000000-0000-4000-8000-000000000077");

        assertEquals(
                OptionalLong.empty(),
                store.getMeshNodeChangeStamp("mesh").toCompletableFuture().get());
        store.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        assertEquals(
                OptionalLong.of(1),
                store.getMeshNodeChangeStamp("mesh").toCompletableFuture().get());
        store.removeMeshNode(new ZLinkMeshNodeDescriptorKey("mesh", NODE_A), owner)
                .toCompletableFuture()
                .get();
        assertEquals(
                OptionalLong.of(2),
                store.getMeshNodeChangeStamp("mesh").toCompletableFuture().get());
    }

    @Test
    void creationReservationFencesTargetDescriptorLifecycleAndOwner() throws Exception {
        ZLinkInMemoryAuthorityStore store = newAuthorityStore();
        var owner = new ZLinkLocationOwnerToken("target", 1);
        String key = ZLinkAuthorityKeyCodec.actor("created");
        byte[] creating = actorPayload(key, owner, NODE_A, CREATING, 1);
        byte[] ready = actorPayload(key, owner, NODE_A, READY, 2);
        var request =
                new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.ACTOR,
                        key,
                        "player",
                        new byte[32],
                        new ZLinkMeshNodeDescriptorKey("mesh", NODE_A),
                        7,
                        owner,
                        creating,
                        ZLinkPlacementCapacityBundle.actor(1));
        var reserved =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                store.reserve(request, () -> false).toCompletableFuture().get())
                        .reservation();
        var wrongLifecycle =
                new ZLinkObjectReservation(
                        reserved.authorityKey(),
                        reserved.storeVersion(),
                        reserved.objectGeneration(),
                        reserved.authorityOwnerGeneration(),
                        reserved.reservationVersion(),
                        reserved.targetDescriptor(),
                        reserved.targetDescriptorLifecycleGeneration() + 1,
                        reserved.targetOwner());

        assertEquals(
                ZLinkObjectCommitResult.STALE,
                store.commit(wrongLifecycle, ready, () -> false).toCompletableFuture().get());
        assertArrayEquals(
                creating,
                assertInstanceOf(
                                ZLinkAuthoritySnapshot.class,
                                store.read(request.authorityKey(), () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .payload());
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                store.commit(reserved, ready, () -> false).toCompletableFuture().get());
        assertArrayEquals(
                ready,
                assertInstanceOf(
                                ZLinkAuthoritySnapshot.class,
                                store.read(request.authorityKey(), () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .payload());
    }

    @Test
    void newClaimRejectsWhenExistingOwnerLeaseIsLive() throws Exception {
        ZLinkInMemoryLocationStore store =
                new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var ownerA =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("owner-a", Duration.ofSeconds(30))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var first =
                store.updateMeshNode(
                                meshNodeDescriptor(ownerA, 1, "tcp://127.0.0.1:6000"),
                                ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get();
        var ownerB =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("owner-b", Duration.ofSeconds(30))
                                        .toCompletableFuture()
                                        .get())
                        .token();

        var conflict =
                store.updateMeshNode(
                                meshNodeDescriptor(ownerB, 1, "tcp://127.0.0.1:6000"),
                                ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get();

        assertEquals(ZLinkLocationWriteStatus.STORED, first.status());
        assertEquals(7, first.generation());
        assertEquals(ZLinkLocationWriteStatus.REJECTED_CONFLICT, conflict.status());
    }

    @RepeatedTest(100)
    void fixedRidClaimWaitsThreeMarginsAfterTheOldLeaseIsObservedInvalid() throws Exception {
        var monotonicNanos = new AtomicLong();
        var store =
                new ZLinkInMemoryLocationStore(
                        Clock.fixed(NOW, ZoneOffset.UTC), monotonicNanos::get, Duration.ofNanos(1));
        var oldOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("fixed-rid-old", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var oldDescriptor = meshNodeDescriptor(oldOwner, 1, "tcp://127.0.0.1:6000");
        var waiting =
                assertUnavailable(
                        () ->
                                store.updateMeshNode(
                                        oldDescriptor,
                                        systems.zlink.framework.runtime.internal.locations
                                                .ZLinkDescriptorWriteIntent.FixedRidNewClaim
                                                .FIXED_RID_NEW_CLAIM));
        assertEquals("MeshNode fixed RID claim is within its release wait", waiting.getMessage());
        monotonicNanos.addAndGet(3);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                store.updateMeshNode(
                                oldDescriptor,
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkDescriptorWriteIntent.FixedRidNewClaim
                                        .FIXED_RID_NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        assertEquals(
                ZLinkOwnerLeaseReleaseResult.RELEASED,
                store.releaseOwnerLease(oldOwner).toCompletableFuture().get());
        var nextOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("fixed-rid-next", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var replacement = meshNodeDescriptor(nextOwner, 2, "tcp://127.0.0.1:6001");

        assertUnavailable(
                () ->
                        store.updateMeshNode(
                                replacement,
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkDescriptorWriteIntent.FixedRidNewClaim
                                        .FIXED_RID_NEW_CLAIM));
        var retained =
                store.listMeshNodes("mesh", ZLinkPageRequest.firstPage())
                        .toCompletableFuture()
                        .get()
                        .items()
                        .getFirst();
        assertEquals(oldOwner.ownerId(), retained.ownerId());
        monotonicNanos.addAndGet(2);
        assertUnavailable(
                () ->
                        store.updateMeshNode(
                                replacement,
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkDescriptorWriteIntent.FixedRidNewClaim
                                        .FIXED_RID_NEW_CLAIM));
        monotonicNanos.incrementAndGet();
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                store.updateMeshNode(
                                replacement,
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkDescriptorWriteIntent.FixedRidNewClaim
                                        .FIXED_RID_NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
    }

    @RepeatedTest(100)
    void fixedRidClaimWaitsThreeMarginsAfterNormalRemovalLeavesDescriptorMissing()
            throws Exception {
        var monotonicNanos = new AtomicLong();
        Duration margin = Duration.ofNanos(1);
        var store =
                new ZLinkInMemoryLocationStore(
                        Clock.fixed(NOW, ZoneOffset.UTC), monotonicNanos::get, margin);
        var oldOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("fixed-rid-clean-old", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var oldDescriptor = meshNodeDescriptor(oldOwner, 1, "tcp://127.0.0.1:6000");

        assertUnavailable(
                () ->
                        store.updateMeshNode(
                                oldDescriptor,
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkDescriptorWriteIntent.FixedRidNewClaim
                                        .FIXED_RID_NEW_CLAIM));
        monotonicNanos.addAndGet(margin.multipliedBy(3).toNanos());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                store.updateMeshNode(
                                oldDescriptor,
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkDescriptorWriteIntent.FixedRidNewClaim
                                        .FIXED_RID_NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                store.removeMeshNode(new ZLinkMeshNodeDescriptorKey("mesh", NODE_A), oldOwner)
                        .toCompletableFuture()
                        .get());
        assertEquals(
                ZLinkOwnerLeaseReleaseResult.RELEASED,
                store.releaseOwnerLease(oldOwner).toCompletableFuture().get());

        var nextOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("fixed-rid-clean-next", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var replacement = meshNodeDescriptor(nextOwner, 2, "tcp://127.0.0.1:6001");
        assertUnavailable(
                () ->
                        store.updateMeshNode(
                                replacement,
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkDescriptorWriteIntent.FixedRidNewClaim
                                        .FIXED_RID_NEW_CLAIM));
        assertEquals(
                0,
                store.listMeshNodes("mesh", ZLinkPageRequest.firstPage())
                        .toCompletableFuture()
                        .get()
                        .items()
                        .size());

        monotonicNanos.addAndGet(margin.multipliedBy(3).toNanos() - 1);
        assertUnavailable(
                () ->
                        store.updateMeshNode(
                                replacement,
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkDescriptorWriteIntent.FixedRidNewClaim
                                        .FIXED_RID_NEW_CLAIM));
        monotonicNanos.incrementAndGet();
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                store.updateMeshNode(
                                replacement,
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkDescriptorWriteIntent.FixedRidNewClaim
                                        .FIXED_RID_NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
    }

    @RepeatedTest(100)
    void readyAuthorityRecreationWaitsThreeMarginsAndReservationReleaseDoesNotWait()
            throws Exception {
        var monotonicNanos = new AtomicLong();
        var store =
                new ZLinkInMemoryLocationStore(
                        Clock.fixed(NOW, ZoneOffset.UTC), monotonicNanos::get, Duration.ofNanos(1));
        var oldOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("ready-old", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var oldDescriptor = meshNodeDescriptor(oldOwner, 1, "tcp://127.0.0.1:6100");
        store.updateMeshNode(oldDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        String key = ZLinkAuthorityKeyCodec.actor("ready-recreate");
        var oldRequest = actorRequest(key, oldDescriptor, oldOwner, 1);
        var oldReservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                store.reserve(oldRequest, () -> false).toCompletableFuture().get())
                        .reservation();
        byte[] readyPayload =
                new systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                READY,
                                "player",
                                "ready-recreate",
                                "ready-entry",
                                1,
                                1,
                                oldOwner.ownerId(),
                                oldOwner.leaseGeneration(),
                                oldDescriptor.meshName(),
                                oldDescriptor.rid(),
                                1);
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                store.commit(oldReservation, readyPayload, () -> false)
                        .toCompletableFuture()
                        .get());
        var before =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        store.read(key, () -> false).toCompletableFuture().get());
        store.releaseOwnerLease(oldOwner).toCompletableFuture().get();
        var nextOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("ready-next", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var nextDescriptor =
                meshNodeDescriptor(
                        nextOwner,
                        RoutingId.from(new byte[] {2}),
                        8,
                        1,
                        "tcp://127.0.0.1:6101",
                        "ready-next-entry",
                        ZLinkObjectMaintenancePolicyKind.DISABLED);
        store.updateMeshNode(nextDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        var nextRequest = actorRequest(key, nextDescriptor, nextOwner, 2);

        assertUnavailable(() -> store.reserve(nextRequest, () -> false));
        assertEquals(
                before.storeVersion(),
                assertInstanceOf(
                                ZLinkAuthoritySnapshot.class,
                                store.read(key, () -> false).toCompletableFuture().get())
                        .storeVersion());
        monotonicNanos.addAndGet(3);
        assertInstanceOf(
                ZLinkObjectReserved.class,
                store.reserve(nextRequest, () -> false).toCompletableFuture().get());

        var reservationOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("reservation-old", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var reservationDescriptor =
                meshNodeDescriptor(
                        reservationOwner,
                        RoutingId.from(new byte[] {3}),
                        9,
                        1,
                        "tcp://127.0.0.1:6102",
                        "reservation-entry");
        store.updateMeshNode(reservationDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        String reservationKey = ZLinkAuthorityKeyCodec.actor("reservation-recreate");
        assertInstanceOf(
                ZLinkObjectReserved.class,
                store.reserve(
                                actorRequest(
                                        reservationKey, reservationDescriptor, reservationOwner, 1),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        store.releaseOwnerLease(reservationOwner).toCompletableFuture().get();
        var reservationSuccessor =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("reservation-next", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var successorDescriptor =
                meshNodeDescriptor(
                        reservationSuccessor,
                        RoutingId.from(new byte[] {4}),
                        10,
                        1,
                        "tcp://127.0.0.1:6103",
                        "reservation-next-entry");
        store.updateMeshNode(successorDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        assertInstanceOf(
                ZLinkObjectReserved.class,
                store.reserve(
                                actorRequest(
                                        reservationKey,
                                        successorDescriptor,
                                        reservationSuccessor,
                                        2),
                                () -> false)
                        .toCompletableFuture()
                        .get());
    }

    private enum CreationRequestExit {
        REJECT,
        ABORT_WITHOUT_TERMINAL,
        ABORT_WITH_TERMINAL
    }

    // Location runtime §7: every path that clears pendingCreation deletes the creation request
    // record. Commit is covered by oneMiBCreationRequestAuthorityIsStoredAndCommitted.
    @ParameterizedTest
    @EnumSource(CreationRequestExit.class)
    void rejectAndAbortDeleteTheCreationRequestRecord(CreationRequestExit exit) throws Exception {
        var store = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var owner = claimOwnerWithDescriptor(store, "exit-owner", 1, "tcp://127.0.0.1:6203");
        var operation = new ZLinkCreationOperationIdentity(NODE_A, 7, 1, 2);
        String key = ZLinkAuthorityKeyCodec.actor("creation-exit");
        var reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                store.reserve(
                                                actorRequest(
                                                        key, owner.descriptor(), owner.token(), 1),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();
        String reservationId = pendingReservationId(store, key);
        assertCreationRequest(store, reservationId, true);

        switch (exit) {
            case REJECT ->
                    assertEquals(
                            ZLinkObjectRejectResult.REJECTED,
                            store.reject(
                                            reservation,
                                            terminal(
                                                    operation,
                                                    reservation,
                                                    ZLinkCreationTerminalState.REJECTED,
                                                    new byte[] {4}),
                                            () -> false)
                                    .toCompletableFuture()
                                    .get());
            case ABORT_WITHOUT_TERMINAL ->
                    assertEquals(
                            systems.zlink.framework.runtime.internal.locations
                                    .ZLinkObjectAbortResult.ABORTED,
                            store.abort(reservation, () -> false).toCompletableFuture().get());
            case ABORT_WITH_TERMINAL ->
                    assertEquals(
                            systems.zlink.framework.runtime.internal.locations
                                    .ZLinkObjectAbortResult.ABORTED,
                            store.abort(
                                            reservation,
                                            terminal(
                                                    operation,
                                                    reservation,
                                                    ZLinkCreationTerminalState.FAILED,
                                                    new byte[] {5}),
                                            () -> false)
                                    .toCompletableFuture()
                                    .get());
        }
        assertCreationRequest(store, reservationId, false);
    }

    @Test
    void staleReclaimDeletesTheCreationRequestRecord() throws Exception {
        var store =
                new ZLinkInMemoryLocationStore(
                        Clock.fixed(NOW, ZoneOffset.UTC),
                        new AtomicLong()::get,
                        Duration.ofNanos(1));
        var oldOwner = claimOwnerWithDescriptor(store, "stale-old", 1, "tcp://127.0.0.1:6200");
        String key = ZLinkAuthorityKeyCodec.actor("stale-reclaim");
        assertInstanceOf(
                ZLinkObjectReserved.class,
                store.reserve(
                                actorRequest(key, oldOwner.descriptor(), oldOwner.token(), 1),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        String oldReservationId = pendingReservationId(store, key);
        assertCreationRequest(store, oldReservationId, true);

        store.releaseOwnerLease(oldOwner.token()).toCompletableFuture().get();
        var next = claimOwnerWithDescriptor(store, "stale-next", 2, "tcp://127.0.0.1:6201");
        assertInstanceOf(
                ZLinkObjectReserved.class,
                store.reserve(actorRequest(key, next.descriptor(), next.token(), 2), () -> false)
                        .toCompletableFuture()
                        .get());
        assertCreationRequest(store, oldReservationId, false);
        assertCreationRequest(store, pendingReservationId(store, key), true);
    }

    @Test
    void ownerRemovalDeletesTheCreationRequestRecord() throws Exception {
        var store = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var owner = claimOwnerWithDescriptor(store, "removal-owner", 1, "tcp://127.0.0.1:6202");
        String key = ZLinkAuthorityKeyCodec.actor("owner-removal");
        assertInstanceOf(
                ZLinkObjectReserved.class,
                store.reserve(actorRequest(key, owner.descriptor(), owner.token(), 1), () -> false)
                        .toCompletableFuture()
                        .get());
        String reservationId = pendingReservationId(store, key);
        assertCreationRequest(store, reservationId, true);

        assertEquals(1L, store.removeAllByOwner(owner.token()).toCompletableFuture().get());
        assertCreationRequest(store, reservationId, false);
    }

    private record ClaimedOwner(
            ZLinkLocationOwnerToken token, ZLinkMeshNodeDescriptor descriptor) {}

    private static ClaimedOwner claimOwnerWithDescriptor(
            ZLinkInMemoryLocationStore store, String ownerId, int ridByte, String endpoint)
            throws Exception {
        var token =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease(ownerId, Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptor =
                meshNodeDescriptor(
                        token,
                        RoutingId.from(new byte[] {(byte) ridByte}),
                        7 + ridByte,
                        1,
                        endpoint,
                        ownerId + "-entry");
        store.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        return new ClaimedOwner(token, descriptor);
    }

    private static String pendingReservationId(ZLinkLocationRepository store, String key)
            throws Exception {
        return assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        store.read(key, () -> false).toCompletableFuture().get())
                .pendingCreation()
                .orElseThrow()
                .reservationId();
    }

    private static void assertCreationRequest(
            ZLinkLocationRepository store, String reservationId, boolean present) throws Exception {
        assertEquals(
                present,
                store.readCreationRequest(reservationId, () -> false)
                        .toCompletableFuture()
                        .get()
                        .isPresent());
    }

    private static ZLinkObjectReservationRequest actorRequest(
            String key,
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkLocationOwnerToken owner,
            long generation) {
        return new ZLinkObjectReservationRequest(
                ZLinkPlacementObjectKind.ACTOR,
                key,
                "player",
                new byte[32],
                new ZLinkMeshNodeDescriptorKey(descriptor.meshName(), descriptor.rid()),
                descriptor.lifecycleGeneration(),
                owner,
                actorPayload(key, owner, descriptor.rid(), CREATING, generation),
                ZLinkPlacementCapacityBundle.actor(1));
    }

    private static RuntimeException assertUnavailable(
            java.util.function.Supplier<? extends java.util.concurrent.CompletionStage<?>>
                    operation) {
        var failure =
                assertThrows(
                        RuntimeException.class, () -> operation.get().toCompletableFuture().join());
        while (failure instanceof java.util.concurrent.CompletionException
                && failure.getCause() != null) failure = (RuntimeException) failure.getCause();
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                assertInstanceOf(
                                systems.zlink.framework.errors.ZLinkFrameworkException.class,
                                failure)
                        .kind());
        return failure;
    }

    @Test
    void releasedOwnerLeaseAllowsNewClaimWithNewLifecycle() throws Exception {
        ZLinkInMemoryLocationStore store =
                new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var ownerA =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("owner-a", Duration.ofSeconds(30))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        store.updateMeshNode(
                        meshNodeDescriptor(ownerA, 1, "tcp://127.0.0.1:6000"),
                        ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        assertEquals(
                ZLinkOwnerLeaseReleaseResult.RELEASED,
                store.releaseOwnerLease(ownerA).toCompletableFuture().get());
        var ownerB =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                store.claimOwnerLease("owner-b", Duration.ofSeconds(30))
                                        .toCompletableFuture()
                                        .get())
                        .token();

        var replacement =
                store.updateMeshNode(
                                meshNodeDescriptor(
                                        ownerB,
                                        NODE_A,
                                        8,
                                        1,
                                        "tcp://127.0.0.1:6000",
                                        "mesh-entry-00000000-0000-4000-8000-000000000001"),
                                ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get();

        assertEquals(ZLinkLocationWriteStatus.STORED, replacement.status());
        assertEquals(8, replacement.generation());
    }

    private static ZLinkObjectReservation reserveActor(
            ZLinkInMemoryAuthorityStore store, String key, ZLinkLocationOwnerToken owner)
            throws Exception {
        return assertInstanceOf(
                        ZLinkObjectReserved.class,
                        store.reserve(reservationRequest(key, owner), () -> false)
                                .toCompletableFuture()
                                .get())
                .reservation();
    }

    private static ZLinkObjectReservationRequest reservationRequest(
            String key, ZLinkLocationOwnerToken owner) {
        return new ZLinkObjectReservationRequest(
                ZLinkPlacementObjectKind.ACTOR,
                key,
                "player",
                new byte[32],
                new ZLinkMeshNodeDescriptorKey("mesh", NODE_A),
                7,
                owner,
                actorPayload(key, owner, NODE_A, CREATING, 1),
                ZLinkPlacementCapacityBundle.actor(1));
    }

    private static ZLinkCreationOperationTerminal terminal(
            ZLinkCreationOperationIdentity operation,
            ZLinkObjectReservation reservation,
            ZLinkCreationTerminalState state,
            byte[] envelope)
            throws Exception {
        return new ZLinkCreationOperationTerminal(
                operation, reservation, state, envelope, NOW.plus(Duration.ofMinutes(5)));
    }

    private static ZLinkInMemoryAuthorityStore newAuthorityStore() {
        return new ZLinkInMemoryAuthorityStore(
                Clock.fixed(NOW, ZoneOffset.UTC),
                ignored -> true,
                (descriptor, generation, owner) ->
                        meshNodeDescriptor(owner, 1, "tcp://127.0.0.1:7000"));
    }

    private static ZLinkAuthoritySnapshot createActive(
            ZLinkInMemoryAuthorityStore store, String key, ZLinkLocationOwnerToken owner)
            throws Exception {
        var reserved =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                store.reserve(
                                                new ZLinkObjectReservationRequest(
                                                        ZLinkPlacementObjectKind.ACTOR,
                                                        key,
                                                        "player",
                                                        new byte[32],
                                                        new ZLinkMeshNodeDescriptorKey(
                                                                "mesh", NODE_A),
                                                        7,
                                                        owner,
                                                        actorPayload(
                                                                key, owner, NODE_A, CREATING, 1),
                                                        ZLinkPlacementCapacityBundle.actor(1)),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                store.commit(reserved, actorPayload(key, owner, NODE_A, READY, 1), () -> false)
                        .toCompletableFuture()
                        .get());
        return assertInstanceOf(
                ZLinkAuthoritySnapshot.class,
                store.read(key, () -> false).toCompletableFuture().get());
    }

    private static byte[] actorPayload(
            String key,
            ZLinkLocationOwnerToken owner,
            RoutingId node,
            ZLinkActorAuthorityPayloadCodec.State state,
            long spotGeneration) {
        return new ZLinkActorAuthorityPayloadCodec()
                .encode(
                        state,
                        "player",
                        ZLinkAuthorityKeyCodec.actorId(key),
                        "entry",
                        spotGeneration,
                        systems.zlink.framework.spots.ZLinkSpotKind.ENTRY.value(),
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        "mesh",
                        node,
                        1);
    }

    private static ZLinkMeshNodeDescriptor onlyMeshNode(ZLinkInMemoryLocationStore store)
            throws Exception {
        return store.listMeshNodes("mesh", ZLinkPageRequest.firstPage())
                .toCompletableFuture()
                .get()
                .items()
                .getFirst();
    }

    private static ZLinkFanoutPublisherDescriptor fanoutPublisher(
            ZLinkLocationOwnerToken owner,
            long lifecycleGeneration,
            long revision,
            String endpoint) {
        return new ZLinkFanoutPublisherDescriptor(
                "events",
                NODE_A,
                lifecycleGeneration,
                revision,
                endpoint,
                systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState.SERVING,
                "security",
                owner.ownerId(),
                owner.leaseGeneration(),
                NOW);
    }

    private static ZLinkMeshNodeDescriptor meshNodeDescriptor(
            ZLinkLocationOwnerToken owner, long revision, String endpoint) {
        return meshNodeDescriptor(
                owner,
                NODE_A,
                7,
                revision,
                endpoint,
                "mesh-entry-00000000-0000-4000-8000-000000000001");
    }

    private static ZLinkMeshNodeDescriptor meshNodeDescriptor(
            ZLinkLocationOwnerToken owner,
            RoutingId rid,
            long lifecycleGeneration,
            long revision,
            String endpoint,
            String entrySpotId) {
        return meshNodeDescriptor(
                owner,
                rid,
                lifecycleGeneration,
                revision,
                endpoint,
                entrySpotId,
                ZLinkObjectMaintenancePolicyKind.SNAPSHOT);
    }

    private static ZLinkMeshNodeDescriptor meshNodeDescriptor(
            ZLinkLocationOwnerToken owner,
            RoutingId rid,
            long lifecycleGeneration,
            long revision,
            String endpoint,
            String entrySpotId,
            ZLinkObjectMaintenancePolicyKind policy) {
        return new ZLinkMeshNodeDescriptor(
                "mesh",
                rid,
                lifecycleGeneration,
                revision,
                endpoint,
                Map.of("game", 100),
                1,
                List.of(
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.ACTOR,
                                "player",
                                policy,
                                policy == ZLinkObjectMaintenancePolicyKind.SNAPSHOT,
                                0)),
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.of(entrySpotId),
                100,
                actorCapacity(0, 0, 8),
                new ZLinkActivationConcurrency(0, 128),
                Optional.empty(),
                systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState.SERVING,
                "security",
                owner.ownerId(),
                owner.leaseGeneration(),
                NOW);
    }

    private static ZLinkPlacementCapacity actorCapacity(int active, int reserved, int limit) {
        return new ZLinkPlacementCapacity(
                new ZLinkCapacityUsage(active, reserved, limit),
                new ZLinkCapacityUsage(0, 0, 0),
                List.of());
    }
}
