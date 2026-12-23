package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;

class ZLinkProviderDescriptorRepositoryTest {
    @Test
    void leaseRenewalDuringDescriptorCommitDoesNotRejectPublication() throws Exception {
        var backing = new ZLinkInMemoryProviderLocationStore();
        var owners = new ZLinkProviderOwnerLeaseRepository(backing);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                owners.claim("renew-during-publish", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var leaseKey = ZLinkOwnerLeaseRecordCodec.key(owner.ownerId());
        var interleaving =
                new ZLinkLocationStore() {
                    @Override
                    public CompletionStage<ZLinkStoreReadResult> read(
                            ZLinkStoreKey key,
                            systems.zlink.framework.locationprovider.ZLinkStoreCancellation
                                    cancellation) {
                        return backing.read(key, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkStoreWriteResult> write(
                            ZLinkStoreWriteRequest request,
                            systems.zlink.framework.locationprovider.ZLinkStoreCancellation
                                    cancellation) {
                        if (request.conditions().stream()
                                .anyMatch(
                                        condition ->
                                                condition
                                                                        instanceof
                                                                        ZLinkStoreVersionCondition
                                                                                version
                                                                && version.key().equals(leaseKey)
                                                        || condition
                                                                        instanceof
                                                                        ZLinkStoreValueCondition
                                                                                value
                                                                && value.key().equals(leaseKey))) {
                            return owners.renew(owner, Duration.ofMinutes(1))
                                    .thenCompose(ignored -> backing.write(request, cancellation));
                        }
                        return backing.write(request, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkStoreScanResult> scan(
                            ZLinkStoreScanRequest request,
                            systems.zlink.framework.locationprovider.ZLinkStoreCancellation
                                    cancellation) {
                        return backing.scan(request, cancellation);
                    }
                };
        var descriptors = new ZLinkProviderDescriptorRepository(interleaving);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(descriptor(owner, 1), ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
    }

    @Test
    void newClaimTakesOverDescriptorWhoseOwnerLeaseExpired() throws Exception {
        var clock = new MutableClock(Instant.parse("2026-09-20T00:00:00Z"));
        var provider = new ZLinkInMemoryProviderLocationStore(clock);
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        // Time does not pass for the wait of a fixed RID claim, so an ordinary claim must not wait.
        var descriptors =
                new ZLinkProviderDescriptorRepository(
                        provider, new ZLinkOwnerLeaseWaitTracker(() -> 0, Duration.ofNanos(1)));
        var expiredOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                owners.claim("expired-descriptor-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(
                                descriptor(expiredOwner, 1), ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());

        clock.advance(Duration.ofMinutes(1));
        assertInstanceOf(
                ZLinkOwnerLeaseMissing.class,
                owners.read(expiredOwner.ownerId()).toCompletableFuture().get());
        var successor =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                owners.claim("successor-descriptor-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();

        assertEquals(
                1,
                Long.compareUnsigned(successor.leaseGeneration(), expiredOwner.leaseGeneration()));
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(
                                descriptor(successor, 1), ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        assertEquals(
                successor.ownerId(),
                descriptors
                        .listMeshNodes("game", ZLinkPageRequest.firstPage())
                        .toCompletableFuture()
                        .get()
                        .items()
                        .getFirst()
                        .ownerId());
    }

    @RepeatedTest(100)
    void fixedRidClaimWaitsThreeMarginsAfterFirstInvalidLeaseRead() throws Exception {
        var wallClock = new MutableClock(Instant.parse("2026-09-20T00:00:00Z"));
        var monotonicNanos = new AtomicLong();
        var provider = new ZLinkInMemoryProviderLocationStore(wallClock);
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var wait = new ZLinkOwnerLeaseWaitTracker(monotonicNanos::get, Duration.ofNanos(1));
        var descriptors = new ZLinkProviderDescriptorRepository(provider, wait);
        var expiredOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                owners.claim("fixed-rid-expired-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var initialWait =
                assertThrows(
                        ExecutionException.class,
                        () ->
                                descriptors
                                        .updateMeshNode(
                                                descriptor(expiredOwner, 1),
                                                systems.zlink.framework.runtime.internal.locations
                                                        .ZLinkDescriptorWriteIntent.FixedRidNewClaim
                                                        .FIXED_RID_NEW_CLAIM)
                                        .toCompletableFuture()
                                        .get());
        assertEquals(
                "MeshNode fixed RID claim is within its release wait",
                initialWait.getCause().getMessage());
        monotonicNanos.addAndGet(3);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(
                                descriptor(expiredOwner, 1),
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkDescriptorWriteIntent.FixedRidNewClaim
                                        .FIXED_RID_NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        wallClock.advance(Duration.ofMinutes(1));
        var successor =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                owners.claim("fixed-rid-successor", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var replacement = descriptor(successor, 1);

        var waiting =
                assertThrows(
                        ExecutionException.class,
                        () ->
                                descriptors
                                        .updateMeshNode(
                                                replacement,
                                                ZLinkDescriptorWriteIntent.FixedRidNewClaim
                                                        .FIXED_RID_NEW_CLAIM)
                                        .toCompletableFuture()
                                        .get());
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                assertInstanceOf(
                                systems.zlink.framework.errors.ZLinkFrameworkException.class,
                                waiting.getCause())
                        .kind());
        var retained =
                descriptors
                        .listMeshNodes("game", ZLinkPageRequest.firstPage())
                        .toCompletableFuture()
                        .get()
                        .items()
                        .getFirst();
        assertEquals(expiredOwner.ownerId(), retained.ownerId());

        monotonicNanos.addAndGet(3);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(replacement, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
    }

    @Test
    void takeoverReplacesDescriptorWhoseOwnerLeaseExpired() throws Exception {
        var wallClock = new MutableClock(Instant.parse("2026-09-20T00:00:00Z"));
        var provider = new ZLinkInMemoryProviderLocationStore(wallClock);
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var expiredOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                owners.claim("takeover-expired-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(
                                descriptor(expiredOwner, 1), ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        wallClock.advance(Duration.ofMinutes(1));
        var successor =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                owners.claim("takeover-successor", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();

        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(descriptor(successor, 1), ZLinkLocationWriteIntent.TAKEOVER)
                        .toCompletableFuture()
                        .get()
                        .status());
        assertEquals(
                successor.ownerId(),
                descriptors
                        .listMeshNodes("game", ZLinkPageRequest.firstPage())
                        .toCompletableFuture()
                        .get()
                        .items()
                        .getFirst()
                        .ownerId());
    }

    @Test
    void newClaimRejectsDescriptorWhoseOwnerLeaseIsLive() throws Exception {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var liveOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                owners.claim("live-descriptor-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(
                                descriptor(liveOwner, 1), ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        var contender =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                owners.claim("contending-descriptor-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();

        assertEquals(
                ZLinkLocationWriteStatus.REJECTED_CONFLICT,
                descriptors
                        .updateMeshNode(
                                descriptor(contender, 1), ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
    }

    // Location runtime §10: a MeshNode write whose result was lost is sent again with a new
    // write time; both intents confirm the stored row without another mutation.
    @ParameterizedTest
    @EnumSource(
            value = ZLinkLocationWriteIntent.class,
            names = {"NEW_CLAIM", "RENEW"})
    void repeatedMeshNodeWriteAfterLostResponseIsConfirmed(ZLinkLocationWriteIntent intent)
            throws Exception {
        var clock = new MutableClock(Instant.parse("2026-09-20T00:00:00Z"));
        var provider = new CountingStore(clock);
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                owners.claim("claim-retry-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var other =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                owners.claim("claim-retry-other", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var first = descriptor(owner, 1);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(first, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());

        int writesBeforeRetry = provider.writes;
        var retry =
                descriptors
                        .updateMeshNode(
                                writtenAt(first, Instant.parse("2026-07-29T00:00:05Z")), intent)
                        .toCompletableFuture()
                        .get();
        assertEquals(ZLinkLocationWriteStatus.STORED, retry.status());
        assertEquals(writesBeforeRetry, provider.writes);
        assertEquals(
                first,
                descriptors
                        .listMeshNodes("game", ZLinkPageRequest.firstPage())
                        .toCompletableFuture()
                        .get()
                        .items()
                        .getFirst());

        assertEquals(
                intent.isNewClaim()
                        ? ZLinkLocationWriteStatus.REJECTED_CONFLICT
                        : ZLinkLocationWriteStatus.IGNORED_STALE,
                descriptors
                        .updateMeshNode(descriptor(other, 1), intent)
                        .toCompletableFuture()
                        .get()
                        .status());
        assertEquals(
                intent.isNewClaim()
                        ? ZLinkLocationWriteStatus.REJECTED_CONFLICT
                        : ZLinkLocationWriteStatus.IGNORED_STALE,
                descriptors
                        .updateMeshNode(
                                descriptor(
                                        owner,
                                        1,
                                        "tcp://127.0.0.1:7999",
                                        Map.of(),
                                        ZLinkMeshNodeObjectRole.SERVER,
                                        "security-a"),
                                intent)
                        .toCompletableFuture()
                        .get()
                        .status());
        assertEquals(
                ZLinkLocationWriteStatus.REJECTED_CONFLICT,
                descriptors
                        .updateMeshNode(descriptor(owner, 2), ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        clock.advance(Duration.ofMinutes(1));
        assertEquals(
                ZLinkLocationWriteStatus.IGNORED_STALE,
                descriptors
                        .updateMeshNode(
                                writtenAt(first, Instant.parse("2026-07-29T00:00:05Z")), intent)
                        .toCompletableFuture()
                        .get()
                        .status());
    }

    @Test
    void meshDescriptorUsesOwnerValueFenceAndOpaqueSnapshot() throws Exception {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                owners.claim("owner-a", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();

        var first = descriptor(owner, 1);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(first, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        assertEquals(
                first.rid(),
                descriptors
                        .listMeshNodes("game", ZLinkPageRequest.firstPage())
                        .toCompletableFuture()
                        .get()
                        .items()
                        .getFirst()
                        .rid());

        var renewed = descriptor(owner, 2);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(renewed, ZLinkLocationWriteIntent.RENEW)
                        .toCompletableFuture()
                        .get()
                        .status());

        owners.release(owner).toCompletableFuture().get();
        assertEquals(
                ZLinkLocationWriteStatus.IGNORED_STALE,
                descriptors
                        .updateMeshNode(descriptor(owner, 3), ZLinkLocationWriteIntent.RENEW)
                        .toCompletableFuture()
                        .get()
                        .status());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .removeMeshNode(new ZLinkMeshNodeDescriptorKey("game", first.rid()), owner)
                        .toCompletableFuture()
                        .get());
    }

    @Test
    void sameLifecycleRenewRejectsImmutableTopologyChanges() throws Exception {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                owners.claim("owner-a", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();

        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(descriptor(owner, 1), ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());

        for (ZLinkMeshNodeDescriptor changed :
                List.of(
                        descriptor(
                                owner,
                                2,
                                "tcp://127.0.0.1:7001",
                                Map.of(),
                                ZLinkMeshNodeObjectRole.SERVER,
                                "security-a"),
                        descriptor(
                                owner,
                                2,
                                "tcp://127.0.0.1:7000",
                                Map.of("events", 1),
                                ZLinkMeshNodeObjectRole.SERVER,
                                "security-a"),
                        descriptor(
                                owner,
                                2,
                                "tcp://127.0.0.1:7000",
                                Map.of(),
                                ZLinkMeshNodeObjectRole.CLIENT,
                                "security-a"),
                        descriptor(
                                owner,
                                2,
                                "tcp://127.0.0.1:7000",
                                Map.of(),
                                ZLinkMeshNodeObjectRole.SERVER,
                                "security-b"))) {
            assertEquals(
                    ZLinkLocationWriteStatus.IGNORED_STALE,
                    descriptors
                            .updateMeshNode(changed, ZLinkLocationWriteIntent.RENEW)
                            .toCompletableFuture()
                            .get()
                            .status());
        }
    }

    @Test
    void fullRangeU64LifecycleGenerationRoundTripsThroughStore() throws Exception {
        // dotnet issues lifecycleGeneration as a random full-range
        // unsigned 64-bit token (spec 13 section 7.1); values with bit 63
        // set must survive the decimal-string JSON encoding and the
        // signed-long parse on read (live failure:
        // "For input string: \"18282048283864059584\"").
        long lifecycleGeneration = Long.parseUnsignedLong("18282048283864059584");
        var provider = new ZLinkInMemoryProviderLocationStore();
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                owners.claim("owner-a", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();

        var published =
                new ZLinkMeshNodeDescriptor(
                        "game",
                        RoutingId.from("node-a"),
                        lifecycleGeneration,
                        1,
                        "tcp://127.0.0.1:7000",
                        Map.of(),
                        1,
                        List.of(),
                        ZLinkMeshNodeObjectRole.SERVER,
                        Optional.of("node-a-entry-00000000-0000-4000-8000-000000000001"),
                        100,
                        new ZLinkPlacementCapacity(
                                new ZLinkCapacityUsage(0, 0, 100),
                                new ZLinkCapacityUsage(0, 0, 100),
                                List.of()),
                        new ZLinkActivationConcurrency(0, 64),
                        Optional.empty(),
                        ZLinkFrameworkRuntimeState.SERVING,
                        "security-a",
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        Instant.parse("2026-07-29T00:00:00Z"));
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(published, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());

        var listed =
                descriptors
                        .listMeshNodes("game", ZLinkPageRequest.firstPage())
                        .toCompletableFuture()
                        .get()
                        .items()
                        .getFirst();
        assertEquals(lifecycleGeneration, listed.lifecycleGeneration());
        assertEquals("18282048283864059584", Long.toUnsignedString(listed.lifecycleGeneration()));

        var read =
                descriptors
                        .readMeshNode(
                                new ZLinkMeshNodeDescriptorKey("game", published.rid()),
                                new java.util.ArrayList<>(),
                                () -> false)
                        .toCompletableFuture()
                        .get()
                        .orElseThrow();
        assertEquals(lifecycleGeneration, read.lifecycleGeneration());
    }

    private static ZLinkMeshNodeDescriptor descriptor(
            ZLinkLocationOwnerToken owner, long revision) {
        return descriptor(
                owner,
                revision,
                "tcp://127.0.0.1:7000",
                Map.of(),
                ZLinkMeshNodeObjectRole.SERVER,
                "security-a");
    }

    private static ZLinkMeshNodeDescriptor descriptor(
            ZLinkLocationOwnerToken owner,
            long revision,
            String endpoint,
            Map<String, Integer> channels,
            ZLinkMeshNodeObjectRole role,
            String securityIdentity) {
        return new ZLinkMeshNodeDescriptor(
                "game",
                RoutingId.from("node-a"),
                1,
                revision,
                endpoint,
                channels,
                1,
                List.of(),
                role,
                role == ZLinkMeshNodeObjectRole.SERVER
                        ? Optional.of("node-a-entry-00000000-0000-4000-8000-000000000001")
                        : Optional.empty(),
                100,
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, 100),
                        new ZLinkCapacityUsage(0, 0, 100),
                        List.of()),
                new ZLinkActivationConcurrency(0, 64),
                Optional.empty(),
                ZLinkFrameworkRuntimeState.SERVING,
                securityIdentity,
                owner.ownerId(),
                owner.leaseGeneration(),
                Instant.parse("2026-07-29T00:00:00Z"));
    }

    private static ZLinkMeshNodeDescriptor writtenAt(ZLinkMeshNodeDescriptor d, Instant at) {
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
                d.entrySpotId(),
                d.placementWeight(),
                d.capacity(),
                d.activationConcurrency(),
                d.maintenanceWave(),
                d.state(),
                d.securityIdentity(),
                d.ownerId(),
                d.leaseGeneration(),
                at);
    }

    private static final class CountingStore implements ZLinkLocationStore {
        private final ZLinkLocationStore backing;
        private int writes;

        private CountingStore(Clock clock) {
            backing = new ZLinkInMemoryProviderLocationStore(clock);
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return backing.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            writes++;
            return backing.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return backing.scan(request, cancellation);
        }
    }

    private static final class MutableClock extends Clock {
        private Instant now;

        private MutableClock(Instant now) {
            this.now = now;
        }

        private void advance(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }

    @RepeatedTest(100)
    void validLeaseCleanupDoesNotRemoveAnotherTokenObservation() {
        var monotonicNanos = new AtomicLong();
        var waitTracker = new ZLinkOwnerLeaseWaitTracker(monotonicNanos::get, Duration.ofNanos(1));
        var firstOwner = new ZLinkLocationOwnerToken("wait-owner-first", 1);
        var nextOwner = new ZLinkLocationOwnerToken("wait-owner-next", 2);
        String waitKey = ZLinkOwnerLeaseWaitTracker.descriptorRecordKey("valid-cleanup-race");

        assertTrue(waitTracker.shouldWait(waitKey, firstOwner, true));
        monotonicNanos.set(1);
        assertTrue(waitTracker.shouldWait(waitKey, nextOwner, true));
        assertFalse(waitTracker.shouldWait(waitKey, firstOwner, false));

        monotonicNanos.set(4);
        assertFalse(waitTracker.shouldWait(waitKey, nextOwner, true));
    }

    @RepeatedTest(100)
    void missingReadCleanupOnlyRemovesTheObservationSeenBeforeTheRequest() {
        var monotonicNanos = new AtomicLong();
        var waitTracker = new ZLinkOwnerLeaseWaitTracker(monotonicNanos::get, Duration.ofNanos(1));
        var firstOwner = new ZLinkLocationOwnerToken("missing-owner-first", 1);
        var nextOwner = new ZLinkLocationOwnerToken("missing-owner-next", 2);
        String waitKey = ZLinkOwnerLeaseWaitTracker.descriptorRecordKey("missing-read-race");

        assertTrue(waitTracker.shouldWait(waitKey, firstOwner, true));
        var requestObservation = waitTracker.snapshot(waitKey);
        monotonicNanos.set(1);
        assertTrue(waitTracker.shouldWait(waitKey, nextOwner, true));
        waitTracker.clearIfUnchanged(waitKey, requestObservation);

        monotonicNanos.set(4);
        assertFalse(waitTracker.shouldWait(waitKey, nextOwner, true));
    }

    @RepeatedTest(100)
    void missingReadCleanupPreservesAReplacementObservationForTheSameToken() {
        var monotonicNanos = new AtomicLong();
        var waitTracker = new ZLinkOwnerLeaseWaitTracker(monotonicNanos::get, Duration.ofNanos(1));
        var owner = new ZLinkLocationOwnerToken("same-token-observation", 1);
        String waitKey = ZLinkOwnerLeaseWaitTracker.descriptorRecordKey("same-token-missing-race");

        assertTrue(waitTracker.shouldWait(waitKey, owner, true));
        var requestObservation = waitTracker.snapshot(waitKey);
        assertFalse(waitTracker.shouldWait(waitKey, owner, false));
        assertTrue(waitTracker.shouldWait(waitKey, owner, true));
        waitTracker.clearIfUnchanged(waitKey, requestObservation);

        monotonicNanos.set(3);
        assertFalse(waitTracker.shouldWait(waitKey, owner, true));
    }
}
