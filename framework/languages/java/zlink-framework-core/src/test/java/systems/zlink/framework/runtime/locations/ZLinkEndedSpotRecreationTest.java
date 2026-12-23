package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAggregateCommitTestFixture.withPreparedAttempt;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.spots.ZLinkSpotKind;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicLong;

final class ZLinkEndedSpotRecreationTest {
    @ParameterizedTest
    @CsvSource({
        "memory,revision", "provider,revision",
        "memory,actor-generation", "provider,actor-generation",
        "memory,actor-state", "provider,actor-state",
        "memory,actor-owner", "provider,actor-owner",
        "memory,missing", "provider,missing",
        "memory,spot-generation", "provider,spot-generation",
        "memory,prepared", "provider,prepared",
        "memory,actor-prepared", "provider,actor-prepared",
        "memory,many-conflicts", "provider,many-conflicts",
        "memory,not-ready", "provider,not-ready",
        "memory,expired", "provider,expired",
        "memory,lease-generation", "provider,lease-generation",
        "memory,deadline", "provider,deadline",
        "memory,cancelled-read", "provider,cancelled-read",
        "memory,cancelled-write", "provider,cancelled-write",
        "memory,exhausted", "provider,exhausted",
        "memory,store-error", "provider,store-error"
    })
    void lifecycleRebuildsOnlyWhileJoinRemainsEligible(String backend, String condition) {
        var fixture =
                fixture(
                        backend,
                        ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY);
        var actor = member(fixture, "conflict-actor", false);
        var spot = read(fixture, fixture.key);
        byte[] localSpot =
                new ZLinkServiceAuthorityPayloadCodec()
                        .encodeUser(
                                ZLinkServiceAuthorityPayloadCodec.State.READY,
                                "room",
                                "ended-spot",
                                fixture.oldOwner.ownerId(),
                                fixture.oldOwner.leaseGeneration(),
                                "mesh",
                                fixture.newDescriptor.rid(),
                                1);
        assertInstanceOf(
                ZLinkAuthorityStored.class,
                fixture.store
                        .compareExchange(
                                fixture.key,
                                new ZLinkAuthorityExpectFound(spot.storeVersion()),
                                new ZLinkAuthorityPut(localSpot),
                                () -> false)
                        .toCompletableFuture()
                        .join());
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        var expired = new java.util.concurrent.atomic.AtomicBoolean();
        ZLinkLocationRepository injected =
                (ZLinkLocationRepository)
                        java.lang.reflect.Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (condition.equals("cancelled-read")
                                            && method.getName().equals("read")) {
                                        expired.set(true);
                                        throw new java.util.concurrent.CancellationException(
                                                "provider read observed deadline");
                                    }

                                    if (method.getName().equals("compareExchange")
                                            && attempts.getAndIncrement()
                                                    < (condition.equals("many-conflicts")
                                                            ? 65
                                                            : 1)) {
                                        var current = read(fixture, actor.authorityKey());
                                        if (condition.equals("cancelled-write")) {
                                            expired.set(true);
                                            return java.util.concurrent.CompletableFuture
                                                    .failedFuture(
                                                            new java.util.concurrent
                                                                    .CancellationException(
                                                                    "provider write observed deadline"));
                                        }

                                        if (condition.equals("exhausted"))
                                            return java.util.concurrent.CompletableFuture
                                                    .completedFuture(
                                                            new ZLinkAuthorityGenerationExhausted());
                                        if (condition.equals("store-error"))
                                            return java.util.concurrent.CompletableFuture
                                                    .failedFuture(
                                                            new IllegalStateException(
                                                                    "store internal error"));
                                        if (condition.equals("deadline")) expired.set(true);
                                        else if (condition.equals("actor-owner"))
                                            fixture.store
                                                    .releaseOwnerLease(fixture.newOwner)
                                                    .toCompletableFuture()
                                                    .join();
                                        else if (condition.equals("actor-prepared")) {
                                            assertInstanceOf(
                                                    ZLinkAggregatePrepared.class,
                                                    fixture.store
                                                            .prepareAggregate(
                                                                    new ZLinkAggregatePrepareRequest(
                                                                            new java.util.UUID(
                                                                                    0, 42),
                                                                            1,
                                                                            List.of(
                                                                                    new ZLinkAggregateParticipant(
                                                                                            actor
                                                                                                    .authorityKey(),
                                                                                            current
                                                                                                    .objectGeneration(),
                                                                                            current
                                                                                                    .authorityOwnerGeneration(),
                                                                                            current
                                                                                                    .storeVersion(),
                                                                                            ZLinkAuthorityGenerationTransition
                                                                                                    .PRESERVE,
                                                                                            current
                                                                                                    .payload(),
                                                                                            new byte
                                                                                                    [] {
                                                                                                '[',
                                                                                                ']'
                                                                                            })),
                                                                            new ZLinkMeshNodeDescriptorKey(
                                                                                    "mesh",
                                                                                    fixture
                                                                                            .newDescriptor
                                                                                            .rid()),
                                                                            1,
                                                                            ZLinkPlacementCapacityBundle
                                                                                    .actor(0),
                                                                            fixture.newOwner),
                                                                    () -> false)
                                                            .toCompletableFuture()
                                                            .join());
                                        } else if (condition.startsWith("actor-")) {
                                            byte[] payload =
                                                    condition.equals("actor-state")
                                                            ? new ZLinkActorAuthorityPayloadCodec()
                                                                    .encode(
                                                                            ZLinkActorAuthorityPayloadCodec
                                                                                    .State.CREATING,
                                                                            "player",
                                                                            "conflict-actor",
                                                                            "entry",
                                                                            1,
                                                                            1,
                                                                            fixture.newOwner
                                                                                    .ownerId(),
                                                                            fixture.newOwner
                                                                                    .leaseGeneration(),
                                                                            "mesh",
                                                                            fixture.newDescriptor
                                                                                    .rid(),
                                                                            1)
                                                            : current.payload();
                                            assertInstanceOf(
                                                    ZLinkAuthorityStored.class,
                                                    fixture.store
                                                            .compareExchange(
                                                                    actor.authorityKey(),
                                                                    new ZLinkAuthorityExpectFound(
                                                                            current.storeVersion()),
                                                                    condition.equals(
                                                                                    "actor-generation")
                                                                            ? ZLinkAuthorityMutation
                                                                                    .reincarnate(
                                                                                            payload)
                                                                            : new ZLinkAuthorityPut(
                                                                                    payload),
                                                                    () -> false)
                                                            .toCompletableFuture()
                                                            .join());
                                        } else {
                                            var target = read(fixture, fixture.key);
                                            if (condition.equals("expired")
                                                    || condition.equals("lease-generation")) {
                                                fixture.store
                                                        .releaseOwnerLease(fixture.oldOwner)
                                                        .toCompletableFuture()
                                                        .join();
                                                if (condition.equals("lease-generation"))
                                                    fixture.store
                                                            .claimOwnerLease(
                                                                    fixture.oldOwner.ownerId(),
                                                                    Duration.ofMinutes(5))
                                                            .toCompletableFuture()
                                                            .join();
                                            } else {
                                                if (condition.equals("prepared")) {
                                                    assertInstanceOf(
                                                            ZLinkAggregatePrepared.class,
                                                            fixture.store
                                                                    .prepareAggregate(
                                                                            new ZLinkAggregatePrepareRequest(
                                                                                    new java.util
                                                                                            .UUID(
                                                                                            0, 41),
                                                                                    1,
                                                                                    List.of(
                                                                                            new ZLinkAggregateParticipant(
                                                                                                    fixture.key,
                                                                                                    target
                                                                                                            .objectGeneration(),
                                                                                                    target
                                                                                                            .authorityOwnerGeneration(),
                                                                                                    target
                                                                                                            .storeVersion(),
                                                                                                    ZLinkAuthorityGenerationTransition
                                                                                                            .PRESERVE,
                                                                                                    target
                                                                                                            .payload(),
                                                                                                    new byte
                                                                                                            [] {
                                                                                                        '[',
                                                                                                        ']'
                                                                                                    })),
                                                                                    new ZLinkMeshNodeDescriptorKey(
                                                                                            "mesh",
                                                                                            fixture
                                                                                                    .newDescriptor
                                                                                                    .rid()),
                                                                                    1,
                                                                                    ZLinkPlacementCapacityBundle
                                                                                            .actor(
                                                                                                    0),
                                                                                    fixture.newOwner),
                                                                            () -> false)
                                                                    .toCompletableFuture()
                                                                    .join());
                                                } else {
                                                    var mutation =
                                                            condition.equals("missing")
                                                                    ? new ZLinkAuthorityDelete()
                                                                    : condition.equals(
                                                                                    "spot-generation")
                                                                            ? ZLinkAuthorityMutation
                                                                                    .reincarnate(
                                                                                            localSpot)
                                                                            : new ZLinkAuthorityPut(
                                                                                    condition
                                                                                                    .equals(
                                                                                                            "not-ready")
                                                                                            ? new ZLinkServiceAuthorityPayloadCodec()
                                                                                                    .encodeUser(
                                                                                                            ZLinkServiceAuthorityPayloadCodec
                                                                                                                    .State
                                                                                                                    .CLOSING,
                                                                                                            "room",
                                                                                                            "ended-spot",
                                                                                                            fixture
                                                                                                                    .oldOwner
                                                                                                                    .ownerId(),
                                                                                                            fixture
                                                                                                                    .oldOwner
                                                                                                                    .leaseGeneration(),
                                                                                                            "mesh",
                                                                                                            fixture
                                                                                                                    .newDescriptor
                                                                                                                    .rid(),
                                                                                                            1)
                                                                                            : localSpot);
                                                    assertFalse(
                                                            fixture.store
                                                                            .compareExchange(
                                                                                    fixture.key,
                                                                                    new ZLinkAuthorityExpectFound(
                                                                                            target
                                                                                                    .storeVersion()),
                                                                                    mutation,
                                                                                    () -> false)
                                                                            .toCompletableFuture()
                                                                            .join()
                                                                    instanceof
                                                                    ZLinkAuthorityConflict);
                                                }
                                            }
                                        }
                                        return java.util.concurrent.CompletableFuture
                                                .completedFuture(
                                                        new ZLinkAuthorityConflict(current));
                                    }
                                    try {
                                        return method.invoke(fixture.store, args);
                                    } catch (java.lang.reflect.InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        try (var runtime =
                        new ZLinkLocationRuntime(
                                ZLinkRegisteredLocationStores.fromUnified(injected),
                                fixture.newOwner.ownerId(),
                                Duration.ofSeconds(30),
                                Duration.ofSeconds(5));
                var lifecycle = new ZLinkLocationLifecycle(runtime)) {
            lifecycle
                    .setActorRef(
                            "player",
                            "conflict-actor",
                            new systems.zlink.framework.actors.ActorRef(
                                    "conflict-actor",
                                    actor.objectGeneration(),
                                    "mesh",
                                    fixture.newDescriptor.rid()))
                    .toCompletableFuture()
                    .join();
            var joined =
                    lifecycle.notifyActorJoinedSpot(
                            "player", "conflict-actor", "mesh", "ended-spot", expired::get);
            if (condition.equals("revision") || condition.equals("many-conflicts")) {
                joined.toCompletableFuture().join();
                assertEquals(condition.equals("many-conflicts") ? 66 : 2, attempts.get());
                var committed =
                        new ZLinkActorAuthorityPayloadCodec()
                                .decode(read(fixture, actor.authorityKey()).payload())
                                .orElseThrow();
                assertEquals("ended-spot", committed.currentSpotId());
                assertEquals(spot.objectGeneration(), committed.currentSpotGeneration());
            } else {
                var failure =
                        assertThrows(
                                        CompletionException.class,
                                        () -> joined.toCompletableFuture().join())
                                .getCause();
                var expected =
                        switch (condition) {
                            case "actor-generation" -> ZLinkFrameworkErrorKind.INVALID_OPERATION;
                            case "missing" -> ZLinkFrameworkErrorKind.NOT_FOUND;
                            case "deadline", "cancelled-read", "cancelled-write" ->
                                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED;
                            case "exhausted", "store-error" ->
                                    ZLinkFrameworkErrorKind.INTERNAL_FAILURE;
                            default -> ZLinkFrameworkErrorKind.UNAVAILABLE;
                        };
                assertEquals(
                        expected,
                        failure instanceof ZLinkFrameworkException typed
                                ? typed.kind()
                                : ZLinkFrameworkErrorKind.INTERNAL_FAILURE);
                assertEquals(
                        "entry",
                        new ZLinkActorAuthorityPayloadCodec()
                                .decode(read(fixture, actor.authorityKey()).payload())
                                .orElseThrow()
                                .currentSpotId());
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"provider,false", "memory,false", "provider,true", "memory,true"})
    void lifecycleRejectsActorGenerationAsInvalidOperation(String backend, boolean entry) {
        var fixture =
                fixture(
                        backend,
                        ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY);
        var actor = member(fixture, "stale-actor", false);
        try (var runtime =
                        new ZLinkLocationRuntime(
                                ZLinkRegisteredLocationStores.fromUnified(fixture.store),
                                fixture.newOwner.ownerId(),
                                Duration.ofSeconds(30),
                                Duration.ofSeconds(5));
                var lifecycle = new ZLinkLocationLifecycle(runtime)) {
            lifecycle
                    .setActorRef(
                            "player",
                            "stale-actor",
                            new systems.zlink.framework.actors.ActorRef(
                                    "stale-actor",
                                    actor.objectGeneration() + 1,
                                    "mesh",
                                    fixture.newDescriptor.rid()))
                    .toCompletableFuture()
                    .join();
            var failure =
                    assertThrows(
                                    CompletionException.class,
                                    () ->
                                            (entry
                                                            ? lifecycle.notifyActorMovedToEntrySpot(
                                                                    "player",
                                                                    "stale-actor",
                                                                    fixture.newDescriptor.rid(),
                                                                    "entry",
                                                                    19)
                                                            : lifecycle.notifyActorJoinedSpot(
                                                                    "player",
                                                                    "stale-actor",
                                                                    "mesh",
                                                                    "ended-spot"))
                                                    .toCompletableFuture()
                                                    .join())
                            .getCause();
            assertEquals(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    assertInstanceOf(ZLinkFrameworkException.class, failure).kind());
        }
    }

    @ParameterizedTest
    @CsvSource({
        "provider,missing",
        "memory,missing",
        "provider,generation",
        "memory,generation",
        "provider,expired",
        "memory,expired",
        "provider,lease-generation",
        "memory,lease-generation"
    })
    void membershipConflictPreservesFailureKind(String backend, String condition) {
        var clock = new MembershipClock();
        ZLinkLocationRepository store =
                backend.equals("provider")
                        ? new ZLinkProviderLocationRepository(
                                new ZLinkInMemoryProviderLocationStore(clock))
                        : new ZLinkInMemoryLocationStore(clock);
        var fixture =
                fixture(
                        store,
                        ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY);
        var actor = member(fixture, "kind-member", false);
        fixture.store
                .renewOwnerLease(fixture.newOwner, Duration.ofHours(1))
                .toCompletableFuture()
                .join();
        var before =
                (ZLinkAuthoritySnapshot)
                        fixture.store
                                .read(actor.authorityKey(), () -> false)
                                .toCompletableFuture()
                                .join();
        var spot =
                (ZLinkAuthoritySnapshot)
                        fixture.store.read(fixture.key, () -> false).toCompletableFuture().join();
        byte[] payload = memberPayload(fixture, "kind-member", true);
        if (condition.equals("missing")) {
            assertInstanceOf(
                    ZLinkAuthorityDeleted.class,
                    fixture.store
                            .compareExchange(
                                    fixture.key,
                                    new ZLinkAuthorityExpectFound(spot.storeVersion()),
                                    new ZLinkAuthorityDelete(),
                                    () -> false)
                            .toCompletableFuture()
                            .join());
        } else if (condition.equals("generation")) {
            payload =
                    new ZLinkActorAuthorityPayloadCodec()
                            .encode(
                                    ZLinkActorAuthorityPayloadCodec.State.READY,
                                    "player",
                                    "kind-member",
                                    "ended-spot",
                                    spot.objectGeneration() + 1,
                                    ZLinkSpotKind.USER.value(),
                                    fixture.newOwner.ownerId(),
                                    fixture.newOwner.leaseGeneration(),
                                    "mesh",
                                    fixture.newDescriptor.rid(),
                                    1);
        } else if (condition.equals("expired")) {
            clock.now = clock.now.plus(Duration.ofMinutes(6));
        } else {
            fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
            if (condition.equals("lease-generation")) {
                var replacement =
                        assertInstanceOf(
                                        ZLinkOwnerLeaseClaimed.class,
                                        fixture.store
                                                .claimOwnerLease(
                                                        fixture.oldOwner.ownerId(),
                                                        Duration.ofMinutes(5))
                                                .toCompletableFuture()
                                                .join())
                                .token();
                assertNotEquals(fixture.oldOwner.leaseGeneration(), replacement.leaseGeneration());
            }
        }
        var conflict =
                assertInstanceOf(
                        ZLinkAuthorityConflict.class,
                        fixture.store
                                .compareExchange(
                                        actor.authorityKey(),
                                        new ZLinkAuthorityExpectFound(before.storeVersion()),
                                        new ZLinkAuthorityPut(payload),
                                        () -> false)
                                .toCompletableFuture()
                                .join());
        assertEquals(
                condition.equals("missing")
                        ? ZLinkFrameworkErrorKind.NOT_FOUND
                        : ZLinkFrameworkErrorKind.UNAVAILABLE,
                conflict.membershipFailure());
        var after =
                (ZLinkAuthoritySnapshot)
                        fixture.store
                                .read(actor.authorityKey(), () -> false)
                                .toCompletableFuture()
                                .join();
        assertEquals(before.storeVersion(), after.storeVersion());
        assertArrayEquals(before.payload(), after.payload());
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void nonMembershipAuthorityCommitKeepsGenerationOnlyOwnerFence(boolean missingExpiry) {
        var provider = new LeaseExpiryViewProvider(missingExpiry);
        var fixture =
                fixture(
                        new ZLinkProviderLocationRepository(provider),
                        ZLinkPlacementObjectKind.INSTANCE_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY);
        var before =
                (ZLinkAuthoritySnapshot)
                        fixture.store.read(fixture.key, () -> false).toCompletableFuture().join();
        provider.expiredOwner = fixture.oldOwner.ownerId();
        assertInstanceOf(
                ZLinkAuthorityStored.class,
                fixture.store
                        .compareExchange(
                                fixture.key,
                                new ZLinkAuthorityExpectFound(before.storeVersion()),
                                new ZLinkAuthorityPut(before.payload()),
                                () -> false)
                        .toCompletableFuture()
                        .join());
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void membershipCommitRejectsMatchingSpotLeaseWithInvalidExpiry(boolean missingExpiry) {
        var provider = new LeaseExpiryViewProvider(missingExpiry);
        var fixture =
                fixture(
                        new ZLinkProviderLocationRepository(provider),
                        ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY);
        var actor = member(fixture, "expiry-member", false);
        var before =
                (ZLinkAuthoritySnapshot)
                        fixture.store
                                .read(actor.authorityKey(), () -> false)
                                .toCompletableFuture()
                                .join();
        provider.expiredOwner = fixture.oldOwner.ownerId();
        assertInstanceOf(
                ZLinkAuthorityConflict.class,
                fixture.store
                        .compareExchange(
                                actor.authorityKey(),
                                new ZLinkAuthorityExpectFound(before.storeVersion()),
                                new ZLinkAuthorityPut(
                                        memberPayload(fixture, "expiry-member", true)),
                                () -> false)
                        .toCompletableFuture()
                        .join());
        assertEquals(
                before.storeVersion(),
                ((ZLinkAuthoritySnapshot)
                                fixture.store
                                        .read(actor.authorityKey(), () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .storeVersion());
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void nonMembershipCreationCommitKeepsGenerationOnlyOwnerFence(boolean missingExpiry) {
        var provider = new LeaseExpiryViewProvider(missingExpiry);
        var fixture =
                fixture(
                        new ZLinkProviderLocationRepository(provider),
                        ZLinkPlacementObjectKind.INSTANCE_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY);
        var reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                fixture.store
                                        .reserve(
                                                new ZLinkObjectReservationRequest(
                                                        ZLinkPlacementObjectKind.INSTANCE_SPOT,
                                                        ZLinkAuthorityKeyCodec.spot(
                                                                "non-membership-creation"),
                                                        "room",
                                                        "intent",
                                                        new byte[32],
                                                        1,
                                                        new ZLinkMeshNodeDescriptorKey(
                                                                "mesh",
                                                                fixture.newDescriptor.rid()),
                                                        1,
                                                        fixture.newOwner,
                                                        spotPayload(
                                                                ZLinkPlacementObjectKind
                                                                        .INSTANCE_SPOT,
                                                                "non-membership-creation",
                                                                fixture.newOwner,
                                                                fixture.newDescriptor,
                                                                ZLinkServiceAuthorityPayloadCodec
                                                                        .State.CREATING),
                                                        ZLinkPlacementCapacityBundle.spot(
                                                                ZLinkPlacementObjectKind
                                                                        .INSTANCE_SPOT,
                                                                "room",
                                                                1)),
                                                () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .reservation();
        provider.expiredOwner = fixture.newOwner.ownerId();
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                fixture.store
                        .commit(
                                reservation,
                                spotPayload(
                                        ZLinkPlacementObjectKind.INSTANCE_SPOT,
                                        "non-membership-creation",
                                        fixture.newOwner,
                                        fixture.newDescriptor,
                                        ZLinkServiceAuthorityPayloadCodec.State.READY),
                                () -> false)
                        .toCompletableFuture()
                        .join());
    }

    private static final class LeaseExpiryViewProvider implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate = new ZLinkInMemoryProviderLocationStore();
        private final boolean missingExpiry;
        private String expiredOwner;

        private LeaseExpiryViewProvider(boolean missingExpiry) {
            this.missingExpiry = missingExpiry;
        }

        public java.util.concurrent.CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation)
                    .thenApply(
                            read -> {
                                if (expiredOwner == null
                                        || !(read instanceof ZLinkStoreReadFound found))
                                    return read;
                                var value = found.value();
                                try {
                                    var record =
                                            new com.fasterxml.jackson.databind.ObjectMapper()
                                                    .readTree(value.bytes());
                                    if (!record.has("leaseGeneration")
                                            || !record.path("ownerId")
                                                    .asText()
                                                    .equals(expiredOwner)) return read;
                                } catch (java.io.IOException failure) {
                                    throw new AssertionError(failure);
                                }
                                return new ZLinkStoreReadFound(
                                        new ZLinkStoreValue(
                                                value.bytes(),
                                                value.version(),
                                                missingExpiry ? null : value.storeNow(),
                                                value.storeNow()));
                            });
        }

        public java.util.concurrent.CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.write(request, cancellation);
        }

        public java.util.concurrent.CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }

    @ParameterizedTest
    @CsvSource({
        "provider, USER_SPOT, DISABLED",
        "provider, USER_SPOT, RECREATE",
        "provider, USER_SPOT, SNAPSHOT",
        "provider, INSTANCE_SPOT, DISABLED",
        "provider, INSTANCE_SPOT, RECREATE",
        "provider, INSTANCE_SPOT, SNAPSHOT",
        "memory, USER_SPOT, DISABLED",
        "memory, USER_SPOT, RECREATE",
        "memory, USER_SPOT, SNAPSHOT",
        "memory, INSTANCE_SPOT, DISABLED",
        "memory, INSTANCE_SPOT, RECREATE",
        "memory, INSTANCE_SPOT, SNAPSHOT"
    })
    void endedSteadyReadySpotCreatesNewGenerationUnderEveryPolicy(
            String backend, ZLinkPlacementObjectKind kind, ZLinkObjectMaintenancePolicyKind policy)
            throws ReflectiveOperationException {
        var fixture =
                fixture(backend, kind, ZLinkServiceAuthorityPayloadCodec.State.READY, 1, policy);
        assertEquals(1, oldSpotSlots(fixture));
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        var next =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                fixture.store
                                        .reserve(
                                                request(
                                                        fixture,
                                                        fixture.newOwner,
                                                        fixture.newDescriptor),
                                                () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .reservation();
        assertTrue(next.objectGeneration() > fixture.reservation.objectGeneration());
        assertEquals(0, oldSpotSlots(fixture));
        assertInstanceOf(
                ZLinkObjectConflict.class,
                fixture.store
                        .reserve(
                                request(fixture, fixture.newOwner, fixture.newDescriptor),
                                () -> false)
                        .toCompletableFuture()
                        .join());
    }

    /** Location runtime §6.1: the record becomes Missing whether or not a target remains. */
    @ParameterizedTest
    @CsvSource({
        "provider, USER_SPOT",
        "provider, INSTANCE_SPOT",
        "memory, USER_SPOT",
        "memory, INSTANCE_SPOT"
    })
    void endedSpotIsReleasedWithoutATarget(String backend, ZLinkPlacementObjectKind kind)
            throws ReflectiveOperationException {
        var fixture = fixture(backend, kind, ZLinkServiceAuthorityPayloadCodec.State.READY);
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                fixture.store
                        .removeMeshNode(
                                new ZLinkMeshNodeDescriptorKey("mesh", fixture.newDescriptor.rid()),
                                fixture.newOwner)
                        .toCompletableFuture()
                        .join());
        assertTrue(
                fixture.store
                        .releaseEndedForCreation(
                                fixture.key, read(fixture, fixture.key).storeVersion(), () -> false)
                        .toCompletableFuture()
                        .join());
        assertInstanceOf(
                ZLinkAuthorityMissing.class,
                fixture.store.read(fixture.key, () -> false).toCompletableFuture().join());
        assertEquals(0, oldSpotSlots(fixture));
    }

    private static long oldSpotSlots(Fixture fixture) throws ReflectiveOperationException {
        return oldSlots(fixture, false);
    }

    private static long oldSlots(Fixture fixture, boolean actors)
            throws ReflectiveOperationException {
        if (fixture.store instanceof ZLinkInMemoryLocationStore) {
            return ((ZLinkInMemoryLocationStore) fixture.store)
                    .authority
                    .kindCapacity(
                            new ZLinkMeshNodeDescriptorKey("mesh", fixture.oldDescriptor.rid()),
                            1,
                            actors)[0];
        }
        var provider =
                systems.zlink.framework.runtime.internal.locations
                        .ZLinkProviderLocationRepositoryTestAccess.provider(
                        (systems.zlink.framework.runtime.internal.locations
                                        .ZLinkProviderLocationRepository)
                                fixture.store);
        var read =
                provider.read(
                                activeCapacityKey(
                                        fixture.oldDescriptor, actors ? "actors" : "spots"),
                                () -> false)
                        .toCompletableFuture()
                        .join();
        return read instanceof ZLinkStoreReadFound found
                ? Long.parseLong(new String(found.value().bytes(), StandardCharsets.UTF_8))
                : 0;
    }

    private static ZLinkStoreKey activeCapacityKey(
            ZLinkMeshNodeDescriptor descriptor, String dimension) {
        return new ZLinkStoreKey(
                "zlink:v12:capacity\0"
                        + descriptor.meshName()
                        + "\0"
                        + descriptor.rid().toHex()
                        + "\0"
                        + dimension
                        + "\0active");
    }

    @ParameterizedTest
    @CsvSource({
        "provider, USER_SPOT, true",
        "provider, USER_SPOT, false",
        "provider, INSTANCE_SPOT, true",
        "provider, INSTANCE_SPOT, false",
        "memory, USER_SPOT, true",
        "memory, USER_SPOT, false",
        "memory, INSTANCE_SPOT, true",
        "memory, INSTANCE_SPOT, false"
    })
    void endedReadyKindOrTypeMismatchLeavesAuthorityUnchanged(
            String backend, ZLinkPlacementObjectKind kind, boolean mismatchKind) {
        var fixture = fixture(backend, kind, ZLinkServiceAuthorityPayloadCodec.State.READY);
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        var before =
                (ZLinkAuthoritySnapshot)
                        fixture.store.read(fixture.key, () -> false).toCompletableFuture().join();
        var original = request(fixture, fixture.newOwner, fixture.newDescriptor);
        var requestedKind =
                mismatchKind
                        ? (kind == ZLinkPlacementObjectKind.USER_SPOT
                                ? ZLinkPlacementObjectKind.INSTANCE_SPOT
                                : ZLinkPlacementObjectKind.USER_SPOT)
                        : kind;
        var requestedType = mismatchKind ? "room" : "other";
        var request =
                new ZLinkObjectReservationRequest(
                        requestedKind,
                        fixture.key,
                        requestedType,
                        requestedKind == ZLinkPlacementObjectKind.INSTANCE_SPOT
                                ? new byte[0]
                                : new byte[1],
                        requestedKind == ZLinkPlacementObjectKind.INSTANCE_SPOT
                                ? new ZLinkObjectReservationRequest.InstanceActivationContent(
                                        "intent", new byte[32], 1)
                                : null,
                        original.targetDescriptor(),
                        original.targetDescriptorLifecycleGeneration(),
                        original.targetOwner(),
                        original.creatingPayload(),
                        ZLinkPlacementCapacityBundle.spot(requestedKind, requestedType, 1));
        assertInstanceOf(
                ZLinkObjectTypeMismatch.class,
                fixture.store.reserve(request, () -> false).toCompletableFuture().join());
        var after =
                (ZLinkAuthoritySnapshot)
                        fixture.store.read(fixture.key, () -> false).toCompletableFuture().join();
        assertEquals(before.storeVersion(), after.storeVersion());
        assertArrayEquals(before.payload(), after.payload());
    }

    @ParameterizedTest
    @CsvSource({
        "provider, USER_SPOT",
        "provider, INSTANCE_SPOT",
        "memory, USER_SPOT",
        "memory, INSTANCE_SPOT"
    })
    void targetWithoutTheTypeStillReleasesEndedReadySpot(
            String backend, ZLinkPlacementObjectKind kind) throws ReflectiveOperationException {
        var fixture =
                fixture(backend, kind, ZLinkServiceAuthorityPayloadCodec.State.READY, 1, null);
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        var refused =
                assertInstanceOf(
                        ZLinkObjectConflict.class,
                        fixture.store
                                .reserve(
                                        request(fixture, fixture.newOwner, fixture.newDescriptor),
                                        () -> false)
                                .toCompletableFuture()
                                .join());
        assertInstanceOf(ZLinkAuthorityMissing.class, refused.current());
        assertInstanceOf(
                ZLinkAuthorityMissing.class,
                fixture.store.read(fixture.key, () -> false).toCompletableFuture().join());
        assertEquals(0, oldSpotSlots(fixture));
    }

    @ParameterizedTest
    @CsvSource({
        "provider, USER_SPOT",
        "provider, INSTANCE_SPOT",
        "memory, USER_SPOT",
        "memory, INSTANCE_SPOT"
    })
    void closingSpotDoesNotBecomeNewGeneration(String backend, ZLinkPlacementObjectKind kind) {
        var fixture = fixture(backend, kind, ZLinkServiceAuthorityPayloadCodec.State.CLOSING);
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        assertUnavailableAndUnchanged(fixture);
    }

    @ParameterizedTest
    @CsvSource({
        "provider, USER_SPOT",
        "provider, INSTANCE_SPOT",
        "memory, USER_SPOT",
        "memory, INSTANCE_SPOT"
    })
    void liveLeaseDoesNotReleaseReadySpot(String backend, ZLinkPlacementObjectKind kind)
            throws ReflectiveOperationException {
        var fixture = fixture(backend, kind, ZLinkServiceAuthorityPayloadCodec.State.READY);
        var before =
                (ZLinkAuthoritySnapshot)
                        fixture.store.read(fixture.key, () -> false).toCompletableFuture().join();
        assertFalse(
                fixture.store
                        .releaseEndedForCreation(fixture.key, before.storeVersion(), () -> false)
                        .toCompletableFuture()
                        .join());
        assertEquals(
                before.storeVersion(),
                ((ZLinkAuthoritySnapshot)
                                fixture.store
                                        .read(fixture.key, () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .storeVersion());
        assertEquals(1, oldSpotSlots(fixture));
        assertInstanceOf(
                ZLinkObjectAlreadyExists.class,
                fixture.store
                        .reserve(
                                request(fixture, fixture.newOwner, fixture.newDescriptor),
                                () -> false)
                        .toCompletableFuture()
                        .join());
        assertEquals(
                fixture.reservation.objectGeneration(),
                ((ZLinkAuthoritySnapshot)
                                fixture.store
                                        .read(fixture.key, () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .objectGeneration());
    }

    @ParameterizedTest
    @CsvSource({"provider", "memory"})
    void userSpotWithMemberDoesNotReleaseEndedReadySpot(String backend) {
        var fixture =
                fixture(
                        backend,
                        ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY);
        member(fixture, "member", true);
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        assertUnavailableAndUnchanged(fixture);
    }

    @ParameterizedTest
    @CsvSource({"provider", "memory"})
    void lateJoinCannotCommitMembershipAfterTargetLeaseEnds(String backend) {
        var fixture =
                fixture(
                        backend,
                        ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY);
        var actor = member(fixture, "late", false);
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        var before =
                (ZLinkAuthoritySnapshot)
                        fixture.store
                                .read(actor.authorityKey(), () -> false)
                                .toCompletableFuture()
                                .join();
        assertInstanceOf(
                ZLinkAuthorityConflict.class,
                fixture.store
                        .compareExchange(
                                actor.authorityKey(),
                                new ZLinkAuthorityExpectFound(before.storeVersion()),
                                new ZLinkAuthorityPut(memberPayload(fixture, "late", true)),
                                () -> false)
                        .toCompletableFuture()
                        .join());
        assertEquals(
                before.storeVersion(),
                ((ZLinkAuthoritySnapshot)
                                fixture.store
                                        .read(actor.authorityKey(), () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .storeVersion());
    }

    @ParameterizedTest
    @CsvSource({"provider", "memory"})
    void liveTargetAllowsMembershipCommit(String backend) {
        var fixture =
                fixture(
                        backend,
                        ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY);
        var actor = member(fixture, "live", false);
        var before =
                (ZLinkAuthoritySnapshot)
                        fixture.store
                                .read(actor.authorityKey(), () -> false)
                                .toCompletableFuture()
                                .join();
        assertInstanceOf(
                ZLinkAuthorityStored.class,
                fixture.store
                        .compareExchange(
                                actor.authorityKey(),
                                new ZLinkAuthorityExpectFound(before.storeVersion()),
                                new ZLinkAuthorityPut(memberPayload(fixture, "live", true)),
                                () -> false)
                        .toCompletableFuture()
                        .join());
    }

    @ParameterizedTest
    @CsvSource({"provider", "memory"})
    void unfinishedFirstMessageDoesNotKeepEndedInstanceSpot(String backend)
            throws ReflectiveOperationException {
        var fixture =
                fixture(
                        backend,
                        ZLinkPlacementObjectKind.INSTANCE_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY);
        var before =
                (ZLinkAuthoritySnapshot)
                        fixture.store.read(fixture.key, () -> false).toCompletableFuture().join();
        byte[] payload =
                new ZLinkServiceAuthorityPayloadCodec()
                        .encodeInstance(
                                ZLinkServiceAuthorityPayloadCodec.State.READY,
                                "room",
                                "ended-spot",
                                fixture.oldOwner.ownerId(),
                                fixture.oldOwner.leaseGeneration(),
                                "mesh",
                                fixture.oldDescriptor.rid(),
                                1,
                                Optional.of(
                                        new ZLinkServiceAuthorityPayloadCodec
                                                .ActivationRecoveryState(
                                                "root", new byte[32], 1, 1, 0)));
        assertInstanceOf(
                ZLinkAuthorityStored.class,
                fixture.store
                        .compareExchange(
                                fixture.key,
                                new ZLinkAuthorityExpectFound(before.storeVersion()),
                                new ZLinkAuthorityPut(payload),
                                () -> false)
                        .toCompletableFuture()
                        .join());
        // While the lease is live, the record stays as it is.
        assertFalse(
                fixture.store
                        .releaseEndedForCreation(
                                fixture.key, read(fixture, fixture.key).storeVersion(), () -> false)
                        .toCompletableFuture()
                        .join());
        assertArrayEquals(payload, read(fixture, fixture.key).payload());
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        assertTrue(
                reserveNewSpot(fixture).objectGeneration()
                        > fixture.reservation.objectGeneration());
        assertEquals(0, oldSpotSlots(fixture));
    }

    @ParameterizedTest
    @CsvSource({
        "provider, USER_SPOT",
        "provider, INSTANCE_SPOT",
        "memory, USER_SPOT",
        "memory, INSTANCE_SPOT"
    })
    void endedSpotRecreationRaceHasOneReservationWinner(
            String backend, ZLinkPlacementObjectKind kind) {
        var fixture = fixture(backend, kind, ZLinkServiceAuthorityPayloadCodec.State.READY);
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        var request = request(fixture, fixture.newOwner, fixture.newDescriptor);
        var first =
                java.util.concurrent.CompletableFuture.supplyAsync(
                        () ->
                                fixture.store
                                        .reserve(request, () -> false)
                                        .toCompletableFuture()
                                        .join());
        var second =
                java.util.concurrent.CompletableFuture.supplyAsync(
                        () ->
                                fixture.store
                                        .reserve(request, () -> false)
                                        .toCompletableFuture()
                                        .join());
        assertEquals(
                1,
                java.util.stream.Stream.of(first.join(), second.join())
                        .filter(ZLinkObjectReserved.class::isInstance)
                        .count());
    }

    @ParameterizedTest
    @CsvSource({
        "provider, USER_SPOT",
        "provider, INSTANCE_SPOT",
        "memory, USER_SPOT",
        "memory, INSTANCE_SPOT"
    })
    void authorityReadAndFindDoNotReclaimEndedSpot(String backend, ZLinkPlacementObjectKind kind) {
        var fixture = fixture(backend, kind, ZLinkServiceAuthorityPayloadCodec.State.READY);
        var before =
                (ZLinkAuthoritySnapshot)
                        fixture.store.read(fixture.key, () -> false).toCompletableFuture().join();
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        var after =
                (ZLinkAuthoritySnapshot)
                        fixture.store.read(fixture.key, () -> false).toCompletableFuture().join();
        var options = new ZLinkLocationOptions();
        options.setRouteCacheMaxAge(Duration.ZERO);
        var resolvers =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(fixture.store), options);
        assertThrows(
                CompletionException.class,
                () -> resolvers.resolveSpot("ended-spot").toCompletableFuture().join());
        assertEquals(before.storeVersion(), after.storeVersion());
        assertEquals(before.objectGeneration(), after.objectGeneration());
        assertArrayEquals(before.payload(), after.payload());
    }

    @Test
    void memberAfterFirstPagePreventsReclamation() {
        var provider = new ScanBoundaryProvider(false, false);
        var fixture =
                fixture(
                        new ZLinkProviderLocationRepository(provider),
                        ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY);
        member(fixture, "member", true);
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        provider.enabled = true;
        assertUnavailableAndUnchanged(fixture);
        assertEquals(2, provider.scans);
    }

    @Test
    void expiredSnapshotRestartsBeforeDeclaringMembershipEmpty() {
        var provider = new ScanBoundaryProvider(true, false);
        var fixture =
                fixture(
                        new ZLinkProviderLocationRepository(provider),
                        ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY);
        member(fixture, "member", true);
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        provider.enabled = true;
        assertUnavailableAndUnchanged(fixture);
        assertEquals(3, provider.scans);
    }

    @Test
    void storeScanFailureNeverMeansEmptyMembership() {
        var provider = new ScanBoundaryProvider(false, true);
        var fixture =
                fixture(
                        new ZLinkProviderLocationRepository(provider),
                        ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY);
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        var before =
                (ZLinkAuthoritySnapshot)
                        fixture.store.read(fixture.key, () -> false).toCompletableFuture().join();
        provider.enabled = true;
        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                fixture.store
                                        .reserve(
                                                request(
                                                        fixture,
                                                        fixture.newOwner,
                                                        fixture.newDescriptor),
                                                () -> false)
                                        .toCompletableFuture()
                                        .join());
        var unavailable = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
        assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, unavailable.kind());
        assertSame(provider.failure, unavailable.getCause());
        assertEquals(
                before.storeVersion(),
                ((ZLinkAuthoritySnapshot)
                                fixture.store
                                        .read(fixture.key, () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .storeVersion());
    }

    private static final class ScanBoundaryProvider implements ZLinkLocationStore {
        private final ZLinkInMemoryProviderLocationStore delegate =
                new ZLinkInMemoryProviderLocationStore();
        private final boolean expire;
        private final boolean fail;
        private final IllegalStateException failure =
                new IllegalStateException("injected Store scan failure");
        private boolean enabled;
        private int scans;
        private int isolationScans;
        private Runnable afterSnapshot;
        private boolean captureNextWrite;
        private ZLinkStoreWriteRequest capturedRequest;

        private ScanBoundaryProvider(boolean expire, boolean fail) {
            this.expire = expire;
            this.fail = fail;
        }

        public java.util.concurrent.CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation);
        }

        public java.util.concurrent.CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            if (captureNextWrite) {
                captureNextWrite = false;
                capturedRequest = request;
            }
            return delegate.write(request, cancellation);
        }

        public java.util.concurrent.CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            if (!enabled)
                return delegate.scan(request, cancellation)
                        .thenApply(
                                result -> {
                                    if (afterSnapshot != null) {
                                        var action = afterSnapshot;
                                        afterSnapshot = null;
                                        action.run();
                                    }
                                    return result;
                                });
            if (request.prefix().equals("authority-isolation\0")) {
                isolationScans++;
                return delegate.scan(request, cancellation);
            }
            assertEquals("authority\0actor\0", request.prefix());
            scans++;
            if (fail) return java.util.concurrent.CompletableFuture.failedFuture(failure);
            if (scans == 1)
                return java.util.concurrent.CompletableFuture.completedFuture(
                        new ZLinkStoreScanPageResult(
                                new ZLinkStoreScanPage(
                                        List.of(),
                                        new ZLinkStoreScanCursor("next-page"),
                                        Instant.now())));
            if (expire && scans == 2)
                return java.util.concurrent.CompletableFuture.completedFuture(
                        new ZLinkStoreScanExpired());
            return delegate.scan(
                    new ZLinkStoreScanRequest(request.prefix(), null, request.limit()),
                    cancellation);
        }
    }

    @ParameterizedTest
    @CsvSource({"provider", "memory"})
    void endedOwnerMembersAreReleasedWithTheSpot(String backend)
            throws ReflectiveOperationException {
        var fixture =
                fixture(
                        backend,
                        ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY);
        var dead = endedMember(fixture, "dead-member", true);
        assertEquals(1, oldSlots(fixture, true));
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        var next = reserveNewSpot(fixture);
        assertTrue(next.objectGeneration() > fixture.reservation.objectGeneration());
        assertInstanceOf(
                ZLinkAuthorityMissing.class,
                fixture.store.read(dead.authorityKey(), () -> false).toCompletableFuture().join());
        assertEquals(0, oldSlots(fixture, true));
        var recreated =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                fixture.store
                                        .reserve(
                                                actorRequest(
                                                        "dead-member",
                                                        fixture.newDescriptor,
                                                        fixture.newOwner,
                                                        newActorPayload(
                                                                "dead-member",
                                                                fixture.newDescriptor,
                                                                fixture.newOwner)),
                                                () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .reservation();
        assertTrue(recreated.objectGeneration() > dead.objectGeneration());
    }

    @Test
    void independentMemberRecreationDuringSpotReleasePreservesNewMember() throws Exception {
        var provider = new ScanBoundaryProvider(false, false);
        var fixture =
                fixture(
                        new ZLinkProviderLocationRepository(provider),
                        ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY);
        var oldMember = endedMember(fixture, "independent-member", true);
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        var recreated = new java.util.concurrent.atomic.AtomicReference<ZLinkObjectReservation>();
        provider.afterSnapshot =
                () ->
                        recreated.set(
                                assertInstanceOf(
                                                ZLinkObjectReserved.class,
                                                fixture.store
                                                        .reserve(
                                                                actorRequest(
                                                                        "independent-member",
                                                                        fixture.newDescriptor,
                                                                        fixture.newOwner,
                                                                        newActorPayload(
                                                                                "independent-member",
                                                                                fixture.newDescriptor,
                                                                                fixture.newOwner)),
                                                                () -> false)
                                                        .toCompletableFuture()
                                                        .join())
                                        .reservation());

        var spot = reserveNewSpot(fixture);

        assertNotNull(recreated.get());
        assertTrue(spot.objectGeneration() > fixture.reservation.objectGeneration());
        var member = read(fixture, oldMember.authorityKey());
        assertTrue(member.objectGeneration() > oldMember.objectGeneration());
        assertEquals(recreated.get().objectGeneration(), member.objectGeneration());
        assertEquals(recreated.get().storeVersion(), member.storeVersion());
        assertEquals(fixture.newOwner.ownerId(), member.ownerId());
        assertEquals(fixture.newOwner.leaseGeneration(), member.ownerLeaseGeneration());
        assertEquals(0, oldSlots(fixture, true));
        assertEquals(0, oldSpotSlots(fixture));
    }

    @Test
    void unchangedMemberWithInconsistentCapacityKeepsAccountingError() throws Exception {
        var provider = new ScanBoundaryProvider(false, false);
        var fixture =
                fixture(
                        new ZLinkProviderLocationRepository(provider),
                        ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY);
        var memberOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                fixture.store
                                        .claimOwnerLease("member", Duration.ofMinutes(5))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        var memberDescriptor = descriptor(memberOwner, fixture.kind, 1);
        fixture.store
                .updateMeshNode(memberDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .join();
        var memberFixture =
                new Fixture(
                        fixture.store,
                        fixture.kind,
                        fixture.key,
                        memberOwner,
                        fixture.newOwner,
                        memberDescriptor,
                        fixture.newDescriptor,
                        fixture.reservation);
        var member = endedMember(memberFixture, "inconsistent-member", true);
        var spotVersion = read(fixture, fixture.key).storeVersion();
        var memberVersion = read(fixture, member.authorityKey()).storeVersion();
        var capacity = activeCapacityKey(memberDescriptor, "actors");
        var value =
                assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                provider.delegate
                                        .read(capacity, () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .value();
        assertEquals("1", new String(value.bytes(), StandardCharsets.UTF_8));
        assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                provider.delegate
                        .write(
                                new ZLinkStoreWriteRequest(
                                        List.of(
                                                new ZLinkStoreVersionCondition(
                                                        capacity, value.version())),
                                        List.of(
                                                new ZLinkStorePut(
                                                        capacity,
                                                        "0".getBytes(StandardCharsets.UTF_8),
                                                        null))),
                                () -> false)
                        .toCompletableFuture()
                        .join());
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        fixture.store.releaseOwnerLease(memberOwner).toCompletableFuture().join();

        var failure = assertThrows(CompletionException.class, () -> reserveNewSpot(fixture));

        var accounting = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
        assertEquals(ZLinkFrameworkErrorKind.DATA_LOST, accounting.kind());
        assertEquals("Location Store capacity record is inconsistent", accounting.getMessage());
        assertEquals(spotVersion, read(fixture, fixture.key).storeVersion());
        assertEquals(memberVersion, read(fixture, member.authorityKey()).storeVersion());
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void endedOwnerMemberAfterFirstPageOrExpiredSnapshotIsReleased(boolean expire) {
        var provider = new ScanBoundaryProvider(expire, false);
        var fixture =
                fixture(
                        new ZLinkProviderLocationRepository(provider),
                        ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY,
                        1);
        var dead = endedMember(fixture, "dead-member", true);
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        provider.enabled = true;
        reserveNewSpot(fixture);
        assertEquals(expire ? 3 : 2, provider.scans);
        assertEquals(1, provider.isolationScans);
        assertInstanceOf(
                ZLinkAuthorityMissing.class,
                fixture.store.read(dead.authorityKey(), () -> false).toCompletableFuture().join());
    }

    @ParameterizedTest
    @CsvSource({
        "provider, moving",
        "memory, moving",
        "provider, aggregate",
        "memory, aggregate",
        "provider, unactivated",
        "memory, unactivated"
    })
    void movingOrUnactivatedMemberKeepsEndedSpot(String backend, String scenario) throws Exception {
        var fixture =
                fixture(
                        backend,
                        ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY,
                        2);
        var settled = endedMember(fixture, "settled-member", true);
        String memberKey;
        switch (scenario) {
            case "moving" -> {
                var moving = endedMember(fixture, "moving-member", true);
                memberKey = moving.authorityKey();
                var before = read(fixture, memberKey);
                var relocation =
                        new ZLinkAggregateRelocationCoordinator.Request(
                                new java.util.UUID(0, 9),
                                1,
                                2,
                                List.of(
                                        new ZLinkAggregateRelocationCoordinator.Participant(
                                                memberKey,
                                                ZLinkPlacementObjectKind.ACTOR,
                                                before.objectGeneration(),
                                                before.authorityOwnerGeneration(),
                                                before.storeVersion(),
                                                ZLinkAuthorityGenerationTransition.PRESERVE,
                                                before.payload(),
                                                new byte[0])),
                                ZLinkRelocationStreamFixture.receive(relocationRoot()),
                                new ZLinkMeshNodeDescriptorKey("mesh", fixture.oldDescriptor.rid()),
                                1,
                                ZLinkPlacementCapacityBundle.actor(0),
                                fixture.oldOwner,
                                "1");
                assertInstanceOf(
                        ZLinkAuthorityStored.class,
                        fixture.store
                                .compareExchange(
                                        memberKey,
                                        new ZLinkAuthorityExpectFound(before.storeVersion()),
                                        new ZLinkAuthorityPut(
                                                systems.zlink.framework.runtime.internal.locations
                                                        .ZLinkCanonicalRelocationAuthorityStateCodecTestAccess
                                                        .publish(
                                                                before.payload(),
                                                                relocation,
                                                                ZLinkAuthorityGenerationTransition
                                                                        .PRESERVE)),
                                        () -> false)
                                .toCompletableFuture()
                                .join());
            }
            case "aggregate" -> {
                memberKey = settled.authorityKey();
                var before = read(fixture, memberKey);
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        fixture.store
                                .prepareAggregate(
                                        new ZLinkAggregatePrepareRequest(
                                                new java.util.UUID(0, 22),
                                                1,
                                                List.of(
                                                        new ZLinkAggregateParticipant(
                                                                memberKey,
                                                                before.objectGeneration(),
                                                                before.authorityOwnerGeneration(),
                                                                before.storeVersion(),
                                                                ZLinkAuthorityGenerationTransition
                                                                        .PRESERVE,
                                                                before.payload(),
                                                                new byte[] {'[', ']'})),
                                                new ZLinkMeshNodeDescriptorKey(
                                                        "mesh", fixture.newDescriptor.rid()),
                                                1,
                                                ZLinkPlacementCapacityBundle.actor(0),
                                                fixture.newOwner),
                                        () -> false)
                                .toCompletableFuture()
                                .join());
            }
            default -> memberKey = endedMember(fixture, "unactivated-member", false).authorityKey();
        }
        var memberBefore = read(fixture, memberKey).storeVersion();
        var settledBefore = read(fixture, settled.authorityKey()).storeVersion();
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        assertUnavailableAndUnchanged(fixture);
        assertEquals(memberBefore, read(fixture, memberKey).storeVersion());
        assertEquals(settledBefore, read(fixture, settled.authorityKey()).storeVersion());
    }

    @ParameterizedTest
    @CsvSource({
        "provider, 2041, true",
        "provider, 2042, false",
        "provider, 2043, false",
        "memory, 2044, true",
        "memory, 2045, false"
    })
    void endedMemberReleaseIsBoundedByOneProviderBatch(String backend, int members, boolean fits) {
        // The Spot authority, owner lease and its descriptor use three keys. The provider
        // also checks one isolation revision and updates three active capacity counters.
        // The in-memory repository counts one capacity record for the node.
        var probe = new ScanBoundaryProvider(false, false);
        boolean provider = backend.equals("provider");
        var fixture =
                fixture(
                        provider
                                ? new ZLinkProviderLocationRepository(probe)
                                : new ZLinkInMemoryLocationStore(),
                        ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY,
                        members);
        List<String> keys = new java.util.ArrayList<>();
        for (int index = 0; index < members; index++)
            keys.add(endedMember(fixture, "bulk-" + index, true).authorityKey());
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        probe.captureNextWrite = true;
        if (fits) {
            reserveNewSpot(fixture);
            if (provider) {
                var batch = probe.capturedRequest;
                assertEquals(
                        2048,
                        systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits
                                .validateWrite(batch)
                                .size());
                assertEquals(
                        1,
                        batch.conditions().stream()
                                .filter(
                                        new ZLinkStoreMissingCondition(
                                                        new ZLinkStoreKey(
                                                                "authority-isolation-revision"))
                                                ::equals)
                                .count());
                assertTrue(
                        batch.conditions()
                                .contains(
                                        new ZLinkStoreMissingCondition(
                                                ZLinkOwnerLeaseRecordCodec.key(
                                                        fixture.oldOwner.ownerId()))));
                assertEquals(
                        members + 2,
                        batch.conditions().stream()
                                .filter(ZLinkStoreVersionCondition.class::isInstance)
                                .count());
                assertEquals(
                        members + 1,
                        batch.mutations().stream()
                                .filter(ZLinkStoreDelete.class::isInstance)
                                .count());
                assertEquals(
                        3,
                        batch.mutations().stream().filter(ZLinkStoreAdd.class::isInstance).count());
            }
            for (String key : keys)
                assertInstanceOf(
                        ZLinkAuthorityMissing.class,
                        fixture.store.read(key, () -> false).toCompletableFuture().join());
            return;
        }
        var first = read(fixture, keys.get(0)).storeVersion();
        assertUnavailableAndUnchanged(fixture);
        assertEquals(first, read(fixture, keys.get(0)).storeVersion());
    }

    /** Location runtime §6.1: only a Ready record is released, before and after the wait. */
    @ParameterizedTest
    @CsvSource({"provider", "memory"})
    void anEndedActorThatIsNotReadyIsNotReleased(String backend)
            throws ReflectiveOperationException {
        var monotonicNanos = new AtomicLong();
        var fencingMargin = Duration.ofNanos(5);
        ZLinkLocationRepository store =
                backend.equals("provider")
                        ? new ZLinkProviderLocationRepository(
                                new ZLinkInMemoryProviderLocationStore(),
                                monotonicNanos::get,
                                fencingMargin)
                        : new ZLinkInMemoryLocationStore(
                                Clock.systemUTC(), monotonicNanos::get, fencingMargin);
        var fixture =
                fixture(
                        store,
                        ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY,
                        2,
                        monotonicNanos,
                        fencingMargin);
        String id = "not-ready";
        var creating =
                endedMemberPayload(fixture, id, ZLinkActorAuthorityPayloadCodec.State.CREATING);
        var actor = endedMember(fixture, id, false);
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                store.commit(actor, creating, () -> false).toCompletableFuture().join());
        var before = read(fixture, actor.authorityKey());
        store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();

        for (int attempt = 0; attempt < 2; attempt++) {
            var failure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    java.util.concurrent.CompletableFuture.completedFuture(null)
                                            .thenCompose(
                                                    ignored ->
                                                            store.releaseEndedForCreation(
                                                                    actor.authorityKey(),
                                                                    before.storeVersion(),
                                                                    () -> false))
                                            .join());
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            var after = read(fixture, actor.authorityKey());
            assertEquals(before.storeVersion(), after.storeVersion());
            assertArrayEquals(creating, after.payload());
            assertEquals(1, oldSlots(fixture, true));
            monotonicNanos.addAndGet(fencingMargin.multipliedBy(3).toNanos());
        }
    }

    @org.junit.jupiter.api.RepeatedTest(100)
    void endedUserSpotAndAllMembersStartTheirReleaseWaitTogether() throws Exception {
        for (String backend : List.of("provider", "memory")) {
            var monotonicNanos = new AtomicLong();
            var fencingMargin = Duration.ofNanos(5);
            ZLinkLocationRepository store =
                    backend.equals("provider")
                            ? new ZLinkProviderLocationRepository(
                                    new ZLinkInMemoryProviderLocationStore(),
                                    monotonicNanos::get,
                                    fencingMargin)
                            : new ZLinkInMemoryLocationStore(
                                    Clock.systemUTC(), monotonicNanos::get, fencingMargin);
            var fixture =
                    fixture(
                            store,
                            ZLinkPlacementObjectKind.USER_SPOT,
                            ZLinkServiceAuthorityPayloadCodec.State.READY,
                            2,
                            monotonicNanos,
                            fencingMargin);
            monotonicNanos.set(0);
            var firstMember = endedMember(fixture, "wait-member-a", true);
            var secondMember = endedMember(fixture, "wait-member-b", true);
            long spotsBefore = oldSpotSlots(fixture);
            long actorsBefore = oldSlots(fixture, true);
            var firstBefore = read(fixture, firstMember.authorityKey());
            var secondBefore = read(fixture, secondMember.authorityKey());
            fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();

            assertUnavailableAndUnchanged(fixture);
            assertEquals(
                    firstBefore.storeVersion(),
                    read(fixture, firstMember.authorityKey()).storeVersion());
            assertEquals(
                    secondBefore.storeVersion(),
                    read(fixture, secondMember.authorityKey()).storeVersion());
            assertEquals(spotsBefore, oldSpotSlots(fixture));
            assertEquals(actorsBefore, oldSlots(fixture, true));

            monotonicNanos.set(Duration.ofNanos(15).toNanos() - 1);
            assertUnavailableAndUnchanged(fixture);
            assertEquals(
                    firstBefore.storeVersion(),
                    read(fixture, firstMember.authorityKey()).storeVersion());
            assertEquals(
                    secondBefore.storeVersion(),
                    read(fixture, secondMember.authorityKey()).storeVersion());
            assertEquals(spotsBefore, oldSpotSlots(fixture));
            assertEquals(actorsBefore, oldSlots(fixture, true));

            monotonicNanos.incrementAndGet();
            reserveNewSpot(fixture);
            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    fixture.store
                            .read(firstMember.authorityKey(), () -> false)
                            .toCompletableFuture()
                            .join());
            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    fixture.store
                            .read(secondMember.authorityKey(), () -> false)
                            .toCompletableFuture()
                            .join());
            assertEquals(0, oldSpotSlots(fixture));
            assertEquals(0, oldSlots(fixture, true));
        }
    }

    private static ZLinkAuthoritySnapshot read(Fixture fixture, String key) {
        return (ZLinkAuthoritySnapshot)
                fixture.store.read(key, () -> false).toCompletableFuture().join();
    }

    private static byte[] relocationRoot() {
        return ZLinkCanonicalRelocationAuthorityStateCodecTestAccess.goldenRoot(
                new java.util.UUID(0, 9));
    }

    private static ZLinkObjectReservation reserveNewSpot(Fixture fixture) {
        return assertInstanceOf(
                        ZLinkObjectReserved.class,
                        fixture.store
                                .reserve(
                                        request(fixture, fixture.newOwner, fixture.newDescriptor),
                                        () -> false)
                                .toCompletableFuture()
                                .join())
                .reservation();
    }

    private static ZLinkObjectReservationRequest actorRequest(
            String id,
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkLocationOwnerToken owner,
            byte[] creatingPayload) {
        return new ZLinkObjectReservationRequest(
                ZLinkPlacementObjectKind.ACTOR,
                ZLinkAuthorityKeyCodec.actor(id),
                "player",
                new byte[1],
                new ZLinkMeshNodeDescriptorKey("mesh", descriptor.rid()),
                1,
                owner,
                creatingPayload,
                ZLinkPlacementCapacityBundle.actor(1));
    }

    /** A member of the ended Spot owned by the Spot's (later ended) owner on the old node. */
    private static ZLinkObjectReservation endedMember(
            Fixture fixture, String id, boolean activated) {
        var actor =
                ((ZLinkObjectReserved)
                                fixture.store
                                        .reserve(
                                                actorRequest(
                                                        id,
                                                        fixture.oldDescriptor,
                                                        fixture.oldOwner,
                                                        endedMemberPayload(
                                                                fixture,
                                                                id,
                                                                ZLinkActorAuthorityPayloadCodec
                                                                        .State.CREATING)),
                                                () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .reservation();
        if (activated)
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    fixture.store
                            .commit(
                                    actor,
                                    endedMemberPayload(
                                            fixture,
                                            id,
                                            ZLinkActorAuthorityPayloadCodec.State.READY),
                                    () -> false)
                            .toCompletableFuture()
                            .join());
        return actor;
    }

    private static byte[] endedMemberPayload(
            Fixture fixture, String id, ZLinkActorAuthorityPayloadCodec.State state) {
        return new ZLinkActorAuthorityPayloadCodec()
                .encode(
                        state,
                        "player",
                        id,
                        "ended-spot",
                        fixture.reservation.objectGeneration(),
                        ZLinkSpotKind.USER.value(),
                        fixture.oldOwner.ownerId(),
                        fixture.oldOwner.leaseGeneration(),
                        "mesh",
                        fixture.oldDescriptor.rid(),
                        1);
    }

    private static ZLinkObjectReservation member(Fixture fixture, String id, boolean joined) {
        var actor =
                ((ZLinkObjectReserved)
                                fixture.store
                                        .reserve(
                                                new ZLinkObjectReservationRequest(
                                                        ZLinkPlacementObjectKind.ACTOR,
                                                        ZLinkAuthorityKeyCodec.actor(id),
                                                        "player",
                                                        new byte[1],
                                                        new ZLinkMeshNodeDescriptorKey(
                                                                "mesh",
                                                                fixture.newDescriptor.rid()),
                                                        1,
                                                        fixture.newOwner,
                                                        newActorPayload(
                                                                id,
                                                                fixture.newDescriptor,
                                                                fixture.newOwner),
                                                        ZLinkPlacementCapacityBundle.actor(1)),
                                                () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .reservation();
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                fixture.store
                        .commit(actor, memberPayload(fixture, id, joined), () -> false)
                        .toCompletableFuture()
                        .join());
        return actor;
    }

    @ParameterizedTest
    @CsvSource({"provider, true", "memory, true", "provider, false", "memory, false"})
    void relocationJoinCommitChecksTargetSpotLease(String backend, boolean live) {
        var fixture =
                fixture(
                        backend,
                        ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkServiceAuthorityPayloadCodec.State.READY);
        var actor = member(fixture, "relocation", false);
        var snapshot =
                (ZLinkAuthoritySnapshot)
                        fixture.store
                                .read(actor.authorityKey(), () -> false)
                                .toCompletableFuture()
                                .join();
        var request =
                new ZLinkAggregatePrepareRequest(
                        new java.util.UUID(0, 12),
                        1,
                        List.of(
                                new ZLinkAggregateParticipant(
                                        actor.authorityKey(),
                                        snapshot.objectGeneration(),
                                        snapshot.authorityOwnerGeneration(),
                                        snapshot.storeVersion(),
                                        ZLinkAuthorityGenerationTransition.PRESERVE,
                                        memberPayload(fixture, "relocation", true),
                                        new byte[] {'[', ']'})),
                        new ZLinkMeshNodeDescriptorKey("mesh", fixture.newDescriptor.rid()),
                        1,
                        ZLinkPlacementCapacityBundle.actor(0),
                        fixture.newOwner);
        var prepared =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        fixture.store
                                .prepareAggregate(
                                        withPreparedAttempt(request, snapshot), () -> false)
                                .toCompletableFuture()
                                .join());
        if (!live) fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        assertEquals(
                live ? ZLinkAggregateCommitResult.COMMITTED : ZLinkAggregateCommitResult.STALE,
                fixture.store
                        .commitAggregate(
                                prepared.fence(),
                                java.util.List.of(),
                                () -> false,
                                actor.authorityKey(),
                                1,
                                snapshot.storeVersion())
                        .toCompletableFuture()
                        .join());
    }

    @ParameterizedTest
    @CsvSource({
        "provider, USER_SPOT",
        "provider, INSTANCE_SPOT",
        "memory, USER_SPOT",
        "memory, INSTANCE_SPOT"
    })
    void aggregateSpotDoesNotPermitEndedOwnerRecreation(
            String backend, ZLinkPlacementObjectKind kind) {
        var fixture = fixture(backend, kind, ZLinkServiceAuthorityPayloadCodec.State.READY);
        var before =
                (ZLinkAuthoritySnapshot)
                        fixture.store.read(fixture.key, () -> false).toCompletableFuture().join();
        var request =
                new ZLinkAggregatePrepareRequest(
                        new java.util.UUID(0, 13),
                        1,
                        List.of(
                                new ZLinkAggregateParticipant(
                                        fixture.key,
                                        before.objectGeneration(),
                                        before.authorityOwnerGeneration(),
                                        before.storeVersion(),
                                        ZLinkAuthorityGenerationTransition.PRESERVE,
                                        before.payload(),
                                        new byte[] {'[', ']'})),
                        new ZLinkMeshNodeDescriptorKey("mesh", fixture.newDescriptor.rid()),
                        1,
                        ZLinkPlacementCapacityBundle.actor(0),
                        fixture.newOwner);
        assertInstanceOf(
                ZLinkAggregatePrepared.class,
                fixture.store.prepareAggregate(request, () -> false).toCompletableFuture().join());
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        assertUnavailableAndUnchanged(fixture);
    }

    @ParameterizedTest
    @CsvSource({
        "provider, USER_SPOT",
        "provider, INSTANCE_SPOT",
        "memory, USER_SPOT",
        "memory, INSTANCE_SPOT"
    })
    void committedAggregateUsesCurrentOwnerForReservationAndMembership(
            String backend, ZLinkPlacementObjectKind kind) {
        var fixture = fixture(backend, kind, ZLinkServiceAuthorityPayloadCodec.State.READY);
        var before =
                (ZLinkAuthoritySnapshot)
                        fixture.store.read(fixture.key, () -> false).toCompletableFuture().join();
        var codec = new ZLinkServiceAuthorityPayloadCodec();
        byte[] payload =
                kind == ZLinkPlacementObjectKind.USER_SPOT
                        ? codec.encodeUser(
                                ZLinkServiceAuthorityPayloadCodec.State.READY,
                                "room",
                                "ended-spot",
                                fixture.newOwner.ownerId(),
                                fixture.newOwner.leaseGeneration(),
                                "mesh",
                                fixture.newDescriptor.rid(),
                                1)
                        : codec.encodeInstance(
                                ZLinkServiceAuthorityPayloadCodec.State.READY,
                                "room",
                                "ended-spot",
                                fixture.newOwner.ownerId(),
                                fixture.newOwner.leaseGeneration(),
                                "mesh",
                                fixture.newDescriptor.rid(),
                                1);
        var request =
                new ZLinkAggregatePrepareRequest(
                        new java.util.UUID(0, 14),
                        1,
                        List.of(
                                new ZLinkAggregateParticipant(
                                        fixture.key,
                                        before.objectGeneration(),
                                        before.authorityOwnerGeneration(),
                                        before.storeVersion(),
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        payload,
                                        new byte[] {'[', ']'})),
                        new ZLinkMeshNodeDescriptorKey("mesh", fixture.newDescriptor.rid()),
                        1,
                        ZLinkPlacementCapacityBundle.spot(kind, "room", 1),
                        fixture.newOwner);
        var prepared =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        fixture.store
                                .prepareAggregate(withPreparedAttempt(request, before), () -> false)
                                .toCompletableFuture()
                                .join());
        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED,
                fixture.store
                        .commitAggregate(
                                prepared.fence(),
                                java.util.List.of(),
                                () -> false,
                                fixture.key,
                                1,
                                before.storeVersion())
                        .toCompletableFuture()
                        .join());
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        assertInstanceOf(
                ZLinkObjectAlreadyExists.class,
                fixture.store
                        .reserve(
                                request(fixture, fixture.newOwner, fixture.newDescriptor),
                                () -> false)
                        .toCompletableFuture()
                        .join());
        if (kind == ZLinkPlacementObjectKind.USER_SPOT) member(fixture, "committed-target", true);
        assertEquals(
                before.objectGeneration(),
                ((ZLinkAuthoritySnapshot)
                                fixture.store
                                        .read(fixture.key, () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .objectGeneration());
    }

    @ParameterizedTest
    @CsvSource({
        "provider, USER_SPOT",
        "provider, INSTANCE_SPOT",
        "memory, USER_SPOT",
        "memory, INSTANCE_SPOT"
    })
    void relocationSpotDoesNotPermitEndedOwnerRecreation(
            String backend, ZLinkPlacementObjectKind kind) throws Exception {
        var fixture = fixture(backend, kind, ZLinkServiceAuthorityPayloadCodec.State.READY);
        var before =
                (ZLinkAuthoritySnapshot)
                        fixture.store.read(fixture.key, () -> false).toCompletableFuture().join();
        byte[] root = relocationRoot();
        var relocation =
                new ZLinkAggregateRelocationCoordinator.Request(
                        new java.util.UUID(0, 9),
                        1,
                        2,
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        fixture.key,
                                        kind,
                                        before.objectGeneration(),
                                        before.authorityOwnerGeneration(),
                                        before.storeVersion(),
                                        ZLinkAuthorityGenerationTransition.PRESERVE,
                                        before.payload(),
                                        new byte[0])),
                        ZLinkRelocationStreamFixture.receive(root),
                        new ZLinkMeshNodeDescriptorKey("mesh", fixture.oldDescriptor.rid()),
                        1,
                        ZLinkPlacementCapacityBundle.actor(0),
                        fixture.oldOwner,
                        "1");
        byte[] payload =
                (byte[])
                        systems.zlink.framework.runtime.internal.locations
                                .ZLinkCanonicalRelocationAuthorityStateCodecTestAccess.publish(
                                before.payload(),
                                relocation,
                                ZLinkAuthorityGenerationTransition.PRESERVE);
        assertInstanceOf(
                ZLinkAuthorityStored.class,
                fixture.store
                        .compareExchange(
                                fixture.key,
                                new ZLinkAuthorityExpectFound(before.storeVersion()),
                                new ZLinkAuthorityPut(payload),
                                () -> false)
                        .toCompletableFuture()
                        .join());
        fixture.store.releaseOwnerLease(fixture.oldOwner).toCompletableFuture().join();
        assertUnavailableAndUnchanged(fixture);
    }

    private static byte[] memberPayload(Fixture fixture, String id, boolean joined) {
        return new ZLinkActorAuthorityPayloadCodec()
                .encode(
                        ZLinkActorAuthorityPayloadCodec.State.READY,
                        "player",
                        id,
                        joined ? "ended-spot" : "entry",
                        joined ? fixture.reservation.objectGeneration() : 1,
                        joined ? 2 : 1,
                        fixture.newOwner.ownerId(),
                        fixture.newOwner.leaseGeneration(),
                        "mesh",
                        fixture.newDescriptor.rid(),
                        1);
    }

    private static void assertUnavailableAndUnchanged(Fixture fixture) {
        var before =
                (ZLinkAuthoritySnapshot)
                        fixture.store.read(fixture.key, () -> false).toCompletableFuture().join();
        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                java.util.concurrent.CompletableFuture.completedFuture(fixture)
                                        .thenCompose(
                                                ignored ->
                                                        fixture.store.reserve(
                                                                request(
                                                                        fixture,
                                                                        fixture.newOwner,
                                                                        fixture.newDescriptor),
                                                                () -> false))
                                        .join());
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        var after =
                (ZLinkAuthoritySnapshot)
                        fixture.store.read(fixture.key, () -> false).toCompletableFuture().join();
        assertEquals(before.storeVersion(), after.storeVersion());
        assertArrayEquals(before.payload(), after.payload());
    }

    private static Fixture fixture(
            String backend,
            ZLinkPlacementObjectKind kind,
            ZLinkServiceAuthorityPayloadCodec.State state) {
        return fixture(backend, kind, state, 1);
    }

    private static Fixture fixture(
            String backend,
            ZLinkPlacementObjectKind kind,
            ZLinkServiceAuthorityPayloadCodec.State state,
            int actorLimit) {
        return fixture(backend, kind, state, actorLimit, ZLinkObjectMaintenancePolicyKind.DISABLED);
    }

    private static Fixture fixture(
            String backend,
            ZLinkPlacementObjectKind kind,
            ZLinkServiceAuthorityPayloadCodec.State state,
            int actorLimit,
            ZLinkObjectMaintenancePolicyKind targetPolicy) {
        ZLinkLocationRepository store =
                backend.equals("provider")
                        ? new ZLinkProviderLocationRepository(
                                new ZLinkInMemoryProviderLocationStore())
                        : new ZLinkInMemoryLocationStore();
        return fixture(store, kind, state, actorLimit, null, null, targetPolicy);
    }

    private static Fixture fixture(
            ZLinkLocationRepository store,
            ZLinkPlacementObjectKind kind,
            ZLinkServiceAuthorityPayloadCodec.State state) {
        return fixture(store, kind, state, 1);
    }

    private static void claimInitialDescriptor(
            ZLinkLocationRepository store,
            ZLinkMeshNodeDescriptor descriptor,
            AtomicLong monotonicNanos,
            Duration fencingMargin) {
        if (monotonicNanos != null) {
            var failure =
                    assertThrows(
                            RuntimeException.class,
                            () ->
                                    store.updateMeshNode(
                                                    descriptor,
                                                    systems.zlink.framework.runtime.internal
                                                            .locations.ZLinkDescriptorWriteIntent
                                                            .FixedRidNewClaim.FIXED_RID_NEW_CLAIM)
                                            .toCompletableFuture()
                                            .join());
            while (failure instanceof CompletionException && failure.getCause() != null)
                failure = (RuntimeException) failure.getCause();
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, failure).kind());
            monotonicNanos.addAndGet(fencingMargin.multipliedBy(3).toNanos());
        }
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                store.updateMeshNode(
                                descriptor,
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkDescriptorWriteIntent.FixedRidNewClaim
                                        .FIXED_RID_NEW_CLAIM)
                        .toCompletableFuture()
                        .join()
                        .status());
    }

    private static Fixture fixture(
            ZLinkLocationRepository store,
            ZLinkPlacementObjectKind kind,
            ZLinkServiceAuthorityPayloadCodec.State state,
            int actorLimit) {
        return fixture(store, kind, state, actorLimit, null, null);
    }

    private static Fixture fixture(
            ZLinkLocationRepository store,
            ZLinkPlacementObjectKind kind,
            ZLinkServiceAuthorityPayloadCodec.State state,
            int actorLimit,
            AtomicLong monotonicNanos,
            Duration fencingMargin) {
        return fixture(
                store,
                kind,
                state,
                actorLimit,
                monotonicNanos,
                fencingMargin,
                ZLinkObjectMaintenancePolicyKind.DISABLED);
    }

    private static Fixture fixture(
            ZLinkLocationRepository store,
            ZLinkPlacementObjectKind kind,
            ZLinkServiceAuthorityPayloadCodec.State state,
            int actorLimit,
            AtomicLong monotonicNanos,
            Duration fencingMargin,
            ZLinkObjectMaintenancePolicyKind targetPolicy) {
        var oldOwner =
                ((ZLinkOwnerLeaseClaimed)
                                store.claimOwnerLease("old", Duration.ofMinutes(5))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        var newOwner =
                ((ZLinkOwnerLeaseClaimed)
                                store.claimOwnerLease("new", Duration.ofMinutes(5))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        var oldDescriptor = descriptor(oldOwner, kind, actorLimit);
        var newDescriptor =
                ZLinkLocationDescriptorFixture.descriptor(
                        newOwner, newOwner.ownerId(), kind, 1, targetPolicy);
        claimInitialDescriptor(store, oldDescriptor, monotonicNanos, fencingMargin);
        claimInitialDescriptor(store, newDescriptor, monotonicNanos, fencingMargin);
        String key = ZLinkAuthorityKeyCodec.spot("ended-spot");
        var initial =
                new Fixture(
                        store, kind, key, oldOwner, newOwner, oldDescriptor, newDescriptor, null);
        var reservation =
                ((ZLinkObjectReserved)
                                store.reserve(
                                                request(initial, oldOwner, oldDescriptor),
                                                () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .reservation();
        byte[] payload = spotPayload(kind, "ended-spot", oldOwner, oldDescriptor, state);
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                store.commit(reservation, payload, () -> false).toCompletableFuture().join());
        return new Fixture(
                store, kind, key, oldOwner, newOwner, oldDescriptor, newDescriptor, reservation);
    }

    private static byte[] spotPayload(
            ZLinkPlacementObjectKind kind,
            String id,
            ZLinkLocationOwnerToken owner,
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkServiceAuthorityPayloadCodec.State state) {
        var codec = new ZLinkServiceAuthorityPayloadCodec();
        return kind == ZLinkPlacementObjectKind.USER_SPOT
                ? codec.encodeUser(
                        state,
                        "room",
                        id,
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        "mesh",
                        descriptor.rid(),
                        1)
                : codec.encodeInstance(
                        state,
                        "room",
                        id,
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        "mesh",
                        descriptor.rid(),
                        1);
    }

    private static byte[] newActorPayload(
            String id, ZLinkMeshNodeDescriptor descriptor, ZLinkLocationOwnerToken owner) {
        return new ZLinkActorAuthorityPayloadCodec()
                .encode(
                        ZLinkActorAuthorityPayloadCodec.State.CREATING,
                        "player",
                        id,
                        "entry",
                        1,
                        ZLinkSpotKind.ENTRY.value(),
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        "mesh",
                        descriptor.rid(),
                        1);
    }

    private static ZLinkObjectReservationRequest request(
            Fixture fixture, ZLinkLocationOwnerToken owner, ZLinkMeshNodeDescriptor descriptor) {
        return new ZLinkObjectReservationRequest(
                fixture.kind,
                fixture.key,
                "room",
                fixture.kind == ZLinkPlacementObjectKind.INSTANCE_SPOT ? new byte[0] : new byte[1],
                fixture.kind == ZLinkPlacementObjectKind.INSTANCE_SPOT
                        ? new ZLinkObjectReservationRequest.InstanceActivationContent(
                                "intent", new byte[32], 1)
                        : null,
                new ZLinkMeshNodeDescriptorKey("mesh", descriptor.rid()),
                1,
                owner,
                spotPayload(
                        fixture.kind,
                        ZLinkAuthorityKeyCodec.decode(fixture.key).id(),
                        owner,
                        descriptor,
                        ZLinkServiceAuthorityPayloadCodec.State.CREATING),
                ZLinkPlacementCapacityBundle.spot(fixture.kind, "room", 1));
    }

    private static ZLinkMeshNodeDescriptor descriptor(
            ZLinkLocationOwnerToken owner, ZLinkPlacementObjectKind kind, int actorLimit) {
        return ZLinkLocationDescriptorFixture.descriptor(owner, owner.ownerId(), kind, actorLimit);
    }

    private static final class MembershipClock extends Clock {
        private Instant now = Instant.now();

        @Override
        public ZoneId getZone() {
            return ZoneId.of("UTC");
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

    private record Fixture(
            ZLinkLocationRepository store,
            ZLinkPlacementObjectKind kind,
            String key,
            ZLinkLocationOwnerToken oldOwner,
            ZLinkLocationOwnerToken newOwner,
            ZLinkMeshNodeDescriptor oldDescriptor,
            ZLinkMeshNodeDescriptor newDescriptor,
            ZLinkObjectReservation reservation) {}
}
