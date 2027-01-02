/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorRelocationAdapter;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.monitoring.ZLinkMeshNodeSnapshot;
import systems.zlink.framework.monitoring.ZLinkObservedStatus;
import systems.zlink.framework.monitoring.ZLinkPeerState;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.spots.*;
import systems.zlink.framework.testing.ZLinkMonotonicClock;
import systems.zlink.framework.testing.ZLinkTestCreationOperations;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

final class ZLinkEndedOwnerRecreationTest {
    private static final String MESH = "mesh";
    private static final String ACTOR_TYPE = "player";
    private static final String USER_TYPE = "room";
    private static final String INSTANCE_TYPE = "inst";
    private static final String ACTOR_ID = "ended-actor";
    private static final String SPOT_ID = "ended-user-spot";
    private static final String INSTANCE_ID = "ended-full-instance";
    private static final RoutingId OLD_RID = RoutingId.from("old-owner-node");
    private static final RoutingId TARGET_RID = RoutingId.from("new-owner-node");
    private static final Duration RELEASE_WAIT = Duration.ofSeconds(1);
    private static final AtomicInteger FACTORIES = new AtomicInteger();

    @ParameterizedTest
    @CsvSource({
        "provider, DISABLED, false, false",
        "provider, DISABLED, false, true",
        "provider, DISABLED, true, false",
        "provider, DISABLED, true, true",
        "provider, RECREATE, false, false",
        "provider, RECREATE, false, true",
        "provider, RECREATE, true, false",
        "provider, RECREATE, true, true",
        "provider, SNAPSHOT, false, false",
        "provider, SNAPSHOT, false, true",
        "provider, SNAPSHOT, true, false",
        "provider, SNAPSHOT, true, true",
        "memory, DISABLED, false, false",
        "memory, DISABLED, false, true",
        "memory, DISABLED, true, false",
        "memory, DISABLED, true, true",
        "memory, RECREATE, false, false",
        "memory, RECREATE, false, true",
        "memory, RECREATE, true, false",
        "memory, RECREATE, true, true",
        "memory, SNAPSHOT, false, false",
        "memory, SNAPSHOT, false, true",
        "memory, SNAPSHOT, true, false",
        "memory, SNAPSHOT, true, true"
    })
    void endedActorRecreatesUnderEveryPolicyAndWaitDoesNotSpin(
            String backend,
            ZLinkObjectMaintenancePolicyKind policy,
            boolean getOrCreate,
            boolean fromClientNode)
            throws Exception {
        var monotonicNanos = new AtomicLong();
        var clock = new ZLinkMonotonicClock(Instant.now(), monotonicNanos::get);
        var raw = rawStore(backend, clock);
        var authorityKey = ZLinkAuthorityKeyCodec.actor(ACTOR_ID);
        var storeKey = ZLinkAuthorityKeyCodec.storeKey(authorityKey);
        var counting = new CountingStore(raw, storeKey);
        var repo = new ZLinkProviderLocationRepository(counting, monotonicNanos::get, RELEASE_WAIT);
        var oldGen = seedEndedActor(repo, authorityKey);

        FACTORIES.set(0);
        try (var server = startServer(counting, monotonicNanos, TARGET_RID, policy, 0, false);
                var client = fromClientNode ? startClient(counting, monotonicNanos) : null) {
            if (client != null) awaitTargetPeer(client, TARGET_RID);
            var caller = client == null ? server : client;

            var before =
                    (ZLinkAuthoritySnapshot)
                            repo.read(authorityKey, () -> false)
                                    .toCompletableFuture()
                                    .get(10, TimeUnit.SECONDS);
            counting.targetReads.set(0);
            int reads =
                    assertReleaseWait(
                            () -> submitActorCreation(caller, getOrCreate),
                            counting.targetReads,
                            repo,
                            authorityKey,
                            before,
                            "Actor creation during release wait");
            assertTrue(reads <= 2, "Expected bounded reads during release wait, got: " + reads);

            monotonicNanos.addAndGet(RELEASE_WAIT.toNanos());
            submitActorCreation(caller, getOrCreate).get(10, TimeUnit.SECONDS);

            var current =
                    (ZLinkAuthoritySnapshot)
                            repo.read(authorityKey, () -> false)
                                    .toCompletableFuture()
                                    .get(10, TimeUnit.SECONDS);
            assertTrue(current.objectGeneration() > oldGen);
            assertEquals(TARGET_RID, current.allocation().descriptor().rid());
            assertEquals(1, FACTORIES.get());
        }
    }

    @ParameterizedTest
    @CsvSource({"provider, false", "provider, true", "memory, false", "memory, true"})
    void endedPerActorUserSpotRecreatesAfterReleaseWait(String backend, boolean fromClientNode)
            throws Exception {
        var monotonicNanos = new AtomicLong();
        var clock = new ZLinkMonotonicClock(Instant.now(), monotonicNanos::get);
        var raw = rawStore(backend, clock);
        var authorityKey = ZLinkAuthorityKeyCodec.spot(SPOT_ID);
        var storeKey = ZLinkAuthorityKeyCodec.storeKey(authorityKey);
        var counting = new CountingStore(raw, storeKey);
        var repo = new ZLinkProviderLocationRepository(counting, monotonicNanos::get, RELEASE_WAIT);
        var oldGen =
                seedEndedSpot(
                        repo,
                        ZLinkPlacementObjectKind.USER_SPOT,
                        USER_TYPE,
                        SPOT_ID,
                        OLD_RID,
                        0,
                        false);

        FACTORIES.set(0);
        try (var server =
                        startServer(
                                counting,
                                monotonicNanos,
                                TARGET_RID,
                                ZLinkObjectMaintenancePolicyKind.RECREATE,
                                0,
                                true);
                var client = fromClientNode ? startClient(counting, monotonicNanos) : null) {
            if (client != null) awaitTargetPeer(client, TARGET_RID);
            var caller = client == null ? server : client;

            var before =
                    (ZLinkAuthoritySnapshot)
                            repo.read(authorityKey, () -> false)
                                    .toCompletableFuture()
                                    .get(10, TimeUnit.SECONDS);
            counting.targetReads.set(0);
            int reads =
                    assertReleaseWait(
                            () ->
                                    caller.spotManager()
                                            .getOrCreate(SPOT_ID, USER_TYPE)
                                            .inMesh(MESH)
                                            .submit()
                                            .toCompletableFuture(),
                            counting.targetReads,
                            repo,
                            authorityKey,
                            before,
                            "PerActor User Spot creation during release wait");
            assertTrue(reads <= 2, "Expected bounded reads during release wait, got: " + reads);

            monotonicNanos.addAndGet(RELEASE_WAIT.toNanos());
            caller.spotManager()
                    .getOrCreate(SPOT_ID, USER_TYPE)
                    .inMesh(MESH)
                    .submit()
                    .toCompletableFuture()
                    .get(10, TimeUnit.SECONDS);

            var current =
                    (ZLinkAuthoritySnapshot)
                            repo.read(authorityKey, () -> false)
                                    .toCompletableFuture()
                                    .get(10, TimeUnit.SECONDS);
            assertTrue(current.objectGeneration() > oldGen);
            assertEquals(TARGET_RID, current.allocation().descriptor().rid());
            assertEquals(1, FACTORIES.get());
        }
    }

    @Test
    void fullInstanceHostThatRestartsRecreatesItsEndedSpot() throws Exception {
        var monotonicNanos = new AtomicLong();
        var clock = new ZLinkMonotonicClock(Instant.now(), monotonicNanos::get);
        var raw =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        clock);
        var authorityKey = ZLinkAuthorityKeyCodec.spot(INSTANCE_ID);
        var storeKey = ZLinkAuthorityKeyCodec.storeKey(authorityKey);
        var counting = new CountingStore(raw, storeKey);
        var repo = new ZLinkProviderLocationRepository(counting, monotonicNanos::get, RELEASE_WAIT);
        var oldGen =
                seedEndedSpot(
                        repo,
                        ZLinkPlacementObjectKind.INSTANCE_SPOT,
                        INSTANCE_TYPE,
                        INSTANCE_ID,
                        OLD_RID,
                        1,
                        true);

        FACTORIES.set(0);
        try (var restarted =
                        startServer(
                                counting,
                                monotonicNanos,
                                OLD_RID,
                                ZLinkObjectMaintenancePolicyKind.DISABLED,
                                1,
                                false);
                var client = startClient(counting, monotonicNanos)) {
            awaitTargetPeer(client, OLD_RID);

            counting.targetReads.set(0);
            var waitFailure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    client.route()
                                            .requestToSpot(INSTANCE_ID, new Probe("wait"))
                                            .instanceSpot(INSTANCE_TYPE)
                                            .inMesh(MESH)
                                            .timeout(Duration.ofSeconds(10))
                                            .submit(Reply.class)
                                            .toCompletableFuture()
                                            .get(10, TimeUnit.SECONDS));
            var unavailable =
                    assertInstanceOf(ZLinkFrameworkException.class, waitFailure.getCause());
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, unavailable.kind());
            assertEquals(0, FACTORIES.get());
            assertTrue(
                    counting.targetReads.get() >= 2,
                    "Expected target to observe ended authority, reads="
                            + counting.targetReads.get());

            monotonicNanos.addAndGet(RELEASE_WAIT.toNanos());
            var reply =
                    client.route()
                            .requestToSpot(INSTANCE_ID, new Probe("after"))
                            .instanceSpot(INSTANCE_TYPE)
                            .inMesh(MESH)
                            .timeout(Duration.ofSeconds(10))
                            .submit(Reply.class)
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS);
            assertTrue(reply.generation() > oldGen);
            assertEquals(1, FACTORIES.get());
        }
    }

    private static CompletableFuture<?> submitActorCreation(
            ZLinkFrameworkRuntime caller, boolean getOrCreate) {
        if (getOrCreate) {
            return caller.actorManager()
                    .getOrCreate(ACTOR_ID, ACTOR_TYPE)
                    .inMesh(MESH)
                    .timeout(Duration.ofSeconds(5))
                    .submit()
                    .toCompletableFuture();
        }
        return caller.actorManager()
                .create(ACTOR_ID, ACTOR_TYPE)
                .inMesh(MESH)
                .timeout(Duration.ofSeconds(5))
                .submit()
                .toCompletableFuture();
    }

    @Test
    void loserOfConcurrentEndedAuthorityReleaseWaitsThenObservesWinner() throws Exception {
        var monotonicNanos = new AtomicLong();
        var clock = new ZLinkMonotonicClock(Instant.now(), monotonicNanos::get);
        var raw =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        clock);
        var authorityKey = ZLinkAuthorityKeyCodec.actor(ACTOR_ID);
        var storeKey = ZLinkAuthorityKeyCodec.storeKey(authorityKey);
        var repo = new ZLinkProviderLocationRepository(raw, monotonicNanos::get, RELEASE_WAIT);
        var oldGen = seedEndedActor(repo, authorityKey);
        var loserStore = new HeldReleaseReadStore(raw, storeKey);

        FACTORIES.set(0);
        try (var server =
                        startServer(
                                raw,
                                monotonicNanos,
                                TARGET_RID,
                                ZLinkObjectMaintenancePolicyKind.DISABLED,
                                0,
                                false);
                var winner = startClient(raw, monotonicNanos, RoutingId.from("winner-client"));
                var loser =
                        startClient(loserStore, monotonicNanos, RoutingId.from("loser-client"))) {
            awaitTargetPeer(winner, TARGET_RID);
            awaitTargetPeer(loser, TARGET_RID);

            var before =
                    (ZLinkAuthoritySnapshot)
                            repo.read(authorityKey, () -> false)
                                    .toCompletableFuture()
                                    .get(10, TimeUnit.SECONDS);
            // Record the initial invalid-owner observation on winner before advancing past the
            // wait.
            assertReleaseWait(
                    () -> submitActorCreation(winner, true),
                    new AtomicInteger(),
                    repo,
                    authorityKey,
                    before,
                    "Initial release wait observation for winner");
            monotonicNanos.addAndGet(RELEASE_WAIT.toNanos());

            loserStore.armHold();
            var loserCall = submitActorCreation(loser, true);
            loserStore.enteredHeldRead.get(10, TimeUnit.SECONDS);

            submitActorCreation(winner, true).get(10, TimeUnit.SECONDS);
            var afterWinner =
                    raw.read(storeKey, () -> false).toCompletableFuture().get(10, TimeUnit.SECONDS);
            var winnerSnapshot =
                    (ZLinkAuthoritySnapshot)
                            repo.read(authorityKey, () -> false)
                                    .toCompletableFuture()
                                    .get(10, TimeUnit.SECONDS);
            assertTrue(winnerSnapshot.objectGeneration() > oldGen);

            loserStore.readsAfterRelease.set(0);
            loserStore.trackAfterRelease = true;
            long released = System.nanoTime();
            loserStore.heldRead.complete(afterWinner);

            var loserResult = loserCall.get(10, TimeUnit.SECONDS);
            assertInstanceOf(ZLinkActorCreateResult.Existing.class, loserResult);
            assertTrue(
                    loserStore.readsAfterRelease.get() >= 1,
                    "Expected loser to re-read authority after waiting");
            assertTrue(
                    loserStore.firstReadAfterRelease - released
                            >= TimeUnit.MILLISECONDS.toNanos(10),
                    "A losing release attempt must wait before reading the authority again");
            assertEquals(1, FACTORIES.get());
        } finally {
            loserStore.heldRead.completeExceptionally(new AssertionError("test finished"));
        }
    }

    @Test
    void cancelledLoserOfEndedAuthorityReleaseStopsWithoutFurtherReadOrRelease() throws Exception {
        var monotonicNanos = new AtomicLong();
        var clock = new ZLinkMonotonicClock(Instant.now(), monotonicNanos::get);
        var raw =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        clock);
        var authorityKey = ZLinkAuthorityKeyCodec.actor(ACTOR_ID);
        var storeKey = ZLinkAuthorityKeyCodec.storeKey(authorityKey);
        var repo = new ZLinkProviderLocationRepository(raw, monotonicNanos::get, RELEASE_WAIT);
        var oldGen = seedEndedActor(repo, authorityKey);
        var loserStore = new HeldReleaseReadStore(raw, storeKey);

        FACTORIES.set(0);
        try (var server =
                        startServer(
                                raw,
                                monotonicNanos,
                                TARGET_RID,
                                ZLinkObjectMaintenancePolicyKind.DISABLED,
                                0,
                                false);
                var loser =
                        startClient(loserStore, monotonicNanos, RoutingId.from("loser-cancel"))) {
            awaitTargetPeer(loser, TARGET_RID);

            var before =
                    (ZLinkAuthoritySnapshot)
                            repo.read(authorityKey, () -> false)
                                    .toCompletableFuture()
                                    .get(10, TimeUnit.SECONDS);
            assertReleaseWait(
                    () -> submitActorCreation(loser, true),
                    new AtomicInteger(),
                    repo,
                    authorityKey,
                    before,
                    "Initial release wait observation for loser");
            monotonicNanos.addAndGet(RELEASE_WAIT.toNanos());
            loserStore.armHold();

            var loserCall = submitActorCreation(loser, true);
            loserStore.enteredHeldRead.get(10, TimeUnit.SECONDS);

            var bumped = bumpAuthorityVersion(raw, storeKey);

            loserStore.readsAfterRelease.set(0);
            loserStore.writesAfterRelease.set(0);
            loserStore.trackAfterRelease = true;
            loserCall.cancel(true);
            loserStore.heldRead.complete(bumped);
            assertThrows(CancellationException.class, () -> loserCall.get(10, TimeUnit.SECONDS));
            awaitDelayedTurn();

            assertEquals(0, loserStore.readsAfterRelease.get());
            assertEquals(0, loserStore.writesAfterRelease.get());
            var remaining =
                    (ZLinkAuthoritySnapshot)
                            repo.read(authorityKey, () -> false)
                                    .toCompletableFuture()
                                    .get(10, TimeUnit.SECONDS);
            assertEquals(oldGen, remaining.objectGeneration());
            assertEquals(bumped.value().version().value(), remaining.storeVersion());
            assertEquals(0, FACTORIES.get());
        } finally {
            loserStore.heldRead.completeExceptionally(new AssertionError("test finished"));
        }
    }

    @Test
    void cancelledUserSpotGetOrCreateStopsWithoutFurtherReadOrRelease() throws Exception {
        var monotonicNanos = new AtomicLong();
        var clock = new ZLinkMonotonicClock(Instant.now(), monotonicNanos::get);
        var raw =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        clock);
        var authorityKey = ZLinkAuthorityKeyCodec.spot(SPOT_ID);
        var storeKey = ZLinkAuthorityKeyCodec.storeKey(authorityKey);
        var repo = new ZLinkProviderLocationRepository(raw, monotonicNanos::get, RELEASE_WAIT);
        var oldGen =
                seedEndedSpot(
                        repo,
                        ZLinkPlacementObjectKind.USER_SPOT,
                        USER_TYPE,
                        SPOT_ID,
                        OLD_RID,
                        0,
                        false);
        var loserStore = new HeldReleaseReadStore(raw, storeKey);

        FACTORIES.set(0);
        try (var server =
                        startServer(
                                raw,
                                monotonicNanos,
                                TARGET_RID,
                                ZLinkObjectMaintenancePolicyKind.RECREATE,
                                0,
                                true);
                var loser =
                        startClient(loserStore, monotonicNanos, RoutingId.from("spot-cancel"))) {
            awaitTargetPeer(loser, TARGET_RID);

            var before =
                    (ZLinkAuthoritySnapshot)
                            repo.read(authorityKey, () -> false)
                                    .toCompletableFuture()
                                    .get(10, TimeUnit.SECONDS);
            assertReleaseWait(
                    () ->
                            loser.spotManager()
                                    .getOrCreate(SPOT_ID, USER_TYPE)
                                    .inMesh(MESH)
                                    .timeout(Duration.ofSeconds(5))
                                    .submit()
                                    .toCompletableFuture(),
                    new AtomicInteger(),
                    repo,
                    authorityKey,
                    before,
                    "Initial release wait observation for User Spot");
            monotonicNanos.addAndGet(RELEASE_WAIT.toNanos());
            loserStore.armHold();

            var call =
                    loser.spotManager()
                            .getOrCreate(SPOT_ID, USER_TYPE)
                            .inMesh(MESH)
                            .timeout(Duration.ofSeconds(5))
                            .submit()
                            .toCompletableFuture();
            loserStore.enteredHeldRead.get(10, TimeUnit.SECONDS);

            var bumped = bumpAuthorityVersion(raw, storeKey);
            loserStore.readsAfterRelease.set(0);
            loserStore.writesAfterRelease.set(0);
            loserStore.trackAfterRelease = true;
            call.cancel(true);
            loserStore.heldRead.complete(bumped);
            assertThrows(CancellationException.class, () -> call.get(10, TimeUnit.SECONDS));
            awaitDelayedTurn();

            assertEquals(0, loserStore.readsAfterRelease.get());
            assertEquals(0, loserStore.writesAfterRelease.get());
            var remaining =
                    (ZLinkAuthoritySnapshot)
                            repo.read(authorityKey, () -> false)
                                    .toCompletableFuture()
                                    .get(10, TimeUnit.SECONDS);
            assertEquals(oldGen, remaining.objectGeneration());
            assertEquals(bumped.value().version().value(), remaining.storeVersion());
            assertEquals(0, FACTORIES.get());
        } finally {
            loserStore.heldRead.completeExceptionally(new AssertionError("test finished"));
        }
    }

    @Test
    void cancelledInstanceSpotRequestStopsWaitingOnSameVersion() throws Exception {
        var monotonicNanos = new AtomicLong();
        var clock = new ZLinkMonotonicClock(Instant.now(), monotonicNanos::get);
        var raw =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        clock);
        var authorityKey = ZLinkAuthorityKeyCodec.spot(INSTANCE_ID);
        var storeKey = ZLinkAuthorityKeyCodec.storeKey(authorityKey);
        var repo = new ZLinkProviderLocationRepository(raw, monotonicNanos::get, RELEASE_WAIT);
        seedPendingInstanceSpot(repo, INSTANCE_ID, OLD_RID);
        var pendingRaw =
                (ZLinkStoreReadFound)
                        raw.read(storeKey, () -> false)
                                .toCompletableFuture()
                                .get(10, TimeUnit.SECONDS);
        var clientStore = new HeldReleaseReadStore(raw, storeKey);

        FACTORIES.set(0);
        try (var client =
                startClient(clientStore, monotonicNanos, RoutingId.from("instance-cancel"))) {
            clientStore.armHold();
            var call =
                    client.route()
                            .requestToSpot(INSTANCE_ID, new Probe("cancel"))
                            .instanceSpot(INSTANCE_TYPE)
                            .inMesh(MESH)
                            .timeout(Duration.ofSeconds(5))
                            .submit(Reply.class)
                            .toCompletableFuture();
            clientStore.enteredHeldRead.get(10, TimeUnit.SECONDS);

            clientStore.readsAfterRelease.set(0);
            clientStore.writesAfterRelease.set(0);
            clientStore.trackAfterRelease = true;
            call.cancel(true);
            clientStore.heldRead.complete(pendingRaw);
            assertThrows(CancellationException.class, () -> call.get(10, TimeUnit.SECONDS));
            awaitDelayedTurn();

            assertEquals(0, clientStore.readsAfterRelease.get());
            assertEquals(0, clientStore.writesAfterRelease.get());
            assertEquals(0, FACTORIES.get());
        } finally {
            clientStore.heldRead.completeExceptionally(new AssertionError("test finished"));
        }
    }

    private static void seedPendingInstanceSpot(
            ZLinkLocationRepository repo, String spotId, RoutingId rid) {
        var key = ZLinkAuthorityKeyCodec.spot(spotId);
        var owner =
                ((ZLinkOwnerLeaseClaimed)
                                repo.claimOwnerLease(
                                                "pending-instance-owner", Duration.ofMinutes(5))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        var descriptor =
                new ZLinkMeshNodeDescriptor(
                        MESH,
                        rid,
                        1,
                        1,
                        "tcp://127.0.0.1:7100",
                        Map.of(),
                        1,
                        List.of(
                                new ZLinkObjectCapability(
                                        ZLinkPlacementObjectKind.INSTANCE_SPOT,
                                        INSTANCE_TYPE,
                                        ZLinkObjectMaintenancePolicyKind.DISABLED,
                                        false,
                                        1)),
                        ZLinkMeshNodeObjectRole.SERVER,
                        Optional.of("old-entry"),
                        100,
                        new ZLinkPlacementCapacity(
                                new ZLinkCapacityUsage(0, 0, 0),
                                new ZLinkCapacityUsage(0, 0, 1),
                                List.of()),
                        new ZLinkActivationConcurrency(0, 64),
                        Optional.empty(),
                        ZLinkFrameworkRuntimeState.SERVING,
                        "security",
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        Instant.now());
        repo.updateMeshNode(
                        descriptor, ZLinkDescriptorWriteIntent.FixedRidNewClaim.FIXED_RID_NEW_CLAIM)
                .toCompletableFuture()
                .join();
        var codec = new ZLinkServiceAuthorityPayloadCodec();
        byte[] creating =
                codec.encodeInstance(
                        ZLinkServiceAuthorityPayloadCodec.State.CREATING,
                        INSTANCE_TYPE,
                        spotId,
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        MESH,
                        rid,
                        1);
        assertInstanceOf(
                ZLinkObjectReserved.class,
                repo.reserve(
                                new ZLinkObjectReservationRequest(
                                        ZLinkPlacementObjectKind.INSTANCE_SPOT,
                                        key,
                                        INSTANCE_TYPE,
                                        ZLinkTestCreationOperations.forKind(
                                                ZLinkPlacementObjectKind.INSTANCE_SPOT),
                                        new ZLinkMeshNodeDescriptorKey(MESH, rid),
                                        1,
                                        owner,
                                        creating,
                                        ZLinkPlacementCapacityBundle.spot(
                                                ZLinkPlacementObjectKind.INSTANCE_SPOT,
                                                INSTANCE_TYPE,
                                                1)),
                                () -> false)
                        .toCompletableFuture()
                        .join());
        repo.removeMeshNode(new ZLinkMeshNodeDescriptorKey(MESH, rid), owner)
                .toCompletableFuture()
                .join();
        repo.releaseOwnerLease(owner).toCompletableFuture().join();
    }

    private static ZLinkStoreReadFound bumpAuthorityVersion(
            ZLinkLocationStore raw, ZLinkStoreKey storeKey) throws Exception {
        var current =
                (ZLinkStoreReadFound)
                        raw.read(storeKey, () -> false)
                                .toCompletableFuture()
                                .get(10, TimeUnit.SECONDS);
        var write =
                raw.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(
                                                new ZLinkStoreVersionCondition(
                                                        storeKey, current.value().version())),
                                        List.of(
                                                new ZLinkStorePut(
                                                        storeKey, current.value().bytes(), null))),
                                () -> false)
                        .toCompletableFuture()
                        .get(10, TimeUnit.SECONDS);
        assertInstanceOf(ZLinkStoreWriteApplied.class, write);
        var bumped =
                (ZLinkStoreReadFound)
                        raw.read(storeKey, () -> false)
                                .toCompletableFuture()
                                .get(10, TimeUnit.SECONDS);
        assertNotEquals(current.value().version().value(), bumped.value().version().value());
        return bumped;
    }

    private static void awaitDelayedTurn() throws Exception {
        CompletableFuture.runAsync(
                        () -> {},
                        ZLinkExecutionSubmission.delayedExecutor(30, TimeUnit.MILLISECONDS))
                .get(10, TimeUnit.SECONDS);
    }

    private static int assertReleaseWait(
            Supplier<? extends CompletableFuture<?>> call,
            AtomicInteger targetReads,
            ZLinkLocationRepository repo,
            String authorityKey,
            ZLinkAuthoritySnapshot before,
            String label)
            throws Exception {
        var failure =
                assertThrows(
                        ExecutionException.class,
                        () -> call.get().get(10, TimeUnit.SECONDS),
                        label);
        int reads = targetReads.get();
        var unavailable = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
        assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, unavailable.kind());
        assertEquals(0, FACTORIES.get());
        var after =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        repo.read(authorityKey, () -> false)
                                .toCompletableFuture()
                                .get(10, TimeUnit.SECONDS));
        assertEquals(before.objectGeneration(), after.objectGeneration());
        assertEquals(before.storeVersion(), after.storeVersion());
        return reads;
    }

    private static ZLinkLocationStore rawStore(String backend, ZLinkMonotonicClock clock) {
        return backend.equals("memory")
                ? new ZLinkInMemoryLocationRepository(clock)
                : systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        clock);
    }

    private static long seedEndedActor(ZLinkLocationRepository repo, String key) {
        var owner =
                ((ZLinkOwnerLeaseClaimed)
                                repo.claimOwnerLease("ended-actor-owner", Duration.ofMinutes(5))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        var descriptor =
                new ZLinkMeshNodeDescriptor(
                        MESH,
                        OLD_RID,
                        1,
                        1,
                        "tcp://127.0.0.1:7100",
                        Map.of(),
                        1,
                        List.of(
                                new ZLinkObjectCapability(
                                        ZLinkPlacementObjectKind.ACTOR,
                                        ACTOR_TYPE,
                                        ZLinkObjectMaintenancePolicyKind.DISABLED,
                                        false,
                                        0,
                                        true)),
                        ZLinkMeshNodeObjectRole.SERVER,
                        Optional.of("old-entry"),
                        100,
                        new ZLinkPlacementCapacity(
                                new ZLinkCapacityUsage(0, 0, 0),
                                new ZLinkCapacityUsage(0, 0, 0),
                                List.of()),
                        new ZLinkActivationConcurrency(0, 64),
                        Optional.empty(),
                        ZLinkFrameworkRuntimeState.SERVING,
                        "security",
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        Instant.now());
        repo.updateMeshNode(
                        descriptor, ZLinkDescriptorWriteIntent.FixedRidNewClaim.FIXED_RID_NEW_CLAIM)
                .toCompletableFuture()
                .join();
        var codec = new ZLinkActorAuthorityPayloadCodec();
        var reservation =
                ((ZLinkObjectReserved)
                                repo.reserve(
                                                new ZLinkObjectReservationRequest(
                                                        ZLinkPlacementObjectKind.ACTOR,
                                                        key,
                                                        ACTOR_TYPE,
                                                        ZLinkTestCreationOperations.next(),
                                                        new ZLinkMeshNodeDescriptorKey(
                                                                MESH, OLD_RID),
                                                        1,
                                                        owner,
                                                        codec.encode(
                                                                ZLinkActorAuthorityPayloadCodec
                                                                        .State.CREATING,
                                                                ACTOR_TYPE,
                                                                ACTOR_ID,
                                                                "old-entry",
                                                                1,
                                                                1,
                                                                owner.ownerId(),
                                                                owner.leaseGeneration(),
                                                                MESH,
                                                                OLD_RID,
                                                                1),
                                                        ZLinkPlacementCapacityBundle.actor(1)),
                                                () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .reservation();
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repo.commit(
                                reservation,
                                codec.encode(
                                        ZLinkActorAuthorityPayloadCodec.State.READY,
                                        ACTOR_TYPE,
                                        ACTOR_ID,
                                        "old-entry",
                                        1,
                                        1,
                                        owner.ownerId(),
                                        owner.leaseGeneration(),
                                        MESH,
                                        OLD_RID,
                                        1),
                                () -> false)
                        .toCompletableFuture()
                        .join());
        repo.releaseOwnerLease(owner).toCompletableFuture().join();
        return reservation.objectGeneration();
    }

    private static long seedEndedSpot(
            ZLinkLocationRepository repo,
            ZLinkPlacementObjectKind kind,
            String stableType,
            String spotId,
            RoutingId rid,
            int spotLimit,
            boolean removeDescriptor) {
        var key = ZLinkAuthorityKeyCodec.spot(spotId);
        var owner =
                ((ZLinkOwnerLeaseClaimed)
                                repo.claimOwnerLease("ended-spot-owner", Duration.ofMinutes(5))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        var descriptor =
                new ZLinkMeshNodeDescriptor(
                        MESH,
                        rid,
                        1,
                        1,
                        "tcp://127.0.0.1:7100",
                        Map.of(),
                        1,
                        List.of(
                                new ZLinkObjectCapability(
                                        kind,
                                        stableType,
                                        ZLinkObjectMaintenancePolicyKind.RECREATE,
                                        false,
                                        spotLimit)),
                        ZLinkMeshNodeObjectRole.SERVER,
                        Optional.of("old-entry"),
                        100,
                        new ZLinkPlacementCapacity(
                                new ZLinkCapacityUsage(0, 0, 0),
                                new ZLinkCapacityUsage(0, 0, spotLimit),
                                List.of()),
                        new ZLinkActivationConcurrency(0, 64),
                        Optional.empty(),
                        ZLinkFrameworkRuntimeState.SERVING,
                        "security",
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        Instant.now());
        repo.updateMeshNode(
                        descriptor, ZLinkDescriptorWriteIntent.FixedRidNewClaim.FIXED_RID_NEW_CLAIM)
                .toCompletableFuture()
                .join();
        var codec = new ZLinkServiceAuthorityPayloadCodec();
        byte[] creating =
                kind == ZLinkPlacementObjectKind.USER_SPOT
                        ? codec.encodeUser(
                                ZLinkServiceAuthorityPayloadCodec.State.CREATING,
                                stableType,
                                spotId,
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                MESH,
                                rid,
                                1)
                        : codec.encodeInstance(
                                ZLinkServiceAuthorityPayloadCodec.State.CREATING,
                                stableType,
                                spotId,
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                MESH,
                                rid,
                                1);
        byte[] ready =
                kind == ZLinkPlacementObjectKind.USER_SPOT
                        ? codec.encodeUser(
                                ZLinkServiceAuthorityPayloadCodec.State.READY,
                                stableType,
                                spotId,
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                MESH,
                                rid,
                                1)
                        : codec.encodeInstance(
                                ZLinkServiceAuthorityPayloadCodec.State.READY,
                                stableType,
                                spotId,
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                MESH,
                                rid,
                                1);
        var reservation =
                ((ZLinkObjectReserved)
                                repo.reserve(
                                                new ZLinkObjectReservationRequest(
                                                        kind,
                                                        key,
                                                        stableType,
                                                        ZLinkTestCreationOperations.forKind(kind),
                                                        new ZLinkMeshNodeDescriptorKey(MESH, rid),
                                                        1,
                                                        owner,
                                                        creating,
                                                        ZLinkPlacementCapacityBundle.spot(
                                                                kind, stableType, 1)),
                                                () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .reservation();
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repo.commit(reservation, ready, () -> false).toCompletableFuture().join());
        if (removeDescriptor) {
            repo.removeMeshNode(new ZLinkMeshNodeDescriptorKey(MESH, rid), owner)
                    .toCompletableFuture()
                    .join();
        }
        repo.releaseOwnerLease(owner).toCompletableFuture().join();
        return reservation.objectGeneration();
    }

    private static ZLinkFrameworkRuntime startServer(
            ZLinkLocationStore store,
            AtomicLong monotonicNanos,
            RoutingId rid,
            ZLinkObjectMaintenancePolicyKind policy,
            int instanceLimit,
            boolean perActorUserSpot)
            throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        var mesh = options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0").setRoutingId(rid);
        if (instanceLimit > 0) {
            mesh.setSpotCapacity(instanceLimit);
        }
        var server = mesh.objects().server().addEntrySpot(Entry.class);
        server.addActorFactory(
                ACTOR_TYPE,
                Player.class,
                PlayerFactory.class,
                factory -> {
                    switch (policy) {
                        case DISABLED -> factory.disableRelocation();
                        case RECREATE -> factory.recreateOnRelocation();
                        case SNAPSHOT -> factory.preserveStateWith(PlayerState.class);
                        default ->
                                throw new IllegalArgumentException("Unexpected policy: " + policy);
                    }
                });
        server.addSpotFactory(
                USER_TYPE,
                User.class,
                factory -> {
                    if (perActorUserSpot) {
                        factory.executionMode(ZLinkUserSpotExecutionMode.PER_ACTOR);
                        factory.recreateOnRelocation();
                    } else {
                        factory.disableRelocation();
                    }
                });
        server.addInstanceSpotFactory(
                INSTANCE_TYPE,
                Instance.class,
                factory -> {
                    if (instanceLimit > 0) factory.stableTypeLimit(instanceLimit);
                    factory.disableRelocation();
                });
        var runtimeStores =
                ZLinkRegisteredLocationStores.fromUnified(
                        new ZLinkProviderLocationRepository(
                                store, monotonicNanos::get, RELEASE_WAIT));
        var runtime = startWithLocationStores(options, runtimeStores);
        ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                .toCompletableFuture()
                .get(10, TimeUnit.SECONDS);
        ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                .toCompletableFuture()
                .get(10, TimeUnit.SECONDS);
        assertTrue(runtime.isReady());
        return runtime;
    }

    private static ZLinkFrameworkRuntime startClient(
            ZLinkLocationStore store, AtomicLong monotonicNanos) throws Exception {
        return startClient(store, monotonicNanos, RoutingId.from("client-node"));
    }

    private static ZLinkFrameworkRuntime startClient(
            ZLinkLocationStore store, AtomicLong monotonicNanos, RoutingId rid) throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0").setRoutingId(rid).objects().client();
        var runtimeStores =
                ZLinkRegisteredLocationStores.fromUnified(
                        new ZLinkProviderLocationRepository(
                                store, monotonicNanos::get, RELEASE_WAIT));
        var runtime = startWithLocationStores(options, runtimeStores);
        ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                .toCompletableFuture()
                .get(10, TimeUnit.SECONDS);
        ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                .toCompletableFuture()
                .get(10, TimeUnit.SECONDS);
        assertTrue(runtime.isReady());
        return runtime;
    }

    private static ZLinkFrameworkRuntime startWithLocationStores(
            DefaultZLinkFrameworkOptions options, ZLinkRegisteredLocationStores stores) {
        return ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                options,
                new ZLinkJavaBackendAdapterFactory(),
                ZLinkHandlerActivator.reflection(),
                null,
                new ZLinkFrameworkRuntimeTestAccess.Construction().locationStores(stores));
    }

    private static void awaitTargetPeer(ZLinkFrameworkRuntime source, RoutingId targetRid)
            throws Exception {
        var ready = new CompletableFuture<Void>();
        var observer =
                new Flow.Subscriber<ZLinkObservedStatus<ZLinkMeshNodeSnapshot>>() {
                    private Flow.Subscription subscription;

                    @Override
                    public void onSubscribe(Flow.Subscription subscription) {
                        this.subscription = subscription;
                        subscription.request(Long.MAX_VALUE);
                    }

                    @Override
                    public void onNext(ZLinkObservedStatus<ZLinkMeshNodeSnapshot> observed) {
                        if (observed.status().peers().stream()
                                .anyMatch(
                                        peer ->
                                                peer.nodeRid().equals(targetRid)
                                                        && peer.state() == ZLinkPeerState.READY))
                            ready.complete(null);
                    }

                    @Override
                    public void onError(Throwable failure) {
                        ready.completeExceptionally(failure);
                    }

                    @Override
                    public void onComplete() {
                        ready.completeExceptionally(
                                new AssertionError("peer observation ended before READY"));
                    }

                    void cancel() {
                        if (subscription != null) subscription.cancel();
                    }
                };
        try {
            source.routeMeshRuntime().observe(MESH, 1).subscribe(observer);
            ready.get(10, TimeUnit.SECONDS);
        } finally {
            observer.cancel();
        }
    }

    private static final class CountingStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private final ZLinkStoreKey targetKey;
        final AtomicInteger targetReads = new AtomicInteger();

        private CountingStore(ZLinkLocationStore delegate, ZLinkStoreKey targetKey) {
            this.delegate = delegate;
            this.targetKey = targetKey;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            if (targetKey.equals(key)) targetReads.incrementAndGet();
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.write(request, cancellation);
        }
    }

    private static final class HeldReleaseReadStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private final ZLinkStoreKey targetKey;
        private final AtomicInteger targetReads = new AtomicInteger();
        final CompletableFuture<Void> enteredHeldRead = new CompletableFuture<>();
        final CompletableFuture<ZLinkStoreReadResult> heldRead = new CompletableFuture<>();
        final AtomicInteger readsAfterRelease = new AtomicInteger();
        final AtomicInteger writesAfterRelease = new AtomicInteger();
        volatile boolean holdArmed;
        volatile boolean trackAfterRelease;
        volatile long firstReadAfterRelease;

        private HeldReleaseReadStore(ZLinkLocationStore delegate, ZLinkStoreKey targetKey) {
            this.delegate = delegate;
            this.targetKey = targetKey;
        }

        void armHold() {
            targetReads.set(0);
            holdArmed = true;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            if (targetKey.equals(key)) {
                if (trackAfterRelease) {
                    if (readsAfterRelease.getAndIncrement() == 0) {
                        firstReadAfterRelease = System.nanoTime();
                    }
                } else if (holdArmed && targetReads.incrementAndGet() == 2) {
                    enteredHeldRead.complete(null);
                    return heldRead;
                }
            }
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            if (trackAfterRelease
                    && request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation instanceof ZLinkStoreDelete delete
                                                    && targetKey.equals(delete.key()))) {
                writesAfterRelease.incrementAndGet();
            }
            return delegate.write(request, cancellation);
        }
    }

    public record Probe(String value) {}

    public record Reply(long generation) {}

    public static final class Player implements ZLinkActor {
        private final ZLinkActorContext context;

        public Player(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }
    }

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            FACTORIES.incrementAndGet();
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public static final class PlayerState implements ZLinkActorRelocationAdapter<Player> {
        @Override
        public CompletionStage<byte[]> capture(
                Player actor, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(new byte[0]);
        }

        @Override
        public CompletionStage<Void> restore(
                Player actor, byte[] saved, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Entry implements ZLinkEntrySpot<Player> {
        private final ZLinkEntrySpotContext context;

        public Entry(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class User implements ZLinkSpot<ZLinkActor> {
        private final ZLinkSpotContext context;

        public User(ZLinkSpotContext context) {
            this.context = context;
            FACTORIES.incrementAndGet();
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, systems.zlink.framework.messaging.ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Instance implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;

        public Instance(ZLinkInstanceSpotContext context) {
            this.context = context;
            FACTORIES.incrementAndGet();
        }

        @Override
        public ZLinkInstanceSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addPacket(Handler.class);
        }
    }

    public static final class Handler implements ZLinkSpotRequestHandler<Instance, Probe, Reply> {
        @Override
        public CompletionStage<Reply> handle(Instance instance, Probe probe) {
            return CompletableFuture.completedFuture(
                    new Reply(instance.context.objectGeneration()));
        }
    }
}
