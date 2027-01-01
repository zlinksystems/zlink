package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreDelete;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.spots.ZLinkUserSpotRetireRuntime.RelocationBlockedException;
import systems.zlink.framework.spots.ZLinkActorCreateResponse;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkInstanceSpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotRelocationAdapter;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

/**
 * Objects that appear, disappear or change membership while the host preflight runs (spec
 * 05-host-relocation-flow §4 and §7): the preflight stops no work, and the inventory is the state
 * right before the host becomes {@code Relocating}.
 */
final class ZLinkRelocationPreflightWorkloadTest {
    static final String MESH = "preflight-workload";
    static final RoutingId SOURCE = RoutingId.from("workload-source");
    static final RoutingId TARGET = RoutingId.from("workload-target");
    static final Duration WAIT = Duration.ofSeconds(15);
    static final String ANCHOR = "anchor";
    private static final Map<String, Gate> GATES = new ConcurrentHashMap<>();
    private static final Map<String, CompletableFuture<ZLinkActorJoinCompletion>> JOINS =
            new ConcurrentHashMap<>();
    private static final Map<String, java.util.concurrent.atomic.AtomicInteger> JOIN_CALLBACKS =
            new ConcurrentHashMap<>();
    private static final Map<String, java.util.concurrent.atomic.AtomicInteger> LEAVE_CALLBACKS =
            new ConcurrentHashMap<>();
    private static final Map<RoutingId, ZLinkEntrySpotContext> ENTRY_CONTEXTS =
            new ConcurrentHashMap<>();

    enum Kind {
        ACTOR,
        PER_ACTOR_SPOT,
        SPOT_WIDE_SPOT,
        INSTANCE_SPOT
    }

    @AfterEach
    void openGates() {
        GATES.values().forEach(gate -> gate.release.complete(null));
        GATES.clear();
        JOINS.clear();
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    void objectCreatedDuringPreflightMovesWithTheHost(Kind kind) throws Exception {
        try (var hosts = new Hosts()) {
            var preflight = hosts.holdPreflight();
            var relocation = hosts.relocate(WAIT);
            await(preflight.entered);

            String created = hosts.createOnSource(kind, "created", "");
            preflight.release.complete(null);

            assertRelocated(relocation);
            assertEquals(TARGET, hosts.owner(kind, created));
            assertEquals(TARGET, hosts.owner(Kind.SPOT_WIDE_SPOT, ANCHOR));
        }
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    void objectRemovedDuringPreflightLeavesTheWorkload(Kind kind) throws Exception {
        try (var hosts = new Hosts()) {
            String removed = hosts.createOnSource(kind, "removed", "");
            var preflight = hosts.holdPreflight();
            var relocation = hosts.relocate(WAIT);
            await(preflight.entered);

            hosts.remove(kind, removed);
            preflight.release.complete(null);

            assertRelocated(relocation);
            assertEquals(null, hosts.owner(kind, removed));
            assertEquals(TARGET, hosts.owner(Kind.SPOT_WIDE_SPOT, ANCHOR));
        }
    }

    // A PerActor User Spot always has a relocation policy.
    @ParameterizedTest
    @EnumSource(
            value = Kind.class,
            names = {"ACTOR", "SPOT_WIDE_SPOT", "INSTANCE_SPOT"})
    void objectWithoutRelocationPolicyCreatedDuringPreflightBlocksBeforeAnyChange(Kind kind)
            throws Exception {
        try (var hosts = new Hosts()) {
            var preflight = hosts.holdPreflight();
            var relocation = hosts.relocate(WAIT);
            await(preflight.entered);

            String created = hosts.createOnSource(kind, "fixed", "disabled-");
            preflight.release.complete(null);

            var result = await(relocation);
            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.RELOCATION_DISABLED, result.reason());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, hosts.source.status().state());
            assertFalse(hosts.sourceStore.relocatingPublished.isDone());
            assertEquals(SOURCE, hosts.owner(kind, created));
            assertEquals(SOURCE, hosts.owner(Kind.SPOT_WIDE_SPOT, ANCHOR));
            for (Kind next : Kind.values()) hosts.createOnSource(next, "after", "");
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = Kind.class,
            names = {"PER_ACTOR_SPOT", "SPOT_WIDE_SPOT"})
    void actorThatEntersASpotDuringPreflightMovesOnceWithItsMembership(Kind kind) throws Exception {
        try (var hosts = new Hosts()) {
            String room = hosts.createOnSource(kind, "room", "");
            String actor = hosts.createOnSource(Kind.ACTOR, "member", "");
            var preflight = hosts.holdPreflight();
            var relocation = hosts.relocate(WAIT);
            await(preflight.entered);

            hosts.join(actor, room);
            preflight.release.complete(null);

            assertRelocated(relocation);
            assertEquals(TARGET, hosts.owner(kind, room));
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, actor));
            assertEquals(
                    room,
                    await(hosts.target.actorManager().findSpot(actor)).orElseThrow().spotId());
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = Kind.class,
            names = {"PER_ACTOR_SPOT", "SPOT_WIDE_SPOT"})
    void actorThatLeavesASpotDuringPreflightMovesFromTheEntrySpot(Kind kind) throws Exception {
        try (var hosts = new Hosts()) {
            String room = hosts.createOnSource(kind, "room", "");
            String actor = hosts.createOnSource(Kind.ACTOR, "member", "");
            hosts.join(actor, room);
            var preflight = hosts.holdPreflight();
            var relocation = hosts.relocate(WAIT);
            await(preflight.entered);

            hosts.leave(actor);
            preflight.release.complete(null);

            assertRelocated(relocation);
            assertEquals(TARGET, hosts.owner(kind, room));
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, actor));
            var entry = await(hosts.target.actorManager().findSpot(actor));
            assertTrue(
                    entry.isEmpty() || !entry.orElseThrow().spotId().equals(room),
                    entry.toString());
        }
    }

    /** A creation that was accepted before the inventory is part of it (§4, §7). */
    @ParameterizedTest
    @EnumSource(Kind.class)
    void creationAcceptedBeforeTheInventoryFinishesAndMoves(Kind kind) throws Exception {
        try (var hosts = new Hosts()) {
            var pending = hosts.beginHeldCreationOnSource(kind, "pending");
            var relocation = hosts.relocate(WAIT);
            awaitCondition(hosts::placementClosed);

            assertFalse(hosts.sourceStore.relocatingPublished.isDone());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, hosts.source.status().state());
            pending.gate().release.complete(null);

            await(pending.completion());
            assertRelocated(relocation);
            assertEquals(TARGET, hosts.owner(kind, pending.id()));
        }
    }

    /**
     * An in-flight {@code Closing} CAS settles before relocation publishes; post-CAS {@code
     * onClosing} cleanup does not block host {@code Relocated} (§4, §12).
     */
    @ParameterizedTest
    @EnumSource(
            value = Kind.class,
            names = {"ACTOR", "PER_ACTOR_SPOT", "SPOT_WIDE_SPOT"})
    void removalAcceptedBeforeTheInventoryEndsFirst(Kind kind) throws Exception {
        try (var hosts = new Hosts()) {
            String removed = hosts.createOnSource(kind, "removed", "");
            var cleanup =
                    kind == Kind.ACTOR ? hosts.holdActorWrite(removed) : gate("closing:" + removed);
            var removal = hosts.beginRemove(kind, removed).toCompletableFuture();
            await(cleanup.entered);
            var relocation = hosts.relocate(WAIT);
            awaitCondition(hosts::placementClosed);

            if (kind == Kind.ACTOR) {
                assertFalse(hosts.sourceStore.relocatingPublished.isDone());
                assertFalse(removal.isDone());
                cleanup.release.complete(null);
                assertTrue(await(removal));
                assertRelocated(relocation);
            } else {
                // Closing CAS already committed; host reaches Relocated without awaiting onClosing.
                assertRelocated(relocation);
                assertFalse(removal.isDone());
                cleanup.release.complete(null);
                assertTrue(await(removal));
            }
            assertEquals(null, hosts.owner(kind, removed));
            assertEquals(TARGET, hosts.owner(Kind.SPOT_WIDE_SPOT, ANCHOR));
        }
    }

    /**
     * A Close whose {@code Closing} CAS commits after the Spot check leaves the Spot out without
     * blocking host {@code Relocated} on its {@code onClosing} cleanup (§4, §12).
     */
    @Test
    void closeThatStartsAfterTheCheckEndsBeforeTheInventory() throws Exception {
        try (var hosts = new Hosts()) {
            String closed = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "closed", "");
            var pending = hosts.beginHeldCreationOnSource(Kind.ACTOR, "pending");
            var relocation = hosts.relocate(WAIT);
            awaitCondition(hosts::placementClosed);
            var closing = gate("closing:" + closed);
            var removal = hosts.beginRemove(Kind.SPOT_WIDE_SPOT, closed).toCompletableFuture();
            await(closing.entered);

            pending.gate().release.complete(null);
            assertRelocated(relocation);
            assertFalse(removal.isDone());
            closing.release.complete(null);

            assertTrue(await(removal));
            assertEquals(null, hosts.owner(Kind.SPOT_WIDE_SPOT, closed));
        }
    }

    /** A creation of this host without a target command meets the same boundary (§7). */
    @Test
    void localCreationIsRefusedOrEndsBeforeTheInventory() throws Exception {
        try (var hosts = new Hosts()) {
            var actors = ZLinkFrameworkRuntimeTestAccess.actors(hosts.source);
            var factory = gate("factory:local");
            var creation = actors.getOrCreateManagedActor("local", "actor");
            await(factory.entered);

            var accepted = actors.beginRelocation().toCompletableFuture();
            assertFalse(accepted.isDone());
            assertThrows(
                    ExecutionException.class,
                    () -> await(actors.getOrCreateManagedActor("late", "actor")));
            factory.release.complete(null);

            await(creation);
            await(accepted);
            assertTrue(
                    actors.relocationActors().stream()
                            .anyMatch(state -> state.actor().actorId().equals("local")));
            actors.cancelRelocation();
            await(actors.getOrCreateManagedActor("after", "actor"));
        }
    }

    /** Cancelling a local creation result neither leaks nor frees its permit early. */
    @Test
    void cancellingLocalCreationResultStillEndsPlacementAfterCreationFinishes() throws Exception {
        try (var hosts = new Hosts()) {
            var actors = ZLinkFrameworkRuntimeTestAccess.actors(hosts.source);
            var factory = gate("factory:cancelled-local");
            var creation =
                    actors.getOrCreateManagedActor("cancelled-local", "actor")
                            .toCompletableFuture();
            await(factory.entered);

            var accepted = actors.beginRelocation().toCompletableFuture();
            assertFalse(accepted.isDone());
            assertTrue(creation.cancel(true));
            assertFalse(accepted.isDone(), "the local creation still runs");
            factory.release.complete(null);

            await(accepted);
            assertTrue(
                    actors.relocationActors().stream()
                            .anyMatch(state -> state.actor().actorId().equals("cancelled-local")));
            actors.cancelRelocation();
        }
    }

    @Test
    void destroyedActorIsNotSettledUntilItsTeardownEnds() throws Exception {
        try (var hosts = new Hosts()) {
            String removed = hosts.createOnSource(Kind.ACTOR, "removed", "");
            var actors = ZLinkFrameworkRuntimeTestAccess.actors(hosts.source);
            var closing = hosts.holdActorWrite(removed);
            var removal = hosts.beginRemove(Kind.ACTOR, removed);
            await(closing.entered);

            var settled = actors.awaitMembershipSettled().toCompletableFuture();
            assertFalse(settled.isDone());
            assertFalse(
                    actors.relocationActors().stream()
                            .filter(state -> state.actor().actorId().equals(removed))
                            .findFirst()
                            .orElseThrow()
                            .settled());
            closing.release.complete(null);

            assertTrue(await(removal));
            await(settled);
            assertTrue(actors.relocationActors().isEmpty());
        }
    }

    @Test
    void joinIsRefusedAfterPlacementCloses() throws Exception {
        try (var hosts = new Hosts()) {
            String room = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "room", "");
            String actor = hosts.createOnSource(Kind.ACTOR, "member", "");
            var pending = hosts.beginHeldCreationOnSource(Kind.ACTOR, "pending");
            var relocation = hosts.relocate(WAIT);
            awaitCondition(hosts::placementClosed);

            assertThrows(ExecutionException.class, () -> hosts.beginJoin(actor, room));
            pending.gate().release.complete(null);

            assertRelocated(relocation);
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, actor));
            assertEquals(TARGET, hosts.owner(Kind.SPOT_WIDE_SPOT, room));
        }
    }

    /** The check that outlives its deadline does not close placement (§6). */
    @Test
    void preflightThatOutlivesItsDeadlineLeavesPlacementOpen() throws Exception {
        try (var hosts = new Hosts()) {
            var preflight = hosts.holdPreflight();
            var relocation = hosts.relocate(Duration.ofSeconds(2));
            await(preflight.entered);

            assertEquals(
                    ZLinkFrameworkRelocationReason.DEADLINE_EXCEEDED, await(relocation).reason());
            // The rest of the check runs on this thread.
            preflight.release.complete(null);

            assertFalse(hosts.placementClosed());
            assertFalse(hosts.sourceStore.relocatingPublished.isDone());
        }
    }

    /** A completion callback can start a follow-up relocation. */
    @Test
    void relocationAllowsFollowUpRequestFromCompletionCallback() throws Exception {
        try (var hosts = new Hosts()) {
            var preflight1 = hosts.holdPreflight();
            var relocation1 = hosts.relocate(Duration.ofSeconds(2));
            var preflight2Ref = new AtomicReference<Gate>();
            var relocation2 =
                    relocation1.thenCompose(
                            result -> {
                                assertEquals(
                                        ZLinkFrameworkRelocationReason.DEADLINE_EXCEEDED,
                                        result.reason());
                                var preflight2 = hosts.holdPreflight();
                                preflight2Ref.set(preflight2);
                                return hosts.relocate(WAIT);
                            });

            await(preflight1.entered);
            awaitCondition(() -> preflight2Ref.get() != null);
            var preflight2 = preflight2Ref.get();
            await(preflight2.entered);

            preflight1.release.complete(null);
            preflight2.release.complete(null);
            assertRelocated(relocation2);
        }
    }

    /** A timed-out first attempt cannot close placement while a second attempt runs. */
    @Test
    void staleAttemptCannotClosePlacementAfterDeadlineAndSecondAttempt() throws Exception {
        try (var hosts = new Hosts()) {
            var preflight1 = hosts.holdPreflight();
            var relocation1 = hosts.relocate(Duration.ofSeconds(2));
            await(preflight1.entered);
            var firstOperation = hosts.source.activeRelocation.get();
            assertEquals(
                    ZLinkFrameworkRelocationReason.DEADLINE_EXCEEDED, await(relocation1).reason());

            var preflight2 = hosts.holdPreflight();
            var relocation2 = hosts.relocate(WAIT);
            await(preflight2.entered);
            var failure =
                    assertThrows(
                            CompletionException.class,
                            () -> hosts.source.closeRelocationPlacement(firstOperation));
            assertInstanceOf(TimeoutException.class, failure.getCause());
            assertFalse(hosts.placementClosed());

            preflight1.release.complete(null);
            preflight2.release.complete(null);
            assertRelocated(relocation2);
        }
    }

    /** A timed-out first attempt cannot publish Relocating while a second attempt runs. */
    @Test
    void staleAttemptCannotPublishRelocatingAfterDeadlineAndSecondAttempt() throws Exception {
        try (var hosts = new Hosts()) {
            var preflight1 = hosts.holdPreflight();
            var relocation1 = hosts.relocate(Duration.ofSeconds(2));
            await(preflight1.entered);
            var firstOperation = hosts.source.activeRelocation.get();
            assertEquals(
                    ZLinkFrameworkRelocationReason.DEADLINE_EXCEEDED, await(relocation1).reason());

            var preflight2 = hosts.holdPreflight();
            var relocation2 = hosts.relocate(WAIT);
            await(preflight2.entered);
            var failure =
                    assertThrows(
                            CompletionException.class,
                            () -> hosts.source.publishRelocating(firstOperation));
            assertInstanceOf(TimeoutException.class, failure.getCause());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, hosts.source.status().state());
            assertFalse(hosts.sourceStore.relocatingPublished.isDone());

            preflight1.release.complete(null);
            preflight2.release.complete(null);
            assertRelocated(relocation2);
        }
    }

    /** A preflight cancelled by Shutdown cannot close placement or publish Relocating. */
    @Test
    void staleAttemptCannotCloseOrPublishAfterShutdown() throws Exception {
        try (var hosts = new Hosts()) {
            var preflight = hosts.holdPreflight();
            var relocation = hosts.relocate(WAIT);
            await(preflight.entered);
            var firstOperation = hosts.source.activeRelocation.get();

            var shutdown = hosts.source.shutdown(WAIT).toCompletableFuture();
            await(firstOperation.cancellation());

            assertEquals(
                    ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED,
                    assertThrows(
                                    RelocationBlockedException.class,
                                    () -> hosts.source.closeRelocationPlacement(firstOperation))
                            .reason());
            assertEquals(
                    ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED,
                    assertThrows(
                                    RelocationBlockedException.class,
                                    () -> hosts.source.publishRelocating(firstOperation))
                            .reason());
            assertFalse(hosts.sourceStore.relocatingPublished.isDone());

            preflight.release.complete(null);
            await(relocation);
            await(shutdown);
        }
    }

    /** A preflight cannot overwrite a non-Serving state even before its cancellation completes. */
    @Test
    void publishRelocatingRefusesHostThatLeftServingBeforeCancellation() throws Exception {
        try (var hosts = new Hosts()) {
            var preflight = hosts.holdPreflight();
            var relocation = hosts.relocate(WAIT);
            await(preflight.entered);
            var firstOperation = hosts.source.activeRelocation.get();
            assertFalse(firstOperation.cancellation().isDone());

            // Mirrors the owner-failure path that sets ERROR before shutdown cancels relocation.
            hosts.source.publishRuntimeState(ZLinkFrameworkRuntimeState.ERROR);
            assertEquals(
                    ZLinkFrameworkRelocationReason.RUNTIME_NOT_READY,
                    assertThrows(
                                    RelocationBlockedException.class,
                                    () -> hosts.source.publishRelocating(firstOperation))
                            .reason());
            assertEquals(ZLinkFrameworkRuntimeState.ERROR, hosts.source.status().state());
            assertFalse(hosts.sourceStore.relocatingPublished.isDone());

            var shutdown = hosts.source.shutdown(WAIT).toCompletableFuture();
            preflight.release.complete(null);
            await(relocation);
            await(shutdown);
        }
    }

    /** Placement is open while the relocation waits for a target (§4). */
    @Test
    void waitForATargetReopensPlacement() throws Exception {
        try (var hosts = new Hosts()) {
            var pending = hosts.beginHeldCreationOnSource(Kind.ACTOR, "pending");
            var relocation = hosts.relocate(WAIT.multipliedBy(4)).toCompletableFuture();
            awaitCondition(hosts::placementClosed);
            await(hosts.target.shutdown(WAIT));
            try (var alone =
                    ZLinkRelocationObservationPublicTest.observe(
                            hosts.source.routeMeshRuntime().observe(MESH, 8),
                            status -> status.readyPeerCount() == 0)) {
                await(alone.result);
            }
            pending.gate().release.complete(null);
            await(pending.completion());

            awaitCondition(() -> !hosts.placementClosed());
            assertFalse(relocation.isDone());
            assertFalse(hosts.sourceStore.relocatingPublished.isDone());
            await(hosts.source.shutdown(WAIT));
            assertEquals(
                    ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED, await(relocation).reason());
        }
    }

    /** A Join that was registered before the inventory decides its membership first (§4). */
    @Test
    void joinRegisteredBeforeTheInventoryFinishesAndMoves() throws Exception {
        try (var hosts = new Hosts()) {
            String room = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "room", "");
            String actor = hosts.createOnSource(Kind.ACTOR, "member", "");
            var admission = gate("join:" + room);
            var joined = hosts.beginJoin(actor, room);
            await(admission.entered);
            var relocation = hosts.relocate(WAIT);
            awaitCondition(hosts::placementClosed);

            assertFalse(hosts.sourceStore.relocatingPublished.isDone());
            admission.release.complete(null);

            assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, await(joined));
            assertRelocated(relocation);
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, actor));
            assertEquals(
                    room,
                    await(hosts.target.actorManager().findSpot(actor)).orElseThrow().spotId());
        }
    }

    /** Placement opens again when the relocation ends before the host became Relocating. */
    @Test
    void deadlineWhileAnAcceptedCreationRunsReopensPlacement() throws Exception {
        try (var hosts = new Hosts()) {
            var pending = hosts.beginHeldCreationOnSource(Kind.ACTOR, "pending");
            var result = await(hosts.relocate(Duration.ofSeconds(2)));

            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.DEADLINE_EXCEEDED, result.reason());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, hosts.source.status().state());
            assertFalse(hosts.placementClosed());
            pending.gate().release.complete(null);
            await(pending.completion());

            assertFalse(hosts.placementClosed());
            assertFalse(hosts.sourceStore.relocatingPublished.isDone());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, hosts.source.status().state());
            for (Kind next : Kind.values()) hosts.createOnSource(next, "after", "");
            assertRelocated(hosts.relocate(WAIT));
        }
    }

    @Test
    void shutdownEndsTheWaitForAnAcceptedCreation() throws Exception {
        try (var hosts = new Hosts()) {
            var pending = hosts.beginHeldCreationOnSource(Kind.ACTOR, "pending");
            var relocation = hosts.relocate(WAIT);
            awaitCondition(hosts::placementClosed);

            var shutdown = hosts.source.shutdown(WAIT).toCompletableFuture();
            var result = await(relocation);

            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED, result.reason());
            assertFalse(pending.gate().release.isDone());
            assertFalse(hosts.sourceStore.relocatingPublished.isDone());
            pending.gate().release.complete(null);
            await(shutdown);
        }
    }

    @Test
    void hostRelocationSection12OrderA() throws Exception {
        try (var hosts = new Hosts()) {
            String room = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "room", "");
            String first = hosts.createOnSource(Kind.ACTOR, "first", "");
            String second = hosts.createOnSource(Kind.ACTOR, "second", "");
            hosts.join(first, room);
            hosts.join(second, room);
            await(ZLinkFrameworkRuntimeTestAccess.actors(hosts.source).awaitMembershipSettled());
            var preflight = hosts.holdPreflight();
            var relocation = hosts.relocate(WAIT);
            await(preflight.entered);

            // Finish the Entry Spot Join on the source before relocation closes admission (§7).
            hosts.selectSourceEntrySpot(hosts.source);
            hosts.leave(first);
            // The leave callback signals acceptance before the Join turn releases its claim.
            await(ZLinkFrameworkRuntimeTestAccess.actors(hosts.source).awaitMembershipSettled());
            assertEquals(SOURCE, hosts.owner(Kind.ACTOR, first));

            // Let Closing commit before the source seals the Actor (§12).
            var key = ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.actor(first));
            var inventory = new Gate();
            hosts.sourceStore.held.set(new HeldCall(key, inventory));
            preflight.release.complete(null);
            await(inventory.entered);
            var cleanup = gate("cleanup:" + first);
            hosts.sourceStore.heldDelete.set(new HeldCall(key, cleanup));
            assertTrue(await(hosts.beginRemove(Kind.ACTOR, first)));
            var closing =
                    await(hosts.repository.read(ZLinkAuthorityKeyCodec.actor(first), () -> false));
            assertTrue(assertInstanceOf(ZLinkAuthoritySnapshot.class, closing).actorClosing());
            inventory.release.complete(null);
            await(cleanup.entered);

            assertRelocated(relocation);
            assertEquals(ZLinkFrameworkRelocationReason.NONE, await(relocation).reason());
            assertEquals(TARGET, hosts.owner(Kind.SPOT_WIDE_SPOT, room));
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, second));
            var membership = await(hosts.target.actorManager().findSpot(second));
            assertEquals(room, membership.orElseThrow().spotId());
            assertEquals(SOURCE, hosts.owner(Kind.ACTOR, first));
            cleanup.release.complete(null);
            awaitCondition(() -> hosts.owner(Kind.ACTOR, first) == null);
        }
    }

    @Test
    void hostRelocationSection12OrderB() throws Exception {
        var submissions = new AtomicInteger();
        var deliveries = new AtomicInteger();
        var writes = new AtomicInteger();
        try (var hosts = new Hosts()) {
            String room = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "room", "");
            String first = hosts.createOnSource(Kind.ACTOR, "first", "");
            String second = hosts.createOnSource(Kind.ACTOR, "second", "");
            hosts.join(first, room);
            hosts.join(second, room);
            var ref = await(hosts.source.actorManager().find(first)).orElseThrow();
            var before =
                    assertThrows(
                            ExecutionException.class,
                            () -> await(hosts.source.actorManager().destroy(ref)));
            assertEquals(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    assertInstanceOf(ZLinkFrameworkException.class, before.getCause()).kind());
            var capture = gate("capture:" + room);
            var relocation = hosts.relocate(WAIT);
            await(capture.entered);

            var key = ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.actor(first));
            hosts.sourceStore.observeDestroy(key, submissions, deliveries);
            hosts.targetStore.observeDestroy(key, submissions, deliveries);
            hosts.sourceStore.onWrite =
                    request -> {
                        if (request.mutations().stream().anyMatch(m -> m.key().equals(key))) {
                            writes.incrementAndGet();
                        }
                    };
            // Relocation can put the authority on the target. It never deletes it there.
            hosts.targetStore.onWrite =
                    request -> {
                        if (request.mutations().stream()
                                .anyMatch(
                                        m ->
                                                m instanceof ZLinkStoreDelete
                                                        && m.key().equals(key))) {
                            writes.incrementAndGet();
                        }
                    };
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () -> await(hosts.source.actorManager().destroy(ref)));
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());

            capture.release.complete(null);
            assertRelocated(relocation);
            assertEquals(ZLinkFrameworkRelocationReason.NONE, await(relocation).reason());
            assertEquals(TARGET, hosts.owner(Kind.SPOT_WIDE_SPOT, room));
            for (String id : List.of(first, second)) {
                assertEquals(TARGET, hosts.owner(Kind.ACTOR, id));
                var membership = await(hosts.target.actorManager().findSpot(id));
                assertEquals(room, membership.orElseThrow().spotId());
            }
            assertEquals(0, writes.get());
        }
        // Keep both observers installed until both runtimes have stopped.
        assertEquals(1, submissions.get());
        assertEquals(0, deliveries.get());
    }

    @Test
    void hostRelocationSection12ActiveAuthorityCheck() throws Exception {
        try (var hosts = new Hosts()) {
            String room = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "room", "");
            String actor = hosts.createOnSource(Kind.ACTOR, "member", "");
            hosts.join(actor, room);
            hosts.sourceStore.missing =
                    ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.actor(actor));

            var result = await(hosts.relocate(WAIT));
            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome());
            assertEquals(SOURCE, hosts.owner(Kind.SPOT_WIDE_SPOT, room));
            assertEquals(SOURCE, hosts.owner(Kind.ACTOR, actor));
        }
    }

    static void assertRelocated(CompletionStage<ZLinkFrameworkRelocationResult> relocation)
            throws Exception {
        var result = await(relocation);
        assertEquals(
                ZLinkFrameworkRelocationOutcome.RELOCATED, result.outcome(), result.toString());
    }

    static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(WAIT.toSeconds() * 2, TimeUnit.SECONDS);
    }

    static void awaitCondition(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "the condition was not met");
            Thread.onSpinWait();
        }
    }

    static Gate gate(String key) {
        var gate = new Gate();
        GATES.put(key, gate);
        return gate;
    }

    static void clearGates() {
        GATES.values().forEach(gate -> gate.release.complete(null));
        GATES.clear();
        JOINS.clear();
        JOIN_CALLBACKS.clear();
        LEAVE_CALLBACKS.clear();
        ENTRY_CONTEXTS.clear();
    }

    static ZLinkEntrySpotContext entryContext(RoutingId nodeRid) {
        return ENTRY_CONTEXTS.get(nodeRid);
    }

    static int joinCallbackCount(String spotId) {
        var count = JOIN_CALLBACKS.get(spotId);
        return count == null ? 0 : count.get();
    }

    static int leaveCallbackCount(String spotId) {
        var count = LEAVE_CALLBACKS.get(spotId);
        return count == null ? 0 : count.get();
    }

    static void registerJoin(String actorId, CompletableFuture<ZLinkActorJoinCompletion> joined) {
        JOINS.put(actorId, joined);
    }

    private static CompletionStage<Void> pass(String key) {
        var gate = GATES.get(key);
        if (gate == null) return CompletableFuture.completedFuture(null);
        gate.entered.complete(null);
        return gate.release;
    }

    static final class Gate {
        final CompletableFuture<Void> entered = new CompletableFuture<>();
        final CompletableFuture<Void> release = new CompletableFuture<>();
    }

    private record PendingCreation(String id, Gate gate, CompletionStage<?> completion) {}

    /** A source that owns one SpotWide User Spot and a Ready target of the same factories. */
    static final class Hosts implements AutoCloseable {
        final HeldStore sourceStore;
        final HeldStore targetStore;
        final ZLinkFrameworkRuntime source;
        final ZLinkFrameworkRuntime target;
        private final ZLinkProviderLocationRepository repository;
        private int nextId;

        Hosts() throws Exception {
            this(null);
        }

        Hosts(Duration defaultRequestTimeout) throws Exception {
            this(defaultRequestTimeout, null);
        }

        Hosts(Duration defaultRequestTimeout, UnaryOperator<ZLinkInternalMeshNode> decorateSource)
                throws Exception {
            var locations = new ZLinkInMemoryLocationStore();
            repository = new ZLinkProviderLocationRepository(locations);
            sourceStore = new HeldStore(locations);
            targetStore = new HeldStore(locations);
            var sourceOptions = options(SOURCE, sourceStore, null, defaultRequestTimeout);
            source =
                    decorateSource == null
                            ? ZLinkFrameworkRuntimeTestAccess.start(sourceOptions)
                            : ZLinkFrameworkRuntimeTestAccess.startHost(
                                    sourceOptions,
                                    ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                                            new ZLinkJavaBackendAdapterFactory(), decorateSource));
            awaitReady(source);
            await(source.spotManager().getOrCreate(ANCHOR, "spot-wide").submit());
            target =
                    ZLinkFrameworkRuntimeTestAccess.start(
                            options(
                                    TARGET,
                                    targetStore,
                                    source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH)
                                            .endpoint(),
                                    defaultRequestTimeout));
            awaitReady(target);
            for (var host : java.util.List.of(source, target)) {
                try (var ready =
                        ZLinkRelocationObservationPublicTest.observe(
                                host.routeMeshRuntime().observe(MESH, 8),
                                status -> status.isReady() && status.readyPeerCount() > 0)) {
                    await(ready.result);
                }
            }
        }

        /** Holds the next read of the anchor authority, which the running preflight makes. */
        Gate holdPreflight() {
            var gate = new Gate();
            sourceStore.held.set(
                    new HeldCall(
                            ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.spot(ANCHOR)),
                            gate));
            return gate;
        }

        /** Holds the next authority write of one Actor. */
        Gate holdActorWrite(String actorId) {
            var gate = new Gate();
            sourceStore.heldWrite.set(
                    new HeldCall(
                            ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.actor(actorId)),
                            gate));
            return gate;
        }

        /**
         * Holds the next authority read of one Actor on the target host inside prepareDirectJoin.
         */
        Gate holdBeforePrepareOnTarget(String actorId) {
            var gate = new Gate();
            targetStore.held.set(
                    new HeldCall(
                            ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.actor(actorId)),
                            gate,
                            () ->
                                    StackWalker.getInstance()
                                            .walk(
                                                    frames ->
                                                            frames.anyMatch(
                                                                    frame ->
                                                                            frame.getMethodName()
                                                                                    .equals(
                                                                                            "prepareDirectJoin")))));
            return gate;
        }

        /** Holds the descriptor write that publishes {@code Relocating} for the source host. */
        Gate holdRelocatingPublish() {
            var gate = new Gate();
            sourceStore.heldRelocatingPublish.set(gate);
            return gate;
        }

        CompletableFuture<ZLinkActorJoinCompletion> beginJoinEntryFromTarget(String actorId)
                throws Exception {
            var joined = new CompletableFuture<ZLinkActorJoinCompletion>();
            JOINS.put(actorId, joined);
            selectSourceEntrySpot(target);
            await(
                    target.actorClient()
                            .requestToActor(actorId, new JoinEntry())
                            .timeout(WAIT)
                            .submit(String.class));
            return joined;
        }

        void selectSourceEntrySpot(ZLinkFrameworkRuntime host) throws Exception {
            var sourceDescriptor =
                    await(
                                    repository.listMeshNodes(
                                            MESH,
                                            systems.zlink.framework.locations.ZLinkPageRequest
                                                    .firstPage()))
                            .items()
                            .stream()
                            .filter(node -> SOURCE.equals(node.rid()))
                            .findFirst()
                            .orElseThrow();
            var sourceEntrySpot =
                    ZLinkFrameworkRuntimeTestAccess.spots(source)
                            .nodesByName()
                            .values()
                            .iterator()
                            .next()
                            .entrySpot();
            ZLinkFrameworkRuntimeTestAccess.actors(host)
                    .setEntrySpotTargetSelector(
                            (ignoredType, ignoredTimeout) ->
                                    CompletableFuture.completedFuture(
                                            new systems.zlink.framework.runtime.actors
                                                    .ZLinkActorRuntime.EntrySpotTarget(
                                                    new systems.zlink.framework.runtime.internal
                                                            .spots.SpotTransportAddress(
                                                            MESH,
                                                            SOURCE,
                                                            sourceEntrySpot.spotId(),
                                                            sourceEntrySpot.lifecycleGeneration(),
                                                            sourceDescriptor.lifecycleGeneration(),
                                                            sourceDescriptor.lifecycleGeneration(),
                                                            sourceDescriptor.leaseGeneration(),
                                                            systems.zlink.framework.spots
                                                                    .ZLinkSpotKind.ENTRY))));
        }

        /** Placement chooses the node, so identities are tried until the target owns one. */
        String createOnTarget(Kind kind, String name, String factoryPrefix) throws Exception {
            for (int attempt = 0; attempt < 64; attempt++) {
                String id = name + "-" + kind.name().toLowerCase() + "-" + nextId++;
                if (kind == Kind.ACTOR) {
                    var result =
                            await(
                                    target.actorManager()
                                            .create(id, factoryPrefix + "actor")
                                            .submit());
                    assertInstanceOf(ZLinkActorCreateResult.Created.class, result);
                } else if (kind == Kind.PER_ACTOR_SPOT) {
                    await(
                            target.spotManager()
                                    .getOrCreate(id, factoryPrefix + "per-actor")
                                    .submit());
                } else if (kind == Kind.SPOT_WIDE_SPOT) {
                    await(
                            target.spotManager()
                                    .getOrCreate(id, factoryPrefix + "spot-wide")
                                    .submit());
                } else {
                    await(create(kind, id, factoryPrefix));
                }
                if (TARGET.equals(owner(kind, id))) return id;
            }
            return fail("no placement selected the target");
        }

        CompletableFuture<ZLinkActorJoinCompletion> beginJoinFromTarget(
                String actorId, String spotId) throws Exception {
            var joined = new CompletableFuture<ZLinkActorJoinCompletion>();
            JOINS.put(actorId, joined);
            await(
                    target.actorClient()
                            .requestToActor(actorId, new Join(spotId))
                            .timeout(WAIT)
                            .submit(String.class));
            return joined;
        }

        int activeActorCountOnSource() {
            return ZLinkFrameworkRuntimeTestAccess.actors(source).activeActorCount(MESH);
        }

        CompletionStage<ZLinkFrameworkRelocationResult> relocate(Duration deadline) {
            return source.relocate(
                    new ZLinkFrameworkRelocationOptions(
                            ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE, null, deadline));
        }

        /** Placement chooses the node, so identities are tried until the source owns one. */
        String createOnSource(Kind kind, String name, String factoryPrefix) throws Exception {
            for (int attempt = 0; attempt < 64; attempt++) {
                String id = name + "-" + kind.name().toLowerCase() + "-" + nextId++;
                await(create(kind, id, factoryPrefix));
                if (SOURCE.equals(owner(kind, id))) return id;
            }
            return fail("no placement selected the source");
        }

        PendingCreation beginHeldCreationOnSource(Kind kind, String name) throws Exception {
            for (int attempt = 0; attempt < 64; attempt++) {
                String id = name + "-" + kind.name().toLowerCase() + "-" + nextId++;
                var gate = gate(id);
                var completion = create(kind, id, "").toCompletableFuture();
                await(gate.entered);
                if (SOURCE.equals(owner(kind, id))) {
                    return new PendingCreation(id, gate, completion);
                }
                gate.release.complete(null);
                await(completion);
            }
            return fail("no placement selected the source");
        }

        private CompletionStage<?> create(Kind kind, String id, String prefix) {
            return switch (kind) {
                case ACTOR ->
                        source.actorManager()
                                .create(id, prefix + "actor")
                                .submit()
                                .thenApply(
                                        result ->
                                                assertInstanceOf(
                                                        ZLinkActorCreateResult.Created.class,
                                                        result));
                case PER_ACTOR_SPOT ->
                        source.spotManager().getOrCreate(id, prefix + "per-actor").submit();
                case SPOT_WIDE_SPOT ->
                        source.spotManager().getOrCreate(id, prefix + "spot-wide").submit();
                // An Instance Spot is placed on a connected peer first, so the target asks for it.
                case INSTANCE_SPOT ->
                        target.route()
                                .requestToSpot(id, new Touch())
                                .instanceSpot(prefix + "instance")
                                .inMesh(MESH)
                                .timeout(WAIT)
                                .submit(String.class);
            };
        }

        void remove(Kind kind, String id) throws Exception {
            assertTrue(await(beginRemove(kind, id)));
            awaitCondition(() -> owner(kind, id) == null);
        }

        CompletionStage<Boolean> beginRemove(Kind kind, String id) throws Exception {
            return switch (kind) {
                case ACTOR ->
                        source.actorManager()
                                .destroy(await(source.actorManager().find(id)).orElseThrow());
                case PER_ACTOR_SPOT, SPOT_WIDE_SPOT ->
                        source.spotManager()
                                .close(await(source.spotManager().find(id)).orElseThrow());
                case INSTANCE_SPOT ->
                        source.route()
                                .requestToSpot(id, new CloseInstance())
                                .inMesh(MESH)
                                .timeout(WAIT)
                                .submit(String.class)
                                .thenApply(ignored -> true);
            };
        }

        void join(String actorId, String spotId) throws Exception {
            assertInstanceOf(
                    ZLinkActorJoinCompletion.Accepted.class, await(beginJoin(actorId, spotId)));
        }

        CompletableFuture<ZLinkActorJoinCompletion> beginJoin(String actorId, String spotId)
                throws Exception {
            var joined = new CompletableFuture<ZLinkActorJoinCompletion>();
            JOINS.put(actorId, joined);
            await(
                    source.actorClient()
                            .requestToActor(actorId, new Join(spotId))
                            .timeout(WAIT)
                            .submit(String.class));
            return joined;
        }

        void leave(String actorId) throws Exception {
            var left = new CompletableFuture<ZLinkActorJoinCompletion>();
            JOINS.put(actorId, left);
            await(
                    source.actorClient()
                            .requestToActor(actorId, new Leave())
                            .timeout(WAIT)
                            .submit(String.class));
            assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, await(left));
        }

        /** The node that the authority record names, also for an object that is not Ready yet. */
        RoutingId owner(Kind kind, String id) {
            var read =
                    repository
                            .read(
                                    kind == Kind.ACTOR
                                            ? ZLinkAuthorityKeyCodec.actor(id)
                                            : ZLinkAuthorityKeyCodec.spot(id),
                                    () -> false)
                            .toCompletableFuture()
                            .join();
            return read instanceof ZLinkAuthoritySnapshot snapshot
                    ? snapshot.allocation().descriptor().rid()
                    : null;
        }

        long authorityOwnerGeneration(Kind kind, String id) {
            var read =
                    repository
                            .read(
                                    kind == Kind.ACTOR
                                            ? ZLinkAuthorityKeyCodec.actor(id)
                                            : ZLinkAuthorityKeyCodec.spot(id),
                                    () -> false)
                            .toCompletableFuture()
                            .join();
            return read instanceof ZLinkAuthoritySnapshot snapshot
                    ? snapshot.authorityOwnerGeneration()
                    : -1L;
        }

        java.util.Optional<ZLinkFrameworkRuntimeState> sourceDescriptorState() throws Exception {
            return await(
                            new ZLinkProviderLocationRepository(sourceStore)
                                    .listMeshNodes(
                                            MESH,
                                            systems.zlink.framework.locations.ZLinkPageRequest
                                                    .firstPage()))
                    .items()
                    .stream()
                    .filter(node -> SOURCE.equals(node.rid()))
                    .map(node -> node.state())
                    .findFirst();
        }

        boolean placementClosed() {
            var admission = ZLinkFrameworkRuntimeTestAccess.spots(source).activationAdmission(MESH);
            try (var permit = admission.acquire("probe")) {
                return false;
            } catch (systems.zlink.framework.errors.ZLinkFrameworkException closed) {
                return true;
            }
        }

        private static boolean isClosed(
                systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission admission) {
            try (var permit = admission.acquire("probe")) {
                return false;
            } catch (systems.zlink.framework.errors.ZLinkFrameworkException closed) {
                return true;
            }
        }

        boolean allAdmissionsClosed() {
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(source);
            return isClosed(spots.activationAdmission(MESH))
                    && isClosed(
                            systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess
                                    .instanceReincarnations(spots))
                    && isClosed(
                            systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess
                                    .membershipAdmissions(spots));
        }

        boolean allAdmissionsOpen() {
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(source);
            return !isClosed(spots.activationAdmission(MESH))
                    && !isClosed(
                            systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess
                                    .instanceReincarnations(spots))
                    && !isClosed(
                            systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess
                                    .membershipAdmissions(spots));
        }

        FinalInventoryObservation observeFirstFinalInventoryRead(
                Kind actorKind, String observedActorId) {
            var obs = new FinalInventoryObservation();
            var recorded = new java.util.concurrent.atomic.AtomicBoolean();
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(source);
            var actors = ZLinkFrameworkRuntimeTestAccess.actors(source);
            systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess.onFinalInventoryRead(
                    spots,
                    () -> {
                        if (!recorded.compareAndSet(false, true)) return;
                        obs.membershipActive =
                                systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess
                                        .membershipAdmissions(spots)
                                        .snapshot()
                                        .active();
                        obs.restoreActive = spots.activationAdmission(MESH).snapshot().active();
                        obs.prewarmEmpty =
                                systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess
                                        .isPrewarmEmpty(
                                                ZLinkFrameworkRuntimeTestAccess.spotRetire(source));
                        obs.membershipSettled =
                                ZLinkActorRuntimeTestAccess.membershipSettled(actors);
                        obs.ownerAtRead =
                                observedActorId == null ? null : owner(actorKind, observedActorId);
                        obs.entered.complete(null);
                    });
            return obs;
        }

        @Override
        public void close() {
            systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess.onFinalInventoryRead(
                    ZLinkFrameworkRuntimeTestAccess.spots(source), null);
            GATES.values().forEach(gate -> gate.release.complete(null));
            sourceStore.releaseHeld();
            targetStore.releaseHeld();
            try {
                target.close();
            } finally {
                source.close();
            }
        }
    }

    static final class FinalInventoryObservation {
        final CompletableFuture<Void> entered = new CompletableFuture<>();
        volatile int membershipActive = -1;
        volatile int restoreActive = -1;
        volatile boolean prewarmEmpty;
        volatile boolean membershipSettled;
        volatile RoutingId ownerAtRead;
    }

    private record HeldCall(ZLinkStoreKey key, Gate gate, BooleanSupplier condition) {
        HeldCall(ZLinkStoreKey key, Gate gate) {
            this(key, gate, () -> true);
        }
    }

    static final class HeldStore implements ZLinkLocationStore {
        private static final String COORDINATOR =
                "systems.zlink.framework.runtime.actors.ZLinkActorLocationCoordinator";
        private final ZLinkInMemoryLocationStore delegate;
        final AtomicReference<HeldCall> held = new AtomicReference<>();
        final AtomicReference<HeldCall> heldWrite = new AtomicReference<>();
        volatile Consumer<ZLinkStoreWriteRequest> onWrite;
        private volatile Consumer<ZLinkStoreKey> onRead;
        final AtomicReference<HeldCall> heldDelete = new AtomicReference<>();
        volatile ZLinkStoreKey missing;
        final AtomicReference<Gate> heldRelocatingPublish = new AtomicReference<>();
        final AtomicReference<Runnable> onRelocatingPublish = new AtomicReference<>();
        private volatile HeldCall taken;
        private volatile HeldCall takenWrite;
        private volatile Gate takenRelocatingPublish;

        /** Completes when a write leaves the source descriptor in {@code Relocating}. */
        final CompletableFuture<Void> relocatingPublished = new CompletableFuture<>();

        HeldStore(ZLinkInMemoryLocationStore delegate) {
            this.delegate = delegate;
        }

        // Both destroy submission and command receipt synchronously read the authority before
        // admission. Distinguish them from ordinary inventory reads of the same key.
        void observeDestroy(
                ZLinkStoreKey key, AtomicInteger submissions, AtomicInteger deliveries) {
            var walker = StackWalker.getInstance();
            onRead =
                    row -> {
                        if (!row.equals(key)) return;
                        walker.forEach(
                                frame -> {
                                    if (!frame.getClassName().equals(COORDINATOR)) return;
                                    switch (frame.getMethodName()) {
                                        case "destroy" -> submissions.incrementAndGet();
                                        case "receiveDestroy" -> deliveries.incrementAndGet();
                                    }
                                });
                    };
        }

        void releaseHeld() {
            for (var call : new HeldCall[] {held.get(), taken, heldWrite.get(), takenWrite}) {
                if (call != null) call.gate().release.complete(null);
            }
            for (var gate : new Gate[] {heldRelocatingPublish.get(), takenRelocatingPublish}) {
                if (gate != null) gate.release.complete(null);
            }
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            var observer = onRead;
            if (observer != null) observer.accept(key);
            if (key.equals(missing)) {
                return CompletableFuture.completedFuture(new ZLinkStoreReadMissing(Instant.now()));
            }
            var read = held.get();
            if (read == null || !read.key().equals(key) || !read.condition().getAsBoolean()) {
                return delegate.read(key, cancellation);
            }
            if (!held.compareAndSet(read, null)) {
                return delegate.read(key, cancellation);
            }
            taken = read;
            read.gate().entered.complete(null);
            return read.gate().release.thenCompose(ignored -> delegate.read(key, cancellation));
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            var observer = onWrite;
            if (observer != null) observer.accept(request);
            var deletion = heldDelete.get();
            if (deletion != null
                    && request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation instanceof ZLinkStoreDelete
                                                    && mutation.key().equals(deletion.key()))
                    && heldDelete.compareAndSet(deletion, null)) {
                deletion.gate().entered.complete(null);
                return deletion.gate()
                        .release
                        .thenCompose(ignored -> delegate.write(request, cancellation));
            }
            var write = heldWrite.get();
            CompletionStage<Void> start = CompletableFuture.completedFuture(null);
            if (write != null
                    && request.mutations().stream()
                            .anyMatch(mutation -> mutation.key().equals(write.key()))
                    && heldWrite.compareAndSet(write, null)) {
                takenWrite = write;
                write.gate().entered.complete(null);
                start = write.gate().release;
            }
            if (isSourceRelocatingDescriptorWrite(request)) {
                Runnable publishObserver = onRelocatingPublish.getAndSet(null);
                if (publishObserver != null) publishObserver.run();
                var relocatingGate = heldRelocatingPublish.get();
                if (relocatingGate != null
                        && heldRelocatingPublish.compareAndSet(relocatingGate, null)) {
                    takenRelocatingPublish = relocatingGate;
                    relocatingGate.entered.complete(null);
                    start = start.thenCompose(ignored -> relocatingGate.release);
                }
            }
            return start.thenCompose(ignored -> delegate.write(request, cancellation))
                    .thenCompose(
                            result ->
                                    new ZLinkProviderLocationRepository(delegate)
                                            .listMeshNodes(
                                                    MESH,
                                                    systems.zlink.framework.locations
                                                            .ZLinkPageRequest.firstPage())
                                            .thenApply(
                                                    page -> {
                                                        if (page.items().stream()
                                                                .anyMatch(
                                                                        node ->
                                                                                node.rid()
                                                                                                .equals(
                                                                                                        SOURCE)
                                                                                        && node
                                                                                                        .state()
                                                                                                == ZLinkFrameworkRuntimeState
                                                                                                        .RELOCATING)) {
                                                            relocatingPublished.complete(null);
                                                        }
                                                        return result;
                                                    }));
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }

        private static boolean isSourceRelocatingDescriptorWrite(ZLinkStoreWriteRequest request) {
            var sourceKey =
                    systems.zlink.framework.runtime.internal.locations
                            .ZLinkProviderDescriptorRepository.meshKey(MESH, SOURCE);
            for (var mutation : request.mutations()) {
                if (!(mutation
                        instanceof systems.zlink.framework.locationprovider.ZLinkStorePut put)) {
                    continue;
                }
                if (!sourceKey.equals(put.key())) {
                    continue;
                }
                String value = new String(put.bytes(), java.nio.charset.StandardCharsets.UTF_8);
                if (value.contains("\"relocating\"")) {
                    return true;
                }
            }
            return false;
        }
    }

    private static DefaultZLinkFrameworkOptions options(
            RoutingId rid,
            ZLinkLocationStore locations,
            String peer,
            Duration defaultRequestTimeout) {
        var options = new DefaultZLinkFrameworkOptions();
        if (defaultRequestTimeout != null) {
            options.setDefaultRequestTimeout(defaultRequestTimeout);
        }
        options.addLocationStore(locations);
        options.configureLocations().setRouteCacheMaxAge(Duration.ZERO);
        var node = options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0").setRoutingId(rid);
        if (peer != null) node.peerConnections().connect(peer);
        var objects = node.objects().server();
        objects.addEntrySpot(Lobby.class);
        objects.addActorFactory(
                "actor", Player.class, PlayerFactory.class, f -> f.recreateOnRelocation());
        objects.addActorFactory(
                "disabled-actor",
                FixedPlayer.class,
                FixedPlayerFactory.class,
                f -> f.disableRelocation());
        objects.addSpotFactory(
                "per-actor",
                PerActorRoom.class,
                f -> {
                    f.executionMode(ZLinkUserSpotExecutionMode.PER_ACTOR);
                    f.recreateOnRelocation();
                });
        objects.addSpotFactory(
                "spot-wide", WideRoom.class, f -> f.preserveStateWith(WideRoomAdapter.class));
        objects.addSpotFactory(
                "disabled-spot-wide", FixedWideRoom.class, f -> f.disableRelocation());
        objects.addInstanceSpotFactory(
                "instance", LiveInstance.class, f -> f.recreateOnRelocation());
        objects.addInstanceSpotFactory(
                "disabled-instance", FixedInstance.class, f -> f.disableRelocation());
        return options;
    }

    private static void awaitReady(ZLinkFrameworkRuntime runtime) throws Exception {
        await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
        if (!runtime.isReady()) {
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
        }
        assertTrue(runtime.isReady());
    }

    public record Join(String spotId) {}

    public record JoinEntry() {}

    public record Leave() {}

    public record LeaveViaSpot(String returnKey) {}

    public record HoldEntry(String gateKey) {}

    public record Ping() {}

    public record Touch() {}

    public record CloseInstance() {}

    /** The members shared by both Actor types. */
    public interface Member extends ZLinkActor {
        @Override
        default CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            var joined = JOINS.get(context().actorId());
            if (joined != null) joined.complete(completion);
            return CompletableFuture.completedFuture(null);
        }
    }

    public record Player(ZLinkActorContext context) implements Member {}

    public record FixedPlayer(ZLinkActorContext context) implements Member {}

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return pass("factory:" + context.actorId()).thenApply(ignored -> new Player(context));
        }
    }

    public static final class FixedPlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new FixedPlayer(context));
        }
    }

    public record Lobby(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Member> {
        @Override
        public CompletionStage<ZLinkActorCreateResponse> onCreateActor(
                Member actor, ZLinkMessage request) {
            return pass(actor.context().actorId())
                    .thenApply(ignored -> ZLinkActorCreateResponse.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Member actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Member actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void configure() {
            ENTRY_CONTEXTS.put(context.nodeRid(), context);
            context.handlers().addHandler(JoinHandler.class);
            context.handlers().addHandler(JoinEntryHandler.class);
            context.handlers().addHandler(HoldEntryHandler.class);
            context.handlers().addHandler(EntryPingHandler.class);
        }
    }

    /** The behavior shared by the User Spot types. */
    public interface Room extends ZLinkSpot<Member> {
        @Override
        default CompletionStage<Void> onInitialize() {
            return pass(context().spotId());
        }

        @Override
        default CompletionStage<Void> onClosing() {
            return pass("closing:" + context().spotId());
        }

        @Override
        default CompletionStage<Void> onJoinedActor(Member actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        default CompletionStage<Void> onLeaveActor(Member actor) {
            LEAVE_CALLBACKS
                    .computeIfAbsent(
                            context().spotId(),
                            ignored -> new java.util.concurrent.atomic.AtomicInteger())
                    .incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        default CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            JOIN_CALLBACKS
                    .computeIfAbsent(
                            context().spotId(),
                            ignored -> new java.util.concurrent.atomic.AtomicInteger())
                    .incrementAndGet();
            return pass("join:" + context().spotId())
                    .thenApply(ignored -> ZLinkSpotActorJoinResult.accept());
        }
    }

    public record PerActorRoom(ZLinkSpotContext context) implements Room {
        @Override
        public void configure() {
            context.handlers().addHandler(LeavePerActorHandler.class);
            context.handlers().addHandler(LeavePerActorViaSpotHandler.class);
            context.handlers().addHandler(JoinPerActorHandler.class);
            context.handlers().addHandler(PerActorPingHandler.class);
        }
    }

    public record WideRoom(ZLinkSpotContext context) implements Room {
        @Override
        public void configure() {
            context.handlers().addHandler(LeaveWideHandler.class);
            context.handlers().addHandler(LeaveWideViaSpotHandler.class);
            context.handlers().addHandler(JoinWideHandler.class);
            context.handlers().addHandler(WidePingHandler.class);
        }
    }

    public static final class WideRoomAdapter implements ZLinkSpotRelocationAdapter<WideRoom> {
        @Override
        public CompletionStage<byte[]> capture(
                WideRoom spot, ZLinkRelocationCancellation cancellation) {
            return pass("capture:" + spot.context().spotId()).thenApply(ignored -> new byte[0]);
        }

        @Override
        public CompletionStage<Void> restore(
                WideRoom spot, byte[] state, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public record FixedWideRoom(ZLinkSpotContext context) implements Room {}

    public record LiveInstance(ZLinkInstanceSpotContext context) implements ZLinkInstanceSpot {
        @Override
        public void configure() {
            context.handlers().addPacket(TouchHandler.class);
            context.handlers().addPacket(CloseInstanceHandler.class);
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            return pass(context.spotId());
        }
    }

    public record FixedInstance(ZLinkInstanceSpotContext context) implements ZLinkInstanceSpot {
        @Override
        public void configure() {
            context.handlers().addPacket(TouchFixedHandler.class);
        }
    }

    public static final class TouchHandler
            implements ZLinkSpotRequestHandler<LiveInstance, Touch, String> {
        @Override
        public CompletionStage<String> handle(LiveInstance spot, Touch request) {
            return CompletableFuture.completedFuture(spot.context().nodeRid().toString());
        }
    }

    public static final class TouchFixedHandler
            implements ZLinkSpotRequestHandler<FixedInstance, Touch, String> {
        @Override
        public CompletionStage<String> handle(FixedInstance spot, Touch request) {
            return CompletableFuture.completedFuture(spot.context().nodeRid().toString());
        }
    }

    public static final class CloseInstanceHandler
            implements ZLinkSpotRequestHandler<LiveInstance, CloseInstance, String> {
        @Override
        public CompletionStage<String> handle(LiveInstance spot, CloseInstance request) {
            spot.context().close();
            return CompletableFuture.completedFuture("closing");
        }
    }

    public static final class JoinHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Member, Join, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Member actor, ZLinkMessageContext context, Join request) {
            actor.context().joinSpot(request.spotId()).timeout(WAIT).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class JoinEntryHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Member, JoinEntry, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Member actor, ZLinkMessageContext context, JoinEntry request) {
            actor.context().joinEntrySpot().timeout(WAIT).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class LeavePerActorHandler
            implements ZLinkSpotActorRequestHandler<PerActorRoom, Member, Leave, String> {
        @Override
        public CompletionStage<String> handle(
                PerActorRoom spot, Member actor, ZLinkMessageContext context, Leave request) {
            actor.context().joinEntrySpot().defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class LeaveWideHandler
            implements ZLinkSpotActorRequestHandler<WideRoom, Member, Leave, String> {
        @Override
        public CompletionStage<String> handle(
                WideRoom spot, Member actor, ZLinkMessageContext context, Leave request) {
            actor.context().joinEntrySpot().defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class LeavePerActorViaSpotHandler
            implements ZLinkSpotActorRequestHandler<PerActorRoom, Member, LeaveViaSpot, String> {
        @Override
        public CompletionStage<String> handle(
                PerActorRoom spot,
                Member actor,
                ZLinkMessageContext context,
                LeaveViaSpot request) {
            return invokeLeaveViaSpot(spot.context(), actor, request.returnKey());
        }
    }

    public static final class LeaveWideViaSpotHandler
            implements ZLinkSpotActorRequestHandler<WideRoom, Member, LeaveViaSpot, String> {
        @Override
        public CompletionStage<String> handle(
                WideRoom spot, Member actor, ZLinkMessageContext context, LeaveViaSpot request) {
            return invokeLeaveViaSpot(spot.context(), actor, request.returnKey());
        }
    }

    public static final class JoinPerActorHandler
            implements ZLinkSpotActorRequestHandler<PerActorRoom, Member, Join, String> {
        @Override
        public CompletionStage<String> handle(
                PerActorRoom spot, Member actor, ZLinkMessageContext context, Join request) {
            actor.context().joinSpot(request.spotId()).timeout(WAIT).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class JoinWideHandler
            implements ZLinkSpotActorRequestHandler<WideRoom, Member, Join, String> {
        @Override
        public CompletionStage<String> handle(
                WideRoom spot, Member actor, ZLinkMessageContext context, Join request) {
            actor.context().joinSpot(request.spotId()).timeout(WAIT).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    private static CompletionStage<String> invokeLeaveViaSpot(
            ZLinkSpotContext spotContext, Member actor, String returnKey) {
        CompletionStage<Void> leaving = spotContext.leaveActor(actor);
        if (returnKey != null && !returnKey.isEmpty()) {
            var gate = GATES.get(returnKey);
            if (gate != null) gate.entered.complete(null);
        }
        return leaving.handle(
                (ignored, failure) -> {
                    if (failure == null) return "left";
                    Throwable cause =
                            failure instanceof CompletionException && failure.getCause() != null
                                    ? failure.getCause()
                                    : failure;
                    if (cause
                            instanceof
                            systems.zlink.framework.errors.ZLinkFrameworkException framework) {
                        return "error:" + framework.kind().name();
                    }
                    return "error:" + cause.getClass().getSimpleName() + ":" + cause.getMessage();
                });
    }

    public static final class HoldEntrySpotTimer
            implements systems.zlink.framework.spots.ZLinkSpotTimerHandler<ZLinkSpot<?>> {
        @Override
        public CompletionStage<Void> handle(
                ZLinkSpot<?> spot, systems.zlink.framework.spots.ZLinkTimerTick tick) {
            return pass("entry-hold");
        }
    }

    public static final class HoldEntryHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Member, HoldEntry, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Member actor, ZLinkMessageContext context, HoldEntry request) {
            return pass(request.gateKey()).thenApply(ignored -> "released");
        }
    }

    public static final class EntryPingHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Member, Ping, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Member actor, ZLinkMessageContext context, Ping request) {
            return CompletableFuture.completedFuture("pong:" + spot.context().nodeRid());
        }
    }

    public static final class PerActorPingHandler
            implements ZLinkSpotActorRequestHandler<PerActorRoom, Member, Ping, String> {
        @Override
        public CompletionStage<String> handle(
                PerActorRoom spot, Member actor, ZLinkMessageContext context, Ping request) {
            return CompletableFuture.completedFuture("pong:" + spot.context().nodeRid());
        }
    }

    public static final class WidePingHandler
            implements ZLinkSpotActorRequestHandler<WideRoom, Member, Ping, String> {
        @Override
        public CompletionStage<String> handle(
                WideRoom spot, Member actor, ZLinkMessageContext context, Ping request) {
            return CompletableFuture.completedFuture("pong:" + spot.context().nodeRid());
        }
    }
}
