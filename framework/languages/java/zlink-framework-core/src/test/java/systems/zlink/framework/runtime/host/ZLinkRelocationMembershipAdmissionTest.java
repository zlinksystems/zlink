/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.MESH;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.SOURCE;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.TARGET;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.WAIT;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.assertRelocated;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.await;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.awaitCondition;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.clearGates;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.entryContext;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.gate;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.joinCallbackCount;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.leaveCallbackCount;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.FixedPlayer;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.FixedPlayerFactory;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.HoldEntrySpotTimer;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.Hosts;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.Join;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.Kind;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.LeaveViaSpot;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.LiveInstance;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.Lobby;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.PerActorRoom;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.Ping;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.Player;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.PlayerFactory;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.WideRoom;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkStreamError;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.Socket;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

/**
 * Membership admission while a host relocates (spec 05-host-relocation-flow §4, §7, §15): accepted
 * transitions finish before the inventory is fixed, and new membership admission is refused while
 * the host is {@code Relocating}.
 */
final class ZLinkRelocationMembershipAdmissionTest {
    @AfterEach
    void releaseGates() {
        var failingGate = FAILING_FACTORY_GATE.getAndSet(null);
        if (failingGate != null) failingGate.release.complete(null);
        clearGates();
    }

    /** Membership leave is refused while the host is {@code Relocating} (§15). */
    @ParameterizedTest
    @EnumSource(
            value = Kind.class,
            names = {"SPOT_WIDE_SPOT", "PER_ACTOR_SPOT"})
    void actorLeaveIsRefusedWhileHostIsRelocating(Kind kind) throws Exception {
        try (var hosts = new Hosts()) {
            String room = hosts.createOnSource(kind, "room", "");
            String member = hosts.createOnSource(Kind.ACTOR, "member", "");
            hosts.join(member, room);

            var relocatingPublish = hosts.holdRelocatingPublish();
            var relocation = hosts.relocate(WAIT);
            await(relocatingPublish.entered);
            assertEquals(ZLinkFrameworkRuntimeState.RELOCATING, hosts.source.status().state());

            String leaveResult =
                    await(
                            hosts.source
                                    .actorClient()
                                    .requestToActor(member, new LeaveViaSpot(""))
                                    .timeout(WAIT)
                                    .submit(String.class));

            int leaveCallbacksBeforeRelease = leaveCallbackCount(room);
            relocatingPublish.release.complete(null);
            assertRelocated(relocation);

            var memberOwner = hosts.owner(Kind.ACTOR, member);
            var roomOwner = hosts.owner(kind, room);
            int sourceActors = hosts.activeActorCountOnSource();
            var memberSpot =
                    await(hosts.target.actorManager().findSpot(member))
                            .map(spot -> spot.spotId())
                            .orElse("<absent>");
            String leaveAfterRelocation =
                    memberOwner.equals(TARGET) && room.equals(memberSpot)
                            ? await(
                                    hosts.target
                                            .actorClient()
                                            .requestToActor(member, new LeaveViaSpot(""))
                                            .timeout(WAIT)
                                            .submit(String.class))
                            : "<skipped>";
            var memberSpotAfterLeave =
                    await(hosts.target.actorManager().findSpot(member))
                            .map(spot -> spot.spotId())
                            .orElse("<absent>");
            assertEquals("error:UNAVAILABLE", leaveResult);
            assertEquals(
                    0, leaveCallbacksBeforeRelease, "onLeaveActor must not run on refused leave");
            assertEquals(ZLinkFrameworkRuntimeState.RELOCATED, hosts.source.status().state());
            assertEquals(TARGET, roomOwner);
            assertEquals(TARGET, memberOwner);
            assertEquals(room, memberSpot);
            assertEquals(0, sourceActors);
            assertEquals("left", leaveAfterRelocation);
            assertTrue(
                    !room.equals(memberSpotAfterLeave) && !"<absent>".equals(memberSpotAfterLeave),
                    "expected member to move to Entry Spot on target after relocation, got "
                            + memberSpotAfterLeave);
        }
    }

    /** Inbound Actor join to a User Spot is refused while the host is {@code Relocating} (§15). */
    @ParameterizedTest
    @EnumSource(
            value = Kind.class,
            names = {"SPOT_WIDE_SPOT", "PER_ACTOR_SPOT"})
    void inboundJoinToUserSpotIsRefusedWhileHostIsRelocating(Kind kind) throws Exception {
        try (var hosts = new Hosts()) {
            String room = hosts.createOnSource(kind, "room", "");
            String incoming = hosts.createOnTarget(Kind.ACTOR, "incoming", "");

            var relocatingPublish = hosts.holdRelocatingPublish();
            var relocation = hosts.relocate(WAIT);
            await(relocatingPublish.entered);
            assertEquals(ZLinkFrameworkRuntimeState.RELOCATING, hosts.source.status().state());

            var joined = hosts.beginJoinFromTarget(incoming, room);
            var joinCompletion = await(joined);
            int joinCallbacksOnSource = joinCallbackCount(room);

            relocatingPublish.release.complete(null);
            assertRelocated(relocation);

            var roomOwner = hosts.owner(kind, room);
            var incomingOwner = hosts.owner(Kind.ACTOR, incoming);
            int sourceActors = hosts.activeActorCountOnSource();
            String ping =
                    await(
                            hosts.target
                                    .actorClient()
                                    .requestToActor(incoming, new Ping())
                                    .timeout(WAIT)
                                    .submit(String.class));
            var failed = assertInstanceOf(ZLinkActorJoinCompletion.Failed.class, joinCompletion);
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, failed.kind());
            assertEquals(0, joinCallbacksOnSource, "onActorJoin must not run on relocating host");
            assertEquals(ZLinkFrameworkRuntimeState.RELOCATED, hosts.source.status().state());
            assertEquals(TARGET, roomOwner);
            assertEquals(TARGET, incomingOwner);
            assertEquals(0, sourceActors);
            assertEquals("pong:" + TARGET, ping);
        }
    }

    /**
     * Inbound Actor join to an Entry Spot is refused while the host is {@code Relocating} (§15).
     */
    @Test
    void inboundJoinToEntrySpotIsRefusedWhileHostIsRelocating() throws Exception {
        try (var hosts = new Hosts()) {
            String incoming = hosts.createOnTarget(Kind.ACTOR, "incoming", "");

            var relocatingPublish = hosts.holdRelocatingPublish();
            var relocation = hosts.relocate(WAIT);
            await(relocatingPublish.entered);
            assertEquals(ZLinkFrameworkRuntimeState.RELOCATING, hosts.source.status().state());

            var actorAuthority =
                    await(
                            ZLinkFrameworkRuntimeTestAccess.actors(hosts.target)
                                    .readActorJoinAuthority(incoming));
            var sourceDescriptor =
                    await(
                                    new ZLinkProviderLocationRepository(hosts.sourceStore)
                                            .listMeshNodes(MESH, ZLinkPageRequest.firstPage()))
                            .items()
                            .stream()
                            .filter(node -> SOURCE.equals(node.rid()))
                            .findFirst()
                            .orElseThrow();
            var sourceEntrySpot =
                    ZLinkFrameworkRuntimeTestAccess.spots(hosts.source)
                            .nodesByName()
                            .values()
                            .iterator()
                            .next()
                            .entrySpot();
            var targetMesh = ZLinkFrameworkRuntimeTestAccess.meshNode(hosts.target, MESH);
            var canonicalRequest =
                    new ZLinkInternalMeshNode.CanonicalActorJoinRequest(
                            new ZLinkBackendActorRef(
                                    TARGET, incoming, actorAuthority.objectGeneration()),
                            actorAuthority.ownerNodeGeneration(),
                            actorAuthority.authorityOwnerGeneration(),
                            actorAuthority.ownerLeaseGeneration(),
                            SOURCE,
                            sourceDescriptor.lifecycleGeneration(),
                            sourceEntrySpot.spotId(),
                            sourceEntrySpot.lifecycleGeneration(),
                            sourceDescriptor.lifecycleGeneration(),
                            sourceDescriptor.leaseGeneration(),
                            true,
                            "ZLinkFrameworkActorJoinRequest",
                            "application/octet-stream",
                            new byte[0]);
            String entryJoinOutcome;
            try {
                var reply = await(targetMesh.requestCanonicalActorJoin(canonicalRequest, WAIT));
                entryJoinOutcome = "accepted=" + reply.accepted();
            } catch (Exception failure) {
                Throwable cause = failure.getCause() != null ? failure.getCause() : failure;
                if (cause instanceof ZLinkFrameworkException framework) {
                    entryJoinOutcome = "error:" + framework.kind().name();
                } else {
                    entryJoinOutcome =
                            "error:" + cause.getClass().getSimpleName() + ":" + cause.getMessage();
                }
            }

            relocatingPublish.release.complete(null);
            assertRelocated(relocation);

            var incomingOwner = hosts.owner(Kind.ACTOR, incoming);
            int sourceActors = hosts.activeActorCountOnSource();
            String ping =
                    await(
                            hosts.target
                                    .actorClient()
                                    .requestToActor(incoming, new Ping())
                                    .timeout(WAIT)
                                    .submit(String.class));
            assertEquals("error:UNAVAILABLE", entryJoinOutcome);
            assertEquals(ZLinkFrameworkRuntimeState.RELOCATED, hosts.source.status().state());
            assertEquals(TARGET, incomingOwner);
            assertEquals(0, sourceActors);
            assertEquals("pong:" + TARGET, ping);
        }
    }

    /**
     * Spec §17: while the host is {@code Relocating}, leave for A, outbound Join for B, and inbound
     * Join for C are all refused with {@code UNAVAILABLE} and no {@code onLeaveActor} callback
     * runs. Once relocated, A and B remain in their original Spot on the target and C remains on
     * its original node.
     */
    @ParameterizedTest
    @EnumSource(
            value = Kind.class,
            names = {"SPOT_WIDE_SPOT", "PER_ACTOR_SPOT"})
    void membershipChangesAreRefusedWhileHostIsRelocating(Kind kind) throws Exception {
        try (var hosts = new Hosts()) {
            String room = hosts.createOnSource(kind, "room", "");
            String memberA = hosts.createOnSource(Kind.ACTOR, "member-a", "");
            String memberB = hosts.createOnSource(Kind.ACTOR, "member-b", "");
            hosts.join(memberA, room);
            hosts.join(memberB, room);

            String otherRoom = hosts.createOnTarget(kind, "other-room", "");
            String incomingC = hosts.createOnTarget(Kind.ACTOR, "incoming-c", "");
            String incomingCSpotBefore =
                    await(hosts.target.actorManager().findSpot(incomingC))
                            .map(spot -> spot.spotId())
                            .orElse("<absent>");

            int joinCallbacksBeforeRelocate = joinCallbackCount(room);
            var relocatingPublish = hosts.holdRelocatingPublish();
            var relocation = hosts.relocate(WAIT);
            await(relocatingPublish.entered);
            assertEquals(ZLinkFrameworkRuntimeState.RELOCATING, hosts.source.status().state());

            String leaveResult =
                    await(
                            hosts.source
                                    .actorClient()
                                    .requestToActor(memberA, new LeaveViaSpot(""))
                                    .timeout(WAIT)
                                    .submit(String.class));
            String outboundJoinOutcome;
            try {
                var outboundJoin = await(hosts.beginJoin(memberB, otherRoom));
                var outboundFailed =
                        assertInstanceOf(ZLinkActorJoinCompletion.Failed.class, outboundJoin);
                outboundJoinOutcome = "error:" + outboundFailed.kind().name();
            } catch (java.util.concurrent.ExecutionException failure) {
                var framework = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
                outboundJoinOutcome = "error:" + framework.kind().name();
            }
            var inboundJoin = await(hosts.beginJoinFromTarget(incomingC, room));

            int leaveCallbacksBeforeRelease = leaveCallbackCount(room);
            int joinCallbacksDuringRelocate = joinCallbackCount(room) - joinCallbacksBeforeRelocate;

            relocatingPublish.release.complete(null);
            assertRelocated(relocation);

            var inboundFailed =
                    assertInstanceOf(ZLinkActorJoinCompletion.Failed.class, inboundJoin);
            assertEquals("error:UNAVAILABLE", leaveResult);
            assertEquals("error:UNAVAILABLE", outboundJoinOutcome);
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, inboundFailed.kind());
            assertEquals(0, leaveCallbacksBeforeRelease);
            assertEquals(0, joinCallbacksDuringRelocate);
            assertEquals(ZLinkFrameworkRuntimeState.RELOCATED, hosts.source.status().state());
            assertEquals(TARGET, hosts.owner(kind, room));
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, memberA));
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, memberB));
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, incomingC));
            assertEquals(
                    room,
                    await(hosts.target.actorManager().findSpot(memberA))
                            .map(spot -> spot.spotId())
                            .orElse("<absent>"));
            assertEquals(
                    room,
                    await(hosts.target.actorManager().findSpot(memberB))
                            .map(spot -> spot.spotId())
                            .orElse("<absent>"));
            assertEquals(
                    incomingCSpotBefore,
                    await(hosts.target.actorManager().findSpot(incomingC))
                            .map(spot -> spot.spotId())
                            .orElse("<absent>"),
                    "C must remain in its original Spot");
            assertEquals(0, hosts.activeActorCountOnSource());
        }
    }

    /** An accepted leave finishes before the host publishes {@code Relocating} (§7, §17). */
    @Test
    void leaveAcceptedBeforePlacementClosesFinishesBeforeInventory() throws Exception {
        try (var hosts = new Hosts()) {
            String room = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "room", "");
            String member = hosts.createOnSource(Kind.ACTOR, "member", "");
            hosts.join(member, room);

            var entryHold = gate("entry-hold");
            var sourceEntry = entryContext(SOURCE);
            var holdTimer =
                    await(
                            sourceEntry.addTimer(
                                    "hold-entry",
                                    Duration.ofMillis(1),
                                    HoldEntrySpotTimer.class,
                                    null));
            await(entryHold.entered);
            holdTimer.cancel();

            var leaveReturned = gate("leave-returned");
            var leaving =
                    hosts.source
                            .actorClient()
                            .requestToActor(member, new LeaveViaSpot("leave-returned"))
                            .timeout(WAIT)
                            .submit(String.class)
                            .toCompletableFuture();
            await(leaveReturned.entered);

            var inventory = hosts.observeFirstFinalInventoryRead(Kind.ACTOR, member);
            var relocation = hosts.relocate(WAIT);
            awaitCondition(hosts::allAdmissionsClosed);
            assertFalse(
                    inventory.entered.isDone(),
                    "final inventory must wait until accepted leave finishes");

            entryHold.release.complete(null);
            assertEquals("left", await(leaving));
            assertRelocated(relocation);

            assertTrue(inventory.entered.isDone(), "final inventory must have been read");
            assertEquals(
                    0,
                    inventory.membershipActive,
                    "accepted leave must be terminal before final inventory read");
            assertTrue(
                    inventory.membershipSettled,
                    "membership settlement must be complete before final inventory read");
            assertEquals(ZLinkFrameworkRuntimeState.RELOCATED, hosts.source.status().state());
            assertEquals(TARGET, hosts.owner(Kind.SPOT_WIDE_SPOT, room));
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, member));
            assertEquals(0, hosts.activeActorCountOnSource());
        }
    }

    /** Membership admission reopens when relocation is blocked and the host stays Serving. */
    @Test
    void membershipAdmissionReopensWhenRelocationStaysServing() throws Exception {
        try (var hosts = new Hosts()) {
            String room = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "room", "");
            String member = hosts.createOnSource(Kind.ACTOR, "member", "");
            String incoming = hosts.createOnTarget(Kind.ACTOR, "incoming", "");
            hosts.join(member, room);

            var fixedGate = gate("fixed-actor");
            var fixedCreate =
                    hosts.source
                            .actorManager()
                            .create("fixed-actor", "disabled-actor")
                            .submit()
                            .toCompletableFuture();
            await(fixedGate.entered);

            var relocation = hosts.relocate(WAIT);
            awaitCondition(hosts::allAdmissionsClosed);

            String leaveWhileClosed =
                    await(
                            hosts.source
                                    .actorClient()
                                    .requestToActor(member, new LeaveViaSpot(""))
                                    .timeout(WAIT)
                                    .submit(String.class));
            assertEquals("error:UNAVAILABLE", leaveWhileClosed);

            fixedGate.release.complete(null);
            await(fixedCreate);

            var blocked = await(relocation);
            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, blocked.outcome());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, hosts.source.status().state());
            assertTrue(hosts.allAdmissionsOpen());

            String leaveResult =
                    await(
                            hosts.source
                                    .actorClient()
                                    .requestToActor(member, new LeaveViaSpot(""))
                                    .timeout(WAIT)
                                    .submit(String.class));
            assertEquals("left", leaveResult);

            var joined = hosts.beginJoinFromTarget(incoming, room);
            var joinCompletion = await(joined);
            assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, joinCompletion);
            assertEquals(SOURCE, hosts.owner(Kind.ACTOR, incoming));
        }
    }

    /**
     * An accepted inbound User Spot Join held in {@code onActorJoin} finishes before {@code
     * Relocating} is published, completes as {@code Accepted}, and is relocated once with its final
     * membership (§7, §17).
     */
    @ParameterizedTest
    @EnumSource(
            value = Kind.class,
            names = {"SPOT_WIDE_SPOT", "PER_ACTOR_SPOT"})
    void inboundJoinAcceptedInsideCallbackFinishesBeforeRelocating(Kind kind) throws Exception {
        try (var hosts = new Hosts()) {
            String room = hosts.createOnSource(kind, "room", "");
            String incoming = hosts.createOnTarget(Kind.ACTOR, "incoming", "");
            long ownerGenBeforeJoin = hosts.authorityOwnerGeneration(Kind.ACTOR, incoming);

            var joinAdmission = gate("join:" + room);
            var joined = hosts.beginJoinFromTarget(incoming, room);
            await(joinAdmission.entered);

            var inventory = hosts.observeFirstFinalInventoryRead(Kind.ACTOR, incoming);
            var relocation = hosts.relocate(WAIT);
            awaitCondition(hosts::allAdmissionsClosed);
            assertFalse(
                    inventory.entered.isDone(),
                    "final inventory must wait until accepted inbound Join finishes");

            joinAdmission.release.complete(null);
            var joinCompletion = await(joined);
            assertRelocated(relocation);

            assertTrue(inventory.entered.isDone(), "final inventory must have been read");
            assertEquals(
                    0,
                    inventory.membershipActive,
                    "accepted inbound Join admission must be released before final inventory read");
            assertEquals(
                    0,
                    inventory.restoreActive,
                    "target Restore admission must be released before final inventory read");
            assertTrue(
                    inventory.prewarmEmpty,
                    "target Join attempt must be terminal before final inventory read");
            assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, joinCompletion);
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, incoming));
            assertEquals(TARGET, hosts.owner(kind, room));
            assertEquals(
                    ownerGenBeforeJoin + 2, hosts.authorityOwnerGeneration(Kind.ACTOR, incoming));
            assertEquals(
                    room,
                    await(hosts.target.actorManager().findSpot(incoming))
                            .map(spot -> spot.spotId())
                            .orElse("<absent>"));
            assertEquals(0, hosts.activeActorCountOnSource());
        }
    }

    /**
     * An accepted inbound User Spot Join paused after admission reply and before prepare finishes
     * before {@code Relocating} is published, completes as {@code Accepted}, and is relocated once
     * with its final membership (§7, §17).
     */
    @ParameterizedTest
    @EnumSource(
            value = Kind.class,
            names = {"SPOT_WIDE_SPOT", "PER_ACTOR_SPOT"})
    void inboundJoinAcceptedBeforePrepareFinishesBeforeRelocating(Kind kind) throws Exception {
        try (var hosts = new Hosts()) {
            String room = hosts.createOnSource(kind, "room", "");
            String incoming = hosts.createOnTarget(Kind.ACTOR, "incoming", "");
            long ownerGenBeforeJoin = hosts.authorityOwnerGeneration(Kind.ACTOR, incoming);

            var beforePrepare = hosts.holdBeforePrepareOnTarget(incoming);
            var joined = hosts.beginJoinFromTarget(incoming, room);
            await(beforePrepare.entered);
            assertEquals(1, joinCallbackCount(room));

            var inventory = hosts.observeFirstFinalInventoryRead(Kind.ACTOR, incoming);
            var relocation = hosts.relocate(WAIT);
            awaitCondition(hosts::allAdmissionsClosed);
            assertFalse(
                    inventory.entered.isDone(),
                    "final inventory must wait until accepted inbound Join finishes");

            beforePrepare.release.complete(null);
            var joinCompletion = await(joined);
            assertRelocated(relocation);

            assertTrue(inventory.entered.isDone(), "final inventory must have been read");
            assertEquals(
                    0,
                    inventory.membershipActive,
                    "accepted inbound Join admission must be released before final inventory read");
            assertEquals(
                    0,
                    inventory.restoreActive,
                    "target Restore admission must be released before final inventory read");
            assertTrue(
                    inventory.prewarmEmpty,
                    "target Join attempt must be terminal before final inventory read");
            assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, joinCompletion);
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, incoming));
            assertEquals(TARGET, hosts.owner(kind, room));
            assertEquals(
                    ownerGenBeforeJoin + 2, hosts.authorityOwnerGeneration(Kind.ACTOR, incoming));
            assertEquals(
                    room,
                    await(hosts.target.actorManager().findSpot(incoming))
                            .map(spot -> spot.spotId())
                            .orElse("<absent>"));
            assertEquals(0, hosts.activeActorCountOnSource());
        }
    }

    /**
     * An accepted inbound User Spot Join paused during target Restore finishes before {@code
     * Relocating} is published, completes as {@code Accepted}, and is relocated once with its final
     * membership (§7, §17).
     */
    @ParameterizedTest
    @EnumSource(
            value = Kind.class,
            names = {"SPOT_WIDE_SPOT", "PER_ACTOR_SPOT"})
    void inboundJoinAcceptedDuringRestoreFinishesBeforeRelocating(Kind kind) throws Exception {
        try (var hosts = new Hosts()) {
            String room = hosts.createOnSource(kind, "room", "");
            String incoming = hosts.createOnTarget(Kind.ACTOR, "incoming", "");
            long ownerGenBeforeJoin = hosts.authorityOwnerGeneration(Kind.ACTOR, incoming);

            var restoreGate = gate("factory:" + incoming);
            var joined = hosts.beginJoinFromTarget(incoming, room);
            await(restoreGate.entered);

            var inventory = hosts.observeFirstFinalInventoryRead(Kind.ACTOR, incoming);
            var relocation = hosts.relocate(WAIT);
            awaitCondition(hosts::allAdmissionsClosed);
            assertFalse(
                    inventory.entered.isDone(),
                    "final inventory must wait until accepted inbound Join finishes");

            restoreGate.release.complete(null);
            var joinCompletion = await(joined);
            assertRelocated(relocation);

            assertTrue(inventory.entered.isDone(), "final inventory must have been read");
            assertEquals(
                    0,
                    inventory.membershipActive,
                    "accepted inbound Join admission must be released before final inventory read");
            assertEquals(
                    0,
                    inventory.restoreActive,
                    "target Restore admission must be released before final inventory read");
            assertTrue(
                    inventory.prewarmEmpty,
                    "target Join attempt must be terminal before final inventory read");
            assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, joinCompletion);
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, incoming));
            assertEquals(TARGET, hosts.owner(kind, room));
            assertEquals(
                    ownerGenBeforeJoin + 2, hosts.authorityOwnerGeneration(Kind.ACTOR, incoming));
            assertEquals(
                    room,
                    await(hosts.target.actorManager().findSpot(incoming))
                            .map(spot -> spot.spotId())
                            .orElse("<absent>"));
            assertEquals(0, hosts.activeActorCountOnSource());
        }
    }

    /**
     * An accepted inbound Entry Spot Join paused after admission reply and before prepare finishes
     * before {@code Relocating} is published, completes as {@code Accepted}, and is relocated once
     * (§7, §17).
     */
    @Test
    void inboundEntryJoinAcceptedBeforePrepareFinishesBeforeRelocating() throws Exception {
        try (var hosts = new Hosts()) {
            String incoming = hosts.createOnTarget(Kind.ACTOR, "incoming", "");
            long ownerGenBeforeJoin = hosts.authorityOwnerGeneration(Kind.ACTOR, incoming);

            var beforePrepare = hosts.holdBeforePrepareOnTarget(incoming);
            var joined = hosts.beginJoinEntryFromTarget(incoming);
            await(beforePrepare.entered);

            var inventory = hosts.observeFirstFinalInventoryRead(Kind.ACTOR, incoming);
            var relocation = hosts.relocate(WAIT);
            awaitCondition(hosts::allAdmissionsClosed);
            assertFalse(
                    inventory.entered.isDone(),
                    "final inventory must wait until accepted inbound Entry Join finishes");

            beforePrepare.release.complete(null);
            var joinCompletion = await(joined);
            assertRelocated(relocation);

            assertTrue(inventory.entered.isDone(), "final inventory must have been read");
            assertEquals(
                    0,
                    inventory.membershipActive,
                    "accepted inbound Entry Join admission must be released before final inventory"
                            + " read");
            assertEquals(
                    0,
                    inventory.restoreActive,
                    "target Restore admission must be released before final inventory read");
            assertTrue(
                    inventory.prewarmEmpty,
                    "target Join attempt must be terminal before final inventory read");
            assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, joinCompletion);
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, incoming));
            assertEquals(
                    ownerGenBeforeJoin + 2, hosts.authorityOwnerGeneration(Kind.ACTOR, incoming));
            assertEquals(0, hosts.activeActorCountOnSource());
        }
    }

    /**
     * An accepted inbound Entry Spot Join paused during target Restore finishes before {@code
     * Relocating} is published, completes as {@code Accepted}, and is relocated once (§7, §17).
     */
    @Test
    void inboundEntryJoinAcceptedDuringRestoreFinishesBeforeRelocating() throws Exception {
        try (var hosts = new Hosts()) {
            String incoming = hosts.createOnTarget(Kind.ACTOR, "incoming", "");
            long ownerGenBeforeJoin = hosts.authorityOwnerGeneration(Kind.ACTOR, incoming);

            var restoreGate = gate("factory:" + incoming);
            var joined = hosts.beginJoinEntryFromTarget(incoming);
            await(restoreGate.entered);

            var inventory = hosts.observeFirstFinalInventoryRead(Kind.ACTOR, incoming);
            var relocation = hosts.relocate(WAIT);
            awaitCondition(hosts::allAdmissionsClosed);
            assertFalse(
                    inventory.entered.isDone(),
                    "final inventory must wait until accepted inbound Entry Join finishes");

            restoreGate.release.complete(null);
            var joinCompletion = await(joined);
            assertRelocated(relocation);

            assertTrue(inventory.entered.isDone(), "final inventory must have been read");
            assertEquals(
                    0,
                    inventory.membershipActive,
                    "accepted inbound Entry Join admission must be released before final inventory"
                            + " read");
            assertEquals(
                    0,
                    inventory.restoreActive,
                    "target Restore admission must be released before final inventory read");
            assertTrue(
                    inventory.prewarmEmpty,
                    "target Join attempt must be terminal before final inventory read");
            assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, joinCompletion);
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, incoming));
            assertEquals(
                    ownerGenBeforeJoin + 2, hosts.authorityOwnerGeneration(Kind.ACTOR, incoming));
            assertEquals(0, hosts.activeActorCountOnSource());
        }
    }

    /**
     * A deferred Join accepted on the source before placement closes finishes committing before
     * {@code Relocating} is published, and the departed Actor stays on its destination node (§7,
     * §17).
     */
    @ParameterizedTest
    @EnumSource(
            value = Kind.class,
            names = {"SPOT_WIDE_SPOT", "PER_ACTOR_SPOT"})
    void outboundDeferredJoinAcceptedBeforePlacementClosesStaysOnTarget(Kind kind)
            throws Exception {
        try (var hosts = new Hosts()) {
            String sourceRoom = hosts.createOnSource(kind, "source-room", "");
            String member = hosts.createOnSource(Kind.ACTOR, "member", "");
            hosts.join(member, sourceRoom);
            String targetRoom = hosts.createOnTarget(kind, "target-room", "");
            long ownerGenBeforeJoin = hosts.authorityOwnerGeneration(Kind.ACTOR, member);

            var joinAdmission = gate("join:" + targetRoom);
            var joined = hosts.beginJoin(member, targetRoom);
            await(joinAdmission.entered);

            var inventory = hosts.observeFirstFinalInventoryRead(Kind.ACTOR, member);
            var relocation = hosts.relocate(WAIT);
            awaitCondition(hosts::allAdmissionsClosed);
            assertFalse(
                    inventory.entered.isDone(),
                    "final inventory must wait until accepted outbound deferred Join finishes");

            joinAdmission.release.complete(null);
            var joinCompletion = await(joined);
            assertRelocated(relocation);

            assertTrue(inventory.entered.isDone(), "final inventory must have been read");
            assertTrue(
                    inventory.membershipSettled,
                    "accepted outbound deferred Join completion must finish before final inventory"
                            + " read");
            assertEquals(
                    TARGET,
                    inventory.ownerAtRead,
                    "accepted outbound deferred Join must commit before final inventory read");
            assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, joinCompletion);
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, member));
            assertEquals(
                    ownerGenBeforeJoin + 1, hosts.authorityOwnerGeneration(Kind.ACTOR, member));
            assertEquals(
                    targetRoom,
                    await(hosts.target.actorManager().findSpot(member))
                            .map(spot -> spot.spotId())
                            .orElse("<absent>"));
            assertEquals(0, hosts.activeActorCountOnSource());
        }
    }

    /**
     * When the relocation deadline expires while an accepted inbound Join is still running,
     * relocation ends as {@code Blocked/DeadlineExceeded}, admission reopens, and the Join
     * completes (§7).
     */
    @Test
    void relocationDeadlineReopensAdmissionAndAllowsAcceptedJoinToFinish() throws Exception {
        try (var hosts = new Hosts()) {
            String room = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "room", "");
            String incoming = hosts.createOnTarget(Kind.ACTOR, "incoming", "");

            var joinAdmission = gate("join:" + room);
            var joined = hosts.beginJoinFromTarget(incoming, room);
            await(joinAdmission.entered);

            var relocation = hosts.relocate(Duration.ofMillis(400));
            awaitCondition(hosts::allAdmissionsClosed);
            assertFalse(
                    relocation.toCompletableFuture().isDone(),
                    "relocation must still be running after admission closes");
            assertFalse(
                    joined.toCompletableFuture().isDone(),
                    "accepted inbound Join must still be waiting before deadline expiration");

            var blocked = await(relocation);
            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, blocked.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.DEADLINE_EXCEEDED, blocked.reason());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, hosts.source.status().state());
            assertEquals(
                    java.util.Optional.of(ZLinkFrameworkRuntimeState.SERVING),
                    hosts.sourceDescriptorState());
            assertTrue(hosts.allAdmissionsOpen());

            joinAdmission.release.complete(null);
            var joinCompletion = await(joined);
            assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, joinCompletion);
            assertEquals(SOURCE, hosts.owner(Kind.ACTOR, incoming));
            assertEquals(
                    room,
                    await(hosts.source.actorManager().findSpot(incoming))
                            .map(spot -> spot.spotId())
                            .orElse("<absent>"));
        }
    }

    /**
     * An accepted inbound Join whose preparation expires releases its admission so relocation
     * completes without waiting indefinitely (§7).
     */
    @Test
    void expiredInboundJoinPreparationReleasesRelocation() throws Exception {
        try (var hosts = new Hosts(Duration.ofSeconds(1))) {
            String incoming = hosts.createOnTarget(Kind.ACTOR, "incoming", "");

            var actorAuthority =
                    await(
                            ZLinkFrameworkRuntimeTestAccess.actors(hosts.target)
                                    .readActorJoinAuthority(incoming));
            var sourceDescriptor =
                    await(
                                    new ZLinkProviderLocationRepository(hosts.sourceStore)
                                            .listMeshNodes(MESH, ZLinkPageRequest.firstPage()))
                            .items()
                            .stream()
                            .filter(node -> SOURCE.equals(node.rid()))
                            .findFirst()
                            .orElseThrow();
            var sourceEntrySpot =
                    ZLinkFrameworkRuntimeTestAccess.spots(hosts.source)
                            .nodesByName()
                            .values()
                            .iterator()
                            .next()
                            .entrySpot();
            var targetMesh = ZLinkFrameworkRuntimeTestAccess.meshNode(hosts.target, MESH);
            var canonicalRequest =
                    new ZLinkInternalMeshNode.CanonicalActorJoinRequest(
                            new ZLinkBackendActorRef(
                                    TARGET, incoming, actorAuthority.objectGeneration()),
                            actorAuthority.ownerNodeGeneration(),
                            actorAuthority.authorityOwnerGeneration(),
                            actorAuthority.ownerLeaseGeneration(),
                            SOURCE,
                            sourceDescriptor.lifecycleGeneration(),
                            sourceEntrySpot.spotId(),
                            sourceEntrySpot.lifecycleGeneration(),
                            sourceDescriptor.lifecycleGeneration(),
                            sourceDescriptor.leaseGeneration(),
                            true,
                            "ZLinkFrameworkActorJoinRequest",
                            "application/octet-stream",
                            new byte[0]);
            var reply = await(targetMesh.requestCanonicalActorJoin(canonicalRequest, WAIT));
            assertTrue(reply.accepted(), "canonical inbound Join should be accepted");

            var relocation = hosts.relocate(WAIT);
            assertRelocated(relocation);

            assertEquals(ZLinkFrameworkRuntimeState.RELOCATED, hosts.source.status().state());
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, incoming));
            assertEquals(0, hosts.activeActorCountOnSource());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shutdownDrainsAcceptedJoinThroughReplySubmission(boolean failSubmission) throws Exception {
        var gate = new JoinReplyGate(failSubmission);
        try (var hosts = new Hosts(null, gate::observe)) {
            String room = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "room", "");
            String incoming = hosts.createOnTarget(Kind.ACTOR, "incoming", "");
            var node = ZLinkFrameworkRuntimeTestAccess.meshNode(hosts.source, MESH);
            var beforePrepare = failSubmission ? null : hosts.holdBeforePrepareOnTarget(incoming);
            var join = hosts.beginJoinFromTarget(incoming, room);
            try {
                assertTrue(await(gate.submitting));
                var shutdown = hosts.source.shutdown(WAIT);
                var drains = ZLinkFrameworkRuntimeTestAccess.meshDrains(hosts.source);
                awaitCondition(() -> node.status().state() == MeshNodeState.DRAINING);
                var drained = drains.awaitZero(MESH);
                assertFalse(drained.toCompletableFuture().isDone());
                assertFalse(shutdown.toCompletableFuture().isDone());
                gate.release.complete(null);
                await(gate.submitted);
                await(drained);
                await(shutdown);
                if (beforePrepare != null) {
                    await(beforePrepare.entered);
                    beforePrepare.release.complete(null);
                    var failed =
                            assertInstanceOf(ZLinkActorJoinCompletion.Failed.class, await(join));
                    assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, failed.kind());
                }
                assertEquals(ZLinkFrameworkRuntimeState.STOPPED, hosts.source.status().state());
                assertEquals(MeshNodeState.STOPPED, node.status().state());
            } finally {
                gate.release.complete(null);
                if (beforePrepare != null) beforePrepare.release.complete(null);
            }
        }
    }

    private static final class JoinReplyGate {
        final CompletableFuture<Boolean> submitting = new CompletableFuture<>();
        final CompletableFuture<Void> release = new CompletableFuture<>();
        final CompletableFuture<Void> submitted = new CompletableFuture<>();
        final boolean failSubmission;

        JoinReplyGate(boolean failSubmission) {
            this.failSubmission = failSubmission;
        }

        ZLinkInternalMeshNode observe(ZLinkInternalMeshNode node) {
            return (ZLinkInternalMeshNode)
                    Proxy.newProxyInstance(
                            ZLinkInternalMeshNode.class.getClassLoader(),
                            new Class<?>[] {ZLinkInternalMeshNode.class},
                            (proxy, method, args) -> {
                                if (method.getName().equals("setCanonicalActorJoinReceiver")) {
                                    var receiver =
                                            (ZLinkInternalMeshNode.CanonicalActorJoinReceiver)
                                                    args[0];
                                    node.setCanonicalActorJoinReceiver(
                                            (rid, join, payload, reply) ->
                                                    receiver.receive(
                                                            rid, join, payload, hold(reply)));
                                    return null;
                                }
                                try {
                                    return method.invoke(node, args);
                                } catch (InvocationTargetException failure) {
                                    throw failure.getCause();
                                }
                            });
        }

        private BiConsumer<ZLinkInternalMeshNode.CanonicalActorJoinResponse, Throwable> hold(
                BiConsumer<ZLinkInternalMeshNode.CanonicalActorJoinResponse, Throwable> reply) {
            return (response, failure) -> {
                submitting.complete(failure == null && response != null && response.accepted());
                release.join();
                try {
                    if (failSubmission) throw new IllegalStateException("reply rejected");
                    reply.accept(response, failure);
                } finally {
                    submitted.complete(null);
                }
            };
        }
    }

    /** Holds {@code MeshNode.close()} on source until the accepted Join reply has been observed. */
    private static final class MeshCloseGate {
        final java.util.concurrent.atomic.AtomicBoolean armed =
                new java.util.concurrent.atomic.AtomicBoolean();
        final CompletableFuture<Void> closing = new CompletableFuture<>();
        final CompletableFuture<Void> release = new CompletableFuture<>();

        void arm() {
            armed.set(true);
        }

        void release() {
            release.complete(null);
        }

        ZLinkInternalMeshNode observe(ZLinkInternalMeshNode node) {
            return (ZLinkInternalMeshNode)
                    Proxy.newProxyInstance(
                            ZLinkInternalMeshNode.class.getClassLoader(),
                            new Class<?>[] {ZLinkInternalMeshNode.class},
                            (proxy, method, args) -> {
                                if (method.getName().equals("close")
                                        && (args == null || args.length == 0)
                                        && armed.get()) {
                                    closing.complete(null);
                                    release.join();
                                }
                                try {
                                    return method.invoke(node, args);
                                } catch (InvocationTargetException failure) {
                                    throw failure.getCause();
                                }
                            });
        }
    }

    private static void awaitBeforePrepare(
            CompletableFuture<Void> entered,
            CompletableFuture<ZLinkActorJoinCompletion> acceptedJoin,
            CompletableFuture<?> shutdown,
            Hosts hosts,
            MeshCloseGate closeGate) {
        try {
            await(entered);
        } catch (Throwable failure) {
            throw new AssertionError(
                    "beforePrepare.entered did not complete: acceptedJoin="
                            + describeFuture(acceptedJoin)
                            + ", shutdown="
                            + describeFuture(shutdown)
                            + ", sourceState="
                            + hosts.source.status().state()
                            + ", targetState="
                            + hosts.target.status().state()
                            + ", sourceDescriptor="
                            + describeSourceDescriptor(hosts)
                            + ", meshCloseEntered="
                            + closeGate.closing.isDone(),
                    failure);
        }
    }

    private static String describeSourceDescriptor(Hosts hosts) {
        try {
            return hosts.sourceDescriptorState().map(Object::toString).orElse("absent");
        } catch (Exception failure) {
            return "error(" + failure + ")";
        }
    }

    private static String describeFuture(CompletableFuture<?> future) {
        if (!future.isDone()) {
            return "pending";
        }
        return future.handle(
                        (value, failure) ->
                                failure == null
                                        ? "completed(" + value + ")"
                                        : "failed(" + failure + ")")
                .join();
    }

    /**
     * When Shutdown starts after relocation closed admission and is waiting for an already-accepted
     * inbound Join, admission stays sealed with {@code ShuttingDown}, host state never regresses to
     * {@code Serving}, and the already-accepted Join completes (§7, §14, §15).
     */
    @Test
    void shutdownAfterPlacementClosesKeepsAdmissionSealedAndFinishesAcceptedJoin()
            throws Exception {
        var closeGate = new MeshCloseGate();
        try (var hosts = new Hosts(null, closeGate::observe);
                AutoCloseable releaseCloseGate = closeGate::release) {
            String room = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "room", "");
            String member = hosts.createOnSource(Kind.ACTOR, "member", "");
            hosts.join(member, room);
            String targetRoom = hosts.createOnTarget(Kind.SPOT_WIDE_SPOT, "target-room", "");
            String incoming = hosts.createOnTarget(Kind.ACTOR, "incoming", "");
            String secondIncoming = hosts.createOnTarget(Kind.ACTOR, "second-incoming", "");

            var joinAdmission = gate("join:" + room);
            var acceptedJoin = hosts.beginJoinFromTarget(incoming, room);
            await(joinAdmission.entered);

            var observedStates =
                    new java.util.concurrent.CopyOnWriteArrayList<ZLinkFrameworkRuntimeState>();
            var subscriberDone = new java.util.concurrent.CompletableFuture<Void>();
            var subscription =
                    new java.util.concurrent.atomic.AtomicReference<
                            java.util.concurrent.Flow.Subscription>();
            hosts.source
                    .observe()
                    .subscribe(
                            new java.util.concurrent.Flow.Subscriber<>() {
                                @Override
                                public void onSubscribe(
                                        java.util.concurrent.Flow.Subscription sub) {
                                    subscription.set(sub);
                                    sub.request(Long.MAX_VALUE);
                                }

                                @Override
                                public void onNext(
                                        systems.zlink.framework.monitoring.ZLinkObservedStatus<
                                                        systems.zlink.framework.monitoring
                                                                .ZLinkFrameworkRuntimeStatus>
                                                item) {
                                    observedStates.add(item.status().state());
                                }

                                @Override
                                public void onError(Throwable throwable) {
                                    subscriberDone.complete(null);
                                }

                                @Override
                                public void onComplete() {
                                    subscriberDone.complete(null);
                                }
                            });

            var relocation = hosts.relocate(WAIT);
            awaitCondition(hosts::allAdmissionsClosed);
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, hosts.source.status().state());
            assertFalse(hosts.sourceStore.relocatingPublished.isDone());

            observedStates.clear();
            var shutdown = hosts.source.shutdown(WAIT).toCompletableFuture();
            var blocked = await(relocation);
            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, blocked.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED, blocked.reason());

            var sourceSpots = ZLinkFrameworkRuntimeTestAccess.spots(hosts.source);
            var sourceActors = ZLinkFrameworkRuntimeTestAccess.actors(hosts.source);
            sourceSpots.cancelRelocation();
            sourceActors.cancelRelocation();
            assertTrue(hosts.allAdmissionsClosed(), "shutdown seal must prevent reopening");
            assertTrue(
                    systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess
                            .membershipAdmissions(sourceSpots)
                            .isShuttingDown());

            var refusedInbound = await(hosts.beginJoinFromTarget(secondIncoming, room));
            var failedInbound =
                    assertInstanceOf(ZLinkActorJoinCompletion.Failed.class, refusedInbound);
            assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, failedInbound.kind());

            var memberActor =
                    systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess.actor(
                            sourceActors, member);
            var outboundError =
                    assertThrows(
                            ZLinkFrameworkException.class,
                            () ->
                                    systems.zlink.framework.runtime.actors
                                            .ZLinkActorRuntimeTestAccess
                                            .requireDeferredJoinRegistration(sourceActors, member));
            assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, outboundError.kind());

            var leaveError =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () ->
                                    systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess
                                            .leaveActor(sourceSpots, memberActor)
                                            .toCompletableFuture()
                                            .get(
                                                    WAIT.toMillis(),
                                                    java.util.concurrent.TimeUnit.MILLISECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, leaveError.getCause()).kind());

            // Keep the accepted Join pending until the target has withdrawn its descriptor,
            // while holding source ROUTER close until the target observes the accepted reply.
            var beforePrepare = hosts.holdBeforePrepareOnTarget(incoming);
            closeGate.arm();
            joinAdmission.release.complete(null);
            awaitBeforePrepare(beforePrepare.entered, acceptedJoin, shutdown, hosts, closeGate);
            closeGate.release();
            await(shutdown);
            beforePrepare.release.complete(null);
            var joinCompletion = await(acceptedJoin);
            var failedAccepted =
                    assertInstanceOf(
                            ZLinkActorJoinCompletion.Failed.class,
                            joinCompletion,
                            () ->
                                    "expected terminal failure after PREPARE seal: "
                                            + joinCompletion);
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, failedAccepted.kind());
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, incoming));

            var sub = subscription.get();
            if (sub != null) sub.cancel();
            assertEquals(ZLinkFrameworkRuntimeState.STOPPED, hosts.source.status().state());
            assertTrue(
                    hosts.sourceDescriptorState().isEmpty(),
                    "Store descriptor must be removed after shutdown completes");
            assertFalse(hosts.sourceStore.relocatingPublished.isDone());
            assertStateDidNotRegress(observedStates);
            assertTrue(hosts.allAdmissionsClosed());
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, secondIncoming));
        }
    }

    /**
     * When the accepting target finishes {@code Shutdown} and leaves {@code Serving} before the
     * sender reads the target descriptor in {@code prepareDirectJoin}, the accepted Join fails with
     * {@code Unavailable} rather than {@code InternalFailure} (error model §5).
     */
    @Test
    void acceptedJoinWhoseTargetFinishesShutdownBeforeDescriptorReadFailsUnavailable()
            throws Exception {
        var closeGate = new MeshCloseGate();
        try (var hosts = new Hosts(null, closeGate::observe);
                AutoCloseable releaseCloseGate = closeGate::release) {
            String room = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "room", "");
            String incoming = hosts.createOnTarget(Kind.ACTOR, "incoming", "");

            var joinAdmission = gate("join:" + room);
            var acceptedJoin = hosts.beginJoinFromTarget(incoming, room);
            await(joinAdmission.entered);

            var relocation = hosts.relocate(WAIT);
            awaitCondition(hosts::allAdmissionsClosed);

            var shutdown = hosts.source.shutdown(WAIT).toCompletableFuture();
            var blocked = await(relocation);
            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, blocked.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED, blocked.reason());

            var beforePrepare = hosts.holdBeforePrepareOnTarget(incoming);
            closeGate.arm();
            joinAdmission.release.complete(null);
            awaitBeforePrepare(beforePrepare.entered, acceptedJoin, shutdown, hosts, closeGate);
            closeGate.release();

            await(shutdown);
            assertEquals(ZLinkFrameworkRuntimeState.STOPPED, hosts.source.status().state());
            assertTrue(hosts.sourceDescriptorState().isEmpty());

            beforePrepare.release.complete(null);
            var joinCompletion = await(acceptedJoin);
            var failedAccepted =
                    assertInstanceOf(
                            ZLinkActorJoinCompletion.Failed.class,
                            joinCompletion,
                            () ->
                                    "expected terminal failure after target shutdown: "
                                            + joinCompletion);
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, failedAccepted.kind());
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, incoming));
        }
    }

    private static void assertStateDidNotRegress(
            java.util.List<ZLinkFrameworkRuntimeState> observedStates) {
        boolean sawDraining = false;
        boolean sawStopped = false;
        for (var state : observedStates) {
            assertFalse(
                    state == ZLinkFrameworkRuntimeState.RELOCATING
                            || state == ZLinkFrameworkRuntimeState.RELOCATED,
                    "host state entered relocation after shutdown started: " + observedStates);
            if (state == ZLinkFrameworkRuntimeState.DRAINING) {
                assertFalse(
                        sawStopped,
                        "host state regressed from Stopped to Draining: " + observedStates);
                sawDraining = true;
            } else if (state == ZLinkFrameworkRuntimeState.STOPPED) {
                sawStopped = true;
            } else if (state == ZLinkFrameworkRuntimeState.SERVING) {
                assertFalse(
                        sawDraining || sawStopped,
                        "host state regressed to Serving after shutdown started: "
                                + observedStates);
            }
        }
    }

    /**
     * An inbound canonical Actor Join arriving after the host seals drain admission fails with
     * {@code ShuttingDown} rather than an application rejection.
     */
    @Test
    void drainingHostFailsInboundCanonicalJoinWithShuttingDown() throws Exception {
        try (var hosts = new Hosts()) {
            String room = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "room", "");
            String incoming = hosts.createOnTarget(Kind.ACTOR, "incoming", "");

            ZLinkFrameworkRuntimeTestAccess.meshDrains(hosts.source).sealAll();
            var joinCompletion = await(hosts.beginJoinFromTarget(incoming, room));

            var failed = assertInstanceOf(ZLinkActorJoinCompletion.Failed.class, joinCompletion);
            assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, failed.kind());
            assertEquals(0, joinCallbackCount(room));
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, incoming));
        }
    }

    static CompletionStage<ZLinkFrameworkRelocationResult> beginRelocationAndAwaitAdmissionsClosed(
            Hosts hosts) throws Exception {
        return beginRelocationAndAwaitAdmissionsClosed(hosts, () -> {});
    }

    static CompletionStage<ZLinkFrameworkRelocationResult> beginRelocationAndAwaitAdmissionsClosed(
            Hosts hosts, Runnable onOperationInProgress) throws Exception {
        long deadlineNanos = System.nanoTime() + WAIT.toNanos();
        while (true) {
            var relocation = hosts.relocate(WAIT);
            var future = relocation.toCompletableFuture();
            while (System.nanoTime() < deadlineNanos) {
                if (hosts.allAdmissionsClosed()) {
                    return relocation;
                }
                if (future.isDone()) {
                    ZLinkFrameworkRelocationResult result = future.join();
                    if (result.outcome() == ZLinkFrameworkRelocationOutcome.BLOCKED
                            && result.reason()
                                    == ZLinkFrameworkRelocationReason.OPERATION_IN_PROGRESS) {
                        onOperationInProgress.run();
                        Thread.sleep(10);
                        break;
                    }
                    throw new AssertionError(
                            "relocation finished before closing admission: " + result);
                }
                Thread.sleep(10);
            }
            if (System.nanoTime() >= deadlineNanos) {
                if (hosts.allAdmissionsClosed()) {
                    return relocation;
                }
                throw new AssertionError(
                        "admissions did not close before deadline; last relocation done="
                                + future.isDone());
            }
        }
    }

    /**
     * While inbound Joins arrive continuously from another host, {@code relocate} closes admission
     * first, waits only for the already-accepted Join held in {@code onActorJoin}, and starts and
     * completes relocation without being delayed by subsequent Joins (§7, §15). Every submitted
     * Join finishes once with either {@code Accepted} or {@code Unavailable}.
     */
    @Test
    void continuousInboundJoinsCloseAdmissionAndDoNotDelayRelocation() throws Exception {
        record JoinAttempt(
                String actorId,
                boolean sentAfterUnavailable,
                boolean completedBeforeRelease,
                java.util.concurrent.CompletableFuture<ZLinkActorJoinCompletion> stage) {}

        final int senderCount = 4;
        final int precreatedActors = senderCount * 4;
        try (var hosts = new Hosts()) {
            String heldRoom = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "held-room", "");
            String openRoom = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "open-room", "");
            String heldActor = hosts.createOnTarget(Kind.ACTOR, "held-actor", "");
            var targetActors = new java.util.concurrent.ConcurrentLinkedQueue<String>();
            var lastActors = new String[senderCount];
            for (int i = 0; i < precreatedActors - senderCount; i++) {
                targetActors.add(hosts.createOnTarget(Kind.ACTOR, "sender-" + i, ""));
            }
            for (int i = 0; i < senderCount; i++) {
                lastActors[i] = hosts.createOnTarget(Kind.ACTOR, "sender-last-" + i, "");
            }

            var joinAdmission = gate("join:" + heldRoom);
            var heldJoin = hosts.beginJoinFromTarget(heldActor, heldRoom);
            await(joinAdmission.entered);

            var inventory = hosts.observeFirstFinalInventoryRead(Kind.ACTOR, heldActor);
            var joinAttempts = new java.util.concurrent.ConcurrentLinkedQueue<JoinAttempt>();
            var acceptedActors = new java.util.concurrent.ConcurrentLinkedQueue<String>();
            var unavailableCount = new java.util.concurrent.atomic.AtomicInteger();
            var acceptedBeforeReleaseAfterUnavailable =
                    new java.util.concurrent.atomic.AtomicReference<String>();
            var unexpectedCompletion = new java.util.concurrent.atomic.AtomicReference<String>();
            var senderFailure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            var stopSending = new java.util.concurrent.atomic.AtomicBoolean();
            var heldJoinReleased = new java.util.concurrent.atomic.AtomicBoolean();
            var sendersStarted = new java.util.concurrent.CountDownLatch(senderCount);
            var admissionsClosed = new java.util.concurrent.CountDownLatch(1);
            var executor =
                    java.util.concurrent.Executors.newFixedThreadPool(
                            senderCount,
                            runnable -> {
                                Thread thread = new Thread(runnable, "continuous-join-sender");
                                thread.setDaemon(true);
                                return thread;
                            });
            var senderFutures =
                    new java.util.ArrayList<java.util.concurrent.Future<?>>(senderCount);
            java.util.concurrent.CompletionStage<ZLinkFrameworkRelocationResult> relocation = null;
            int unavailableBeforeRelease = 0;
            boolean inventoryDoneBeforeRelease = true;
            try {
                for (int i = 0; i < senderCount; i++) {
                    final String lastActor = lastActors[i];
                    senderFutures.add(
                            executor.submit(
                                    () -> {
                                        boolean usingLast = false;
                                        String actorId = targetActors.poll();
                                        sendersStarted.countDown();
                                        while (!stopSending.get()) {
                                            if (actorId == null) {
                                                if (usingLast) break;
                                                usingLast = true;
                                                try {
                                                    if (!admissionsClosed.await(
                                                            WAIT.toMillis(),
                                                            java.util.concurrent.TimeUnit
                                                                    .MILLISECONDS)) {
                                                        break;
                                                    }
                                                } catch (InterruptedException interrupted) {
                                                    Thread.currentThread().interrupt();
                                                    break;
                                                }
                                                actorId = lastActor;
                                            }
                                            boolean sentAfterUnavailable =
                                                    unavailableCount.get() > 0;
                                            java.util.concurrent.CompletableFuture<
                                                            ZLinkActorJoinCompletion>
                                                    stage;
                                            try {
                                                stage =
                                                        hosts.beginJoinFromTarget(
                                                                actorId, openRoom);
                                            } catch (Throwable failure) {
                                                senderFailure.compareAndSet(null, failure);
                                                break;
                                            }
                                            ZLinkActorJoinCompletion completion;
                                            try {
                                                completion = await(stage);
                                            } catch (Throwable failure) {
                                                joinAttempts.add(
                                                        new JoinAttempt(
                                                                actorId,
                                                                sentAfterUnavailable,
                                                                !heldJoinReleased.get(),
                                                                stage));
                                                senderFailure.compareAndSet(null, failure);
                                                break;
                                            }
                                            boolean completedBeforeRelease =
                                                    !heldJoinReleased.get();
                                            joinAttempts.add(
                                                    new JoinAttempt(
                                                            actorId,
                                                            sentAfterUnavailable,
                                                            completedBeforeRelease,
                                                            stage));
                                            if (completion
                                                    instanceof ZLinkActorJoinCompletion.Accepted) {
                                                if (sentAfterUnavailable
                                                        && completedBeforeRelease) {
                                                    acceptedBeforeReleaseAfterUnavailable
                                                            .compareAndSet(null, actorId);
                                                }
                                                acceptedActors.add(actorId);
                                                actorId = usingLast ? null : targetActors.poll();
                                            } else if (completion
                                                            instanceof
                                                            ZLinkActorJoinCompletion.Failed failed
                                                    && failed.kind()
                                                            == ZLinkFrameworkErrorKind
                                                                    .UNAVAILABLE) {
                                                unavailableCount.incrementAndGet();
                                                // Refused actor remains on target; resend right
                                                // away.
                                            } else {
                                                unexpectedCompletion.compareAndSet(
                                                        null, actorId + " -> " + completion);
                                                break;
                                            }
                                        }
                                    }));
                }

                assertTrue(
                        sendersStarted.await(
                                WAIT.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS),
                        "all continuous Join senders must start");

                try {
                    relocation = beginRelocationAndAwaitAdmissionsClosed(hosts);
                    admissionsClosed.countDown();
                    awaitCondition(() -> unavailableCount.get() > 0);
                } catch (AssertionError timeout) {
                    throw new AssertionError(
                            "source admissions closed="
                                    + hosts.allAdmissionsClosed()
                                    + ", relocation="
                                    + (relocation == null ? null : relocation.toCompletableFuture())
                                    + ", unavailable="
                                    + unavailableCount.get()
                                    + ", unexpected="
                                    + unexpectedCompletion.get(),
                            senderFailure.get() == null ? timeout : senderFailure.get());
                }
                unavailableBeforeRelease = unavailableCount.get();
                inventoryDoneBeforeRelease = inventory.entered.isDone();
                assertTrue(
                        hosts.allAdmissionsClosed(),
                        "all admissions must be closed once UNAVAILABLE is observed");
                assertFalse(
                        inventoryDoneBeforeRelease,
                        "final inventory must wait until the held accepted Join finishes");
                assertFalse(
                        hosts.sourceStore.relocatingPublished.isDone(),
                        "host must not publish Relocating before the held Join finishes");

                heldJoinReleased.set(true);
                joinAdmission.release.complete(null);
                assertRelocated(relocation);
            } finally {
                stopSending.set(true);
                admissionsClosed.countDown();
                heldJoinReleased.set(true);
                joinAdmission.release.complete(null);
                for (var senderFuture : senderFutures) {
                    try {
                        senderFuture.get(
                                WAIT.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
                    } catch (Throwable ignored) {
                        // Reported via senderFailure or test assertion outside finally.
                    }
                }
                executor.shutdown();
                executor.awaitTermination(
                        WAIT.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
            }

            Throwable failure = senderFailure.get();
            assertTrue(failure == null, () -> "continuous Join sender failed: " + failure);
            assertTrue(
                    unexpectedCompletion.get() == null,
                    () -> "unexpected Join completion: " + unexpectedCompletion.get());
            assertTrue(
                    acceptedBeforeReleaseAfterUnavailable.get() == null,
                    () ->
                            "Join sent after UNAVAILABLE was accepted before held Join release: "
                                    + acceptedBeforeReleaseAfterUnavailable.get());
            assertTrue(
                    unavailableBeforeRelease > 0,
                    "expected UNAVAILABLE before releasing the held Join");

            var heldCompletion = await(heldJoin);
            assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, heldCompletion);

            assertFalse(joinAttempts.isEmpty(), "expected continuous Join attempts to be recorded");
            int verifiedAccepted = 0;
            int verifiedUnavailable = 0;
            for (var attempt : joinAttempts) {
                assertTrue(
                        attempt.stage().isDone(),
                        "Join CompletionStage did not finish for " + attempt.actorId());
                assertFalse(
                        attempt.stage().isCompletedExceptionally(),
                        "Join CompletionStage failed exceptionally for " + attempt.actorId());
                assertFalse(
                        attempt.stage().isCancelled(),
                        "Join CompletionStage was cancelled for " + attempt.actorId());
                var completion = await(attempt.stage());
                if (completion instanceof ZLinkActorJoinCompletion.Accepted) {
                    verifiedAccepted++;
                } else {
                    var failed =
                            assertInstanceOf(ZLinkActorJoinCompletion.Failed.class, completion);
                    assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, failed.kind());
                    verifiedUnavailable++;
                }
            }
            assertEquals(acceptedActors.size(), verifiedAccepted);
            assertEquals(unavailableCount.get(), verifiedUnavailable);
            assertEquals(joinAttempts.size(), verifiedAccepted + verifiedUnavailable);
            assertTrue(verifiedUnavailable > 0, "expected UNAVAILABLE Join completions");

            assertTrue(inventory.entered.isDone(), "final inventory must have been read");
            assertEquals(
                    0,
                    inventory.membershipActive,
                    "held Join admission must be released before final inventory read");
            assertEquals(
                    0,
                    inventory.restoreActive,
                    "target Restore admission must be released before final inventory read");
            assertTrue(
                    inventory.prewarmEmpty,
                    "target Join attempt must be terminal before final inventory read");
            assertTrue(
                    inventory.membershipSettled,
                    "membership settlement must complete before final inventory read");

            assertEquals(ZLinkFrameworkRuntimeState.RELOCATED, hosts.source.status().state());
            assertEquals(TARGET, hosts.owner(Kind.SPOT_WIDE_SPOT, heldRoom));
            assertEquals(TARGET, hosts.owner(Kind.SPOT_WIDE_SPOT, openRoom));
            assertEquals(TARGET, hosts.owner(Kind.ACTOR, heldActor));
            assertEquals(
                    heldRoom,
                    await(hosts.target.actorManager().findSpot(heldActor))
                            .map(spot -> spot.spotId())
                            .orElse("<absent>"));
            for (String acceptedActor : acceptedActors) {
                assertEquals(TARGET, hosts.owner(Kind.ACTOR, acceptedActor));
                assertEquals(
                        openRoom,
                        await(hosts.target.actorManager().findSpot(acceptedActor))
                                .map(spot -> spot.spotId())
                                .orElse("<absent>"));
            }
            assertEquals(0, hosts.activeActorCountOnSource());
        }
    }

    /**
     * Spec §5.1, §7, §17: while waiting for an eligible relocation target, local creation, local
     * Join, {@code LeaveActor}, inbound Join from a non-eligible version host, and a new STREAM
     * session are all accepted. Once an eligible target becomes ready, relocation completes and all
     * newly created or moved objects move with their final membership.
     */
    @Test
    void targetWaitAcceptsLocalOperationsNewStreamSessionAndInboundJoinThenRelocates()
            throws Exception {
        try (var fixture = new TargetWaitFixture(true, true)) {
            String room = fixture.createOnSource(Kind.SPOT_WIDE_SPOT, "room");
            String leaving = fixture.createOnSource(Kind.ACTOR, "leaving");
            fixture.join(fixture.source, leaving, room);
            String incoming = fixture.createOnOther(Kind.ACTOR, "incoming");

            // The first scan finds no eligible target. Hold its retry so the source
            // remains SERVING until both hosts have reported their ready peers.
            var retry = new ZLinkRelocationPreflightWorkloadTest.Gate();
            fixture.holdTargetScan(2, retry);
            var relocation = fixture.relocateSource(WAIT.multipliedBy(2));
            await(fixture.firstTargetScan);
            assertTrue(fixture.allSourceAdmissionsOpen());
            assertFalse(relocation.toCompletableFuture().isDone());

            String created = fixture.createOnSource(Kind.ACTOR, "created");
            fixture.join(fixture.source, created, room);
            assertEquals(
                    "left",
                    await(
                            fixture.source
                                    .actorClient()
                                    .requestToActor(leaving, new LeaveViaSpot(""))
                                    .timeout(WAIT)
                                    .submit(String.class)));

            var inboundJoin = fixture.beginJoin(fixture.other, incoming, room);
            assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, await(inboundJoin));

            var streamEndpoint =
                    URI.create(
                            fixture.source
                                    .listenerStatus(ZLinkListenerKind.STREAM, "gateway")
                                    .endpoint());
            try (var socket = new Socket(streamEndpoint.getHost(), streamEndpoint.getPort())) {
                await(fixture.streamConnected);
                assertTrue(fixture.allSourceAdmissionsOpen());
                assertFalse(relocation.toCompletableFuture().isDone());
                assertFalse(fixture.everClosedDuringScan.get());

                try {
                    await(retry.entered);
                    fixture.startConnectedTarget();
                } finally {
                    retry.release.complete(null);
                }
                assertRelocated(relocation);
            }

            assertEquals(ZLinkFrameworkRuntimeState.RELOCATED, fixture.source.status().state());
            assertEquals(TARGET, fixture.owner(Kind.SPOT_WIDE_SPOT, room));
            assertEquals(TARGET, fixture.owner(Kind.ACTOR, created));
            assertEquals(TARGET, fixture.owner(Kind.ACTOR, leaving));
            assertEquals(TARGET, fixture.owner(Kind.ACTOR, incoming));
            assertEquals(
                    room,
                    await(fixture.target.actorManager().findSpot(created))
                            .map(spot -> spot.spotId())
                            .orElse("<absent>"));
            assertEquals(
                    room,
                    await(fixture.target.actorManager().findSpot(incoming))
                            .map(spot -> spot.spotId())
                            .orElse("<absent>"));
            var leavingSpot =
                    await(fixture.target.actorManager().findSpot(leaving))
                            .map(spot -> spot.spotId())
                            .orElse("<absent>");
            assertTrue(
                    !room.equals(leavingSpot) && !"<absent>".equals(leavingSpot),
                    "expected leaving Actor in Entry Spot on target, got " + leavingSpot);
            assertEquals(0, fixture.activeActorCountOnSource());
        }
    }

    @Test
    void hostRelocationSectionFive() throws Exception {
        verifyHostRelocation(MESH);
    }

    @Test
    void hostRelocationSectionFiveAcrossMeshes() throws Exception {
        verifyHostRelocation(SECOND_MESH);
    }

    @Test
    void closedPlacementReadsOneTargetSnapshotForOneOrTenActors() throws Exception {
        for (int count : List.of(1, 10)) {
            try (var fixture = new TargetWaitFixture(false, false, MESH)) {
                for (int i = 0; i < count; i++) fixture.createOnSource(Kind.ACTOR, "player");
                fixture.startConnectedTarget();
                fixture.acceptTarget.set(true);
                awaitCondition(() -> fixture.admitted(TARGET, true));
                int openAuthorityReadsBeforeRelocation = fixture.openAuthorityReads.get();
                assertRelocated(fixture.relocateSource(WAIT.multipliedBy(2)).toCompletableFuture());
                assertTrue(
                        fixture.openAuthorityReads.get() - openAuthorityReadsBeforeRelocation
                                >= count);
                assertEquals(1, fixture.closedDescriptorScans.get());
                assertEquals(0, fixture.closedAuthorityReads.get());
            }
        }
    }

    @Test
    void hostRelocationSectionFiveInventory() throws Exception {
        try (var fixture = new TargetWaitFixture(false, 1L, MESH)) {
            fixture.createOnOther(Kind.ACTOR, "resident");
            awaitCondition(() -> fixture.admitted(OTHER_VERSION_RID, false));
            String actor = fixture.createOnSource(Kind.ACTOR, "player");
            fixture.startConnectedTarget();
            fixture.acceptTarget.set(true);
            var scan = new ZLinkRelocationPreflightWorkloadTest.Gate();
            awaitCondition(() -> fixture.admitted(TARGET, true));
            fixture.holdTargetScan(0, scan);
            var relocation = fixture.relocateSource(WAIT.multipliedBy(2)).toCompletableFuture();
            try {
                await(scan.entered);
                assertFalse(fixture.allSourceAdmissionsOpen());
                assertTrue(fixture.admitted(OTHER_VERSION_RID, false));
                fixture.acceptTarget.set(false);
            } finally {
                scan.release.complete(null);
            }
            await(fixture.targetCheck);
            awaitCondition(fixture::allSourceAdmissionsOpen);
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, fixture.source.status().state());
            assertFalse(fixture.relocatingPublished.get());
            assertFalse(relocation.isDone());
            fixture.acceptTarget.set(true);
            assertRelocated(relocation);
            assertEquals(ZLinkFrameworkRuntimeState.RELOCATED, fixture.source.status().state());
            assertEquals(fixture.meshRid(TARGET), fixture.owner(Kind.ACTOR, actor));
        }
    }

    private void verifyHostRelocation(String mesh) throws Exception {
        try (var fixture = new TargetWaitFixture(false, true, mesh)) {
            String actor = fixture.createOnSource(Kind.ACTOR, "player");
            fixture.startConnectedTarget();
            var relocation = fixture.relocateSource(WAIT.multipliedBy(2)).toCompletableFuture();
            int first = await(fixture.targetCheck);
            awaitCondition(() -> fixture.scanCount.get() > first);
            assertFalse(fixture.everClosedDuringScan.get());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, fixture.source.status().state());
            assertTrue(fixture.allSourceAdmissionsOpen());
            assertFalse(fixture.relocatingPublished.get());
            assertFalse(relocation.isDone());
            fixture.acceptTarget.set(true);
            assertRelocated(relocation);
            assertEquals(fixture.meshRid(TARGET), fixture.owner(Kind.ACTOR, actor));
        }
    }

    @Test
    void hostRelocationSectionFiveAdmission() throws Exception {
        try (var fixture = new TargetWaitFixture(false, true, MESH)) {
            var held = gate("factory:held");
            var creation =
                    fixture.source
                            .actorManager()
                            .create("held", "actor")
                            .submit()
                            .toCompletableFuture();
            await(held.entered);
            fixture.startConnectedTarget();
            fixture.acceptTarget.set(true);
            var relocation = fixture.relocateSource(WAIT.multipliedBy(2)).toCompletableFuture();
            awaitCondition(() -> !fixture.allSourceAdmissionsOpen());
            fixture.acceptTarget.set(false);
            held.release.complete(null);
            assertInstanceOf(ZLinkActorCreateResult.Created.class, await(creation));
            await(fixture.targetCheck);
            awaitCondition(fixture::allSourceAdmissionsOpen);
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, fixture.source.status().state());
            assertFalse(fixture.relocatingPublished.get());
            assertFalse(relocation.isDone());
            fixture.acceptTarget.set(true);
            assertRelocated(relocation);
        }
    }

    /**
     * Spec §5.1, §7: when an in-flight local creation is the only workload and no eligible target
     * exists, admission stays open while waiting for a target.
     */
    @Test
    void targetWaitWithOnlyInFlightCreationKeepsAdmissionOpen() throws Exception {
        try (var fixture = new TargetWaitFixture(false, false)) {
            var factoryGate = gate("factory:only-created");
            var creation =
                    fixture.source
                            .actorManager()
                            .create("only-created", "actor")
                            .submit()
                            .toCompletableFuture();
            await(factoryGate.entered);

            var relocation = fixture.relocateSource(WAIT);
            await(fixture.firstTargetScan);
            assertTrue(fixture.allSourceAdmissionsOpen());
            assertFalse(fixture.everClosedDuringScan.get());
            assertFalse(relocation.toCompletableFuture().isDone());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, fixture.source.status().state());

            var shutdown = fixture.source.shutdown(WAIT).toCompletableFuture();
            var blocked = await(relocation);
            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, blocked.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED, blocked.reason());
            factoryGate.release.complete(null);
            creation.handle((ignored, failure) -> null).get(WAIT.toSeconds(), TimeUnit.SECONDS);
            await(shutdown);
        }
    }

    /**
     * Spec §5.1, §7: when an in-flight {@code DisableRelocation} creation is the only workload and
     * no eligible target exists, target search runs before admission closes and does not fail early
     * with {@code RelocationDisabled}.
     */
    @Test
    void targetWaitWithOnlyInFlightDisabledCreationChecksTargetFirst() throws Exception {
        try (var fixture = new TargetWaitFixture(false, false)) {
            var fixedGate = gate("only-disabled");
            var creation =
                    fixture.source
                            .actorManager()
                            .create("only-disabled", "disabled-actor")
                            .submit()
                            .toCompletableFuture();
            await(fixedGate.entered);

            var relocation = fixture.relocateSource(WAIT);
            await(fixture.firstTargetScan);
            assertTrue(fixture.allSourceAdmissionsOpen());
            assertFalse(fixture.everClosedDuringScan.get());
            assertFalse(relocation.toCompletableFuture().isDone());

            var shutdown = fixture.source.shutdown(WAIT).toCompletableFuture();
            var blocked = await(relocation);
            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, blocked.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED, blocked.reason());
            fixedGate.release.complete(null);
            creation.handle((ignored, failure) -> null).get(WAIT.toSeconds(), TimeUnit.SECONDS);
            await(shutdown);
        }
    }

    /**
     * Spec §5.1, §7: when an in-flight Join is the only workload and no eligible target exists,
     * admission stays open while waiting for a target.
     */
    @Test
    void targetWaitWithOnlyInFlightJoinKeepsAdmissionOpen() throws Exception {
        try (var fixture = new TargetWaitFixture(false, true)) {
            String member = fixture.createOnSource(Kind.ACTOR, "only-joining");
            String otherRoom = fixture.createOnOther(Kind.SPOT_WIDE_SPOT, "other-room");

            var joinGate = gate("join:" + otherRoom);
            var joining = fixture.beginJoin(fixture.source, member, otherRoom);
            await(joinGate.entered);

            var relocation = fixture.relocateSource(WAIT);
            await(fixture.firstTargetScan);
            assertTrue(fixture.allSourceAdmissionsOpen());
            assertFalse(fixture.everClosedDuringScan.get());
            assertFalse(relocation.toCompletableFuture().isDone());

            joinGate.release.complete(null);
            assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, await(joining));
            var result = await(relocation);
            assertEquals(
                    ZLinkFrameworkRelocationOutcome.RELOCATED,
                    result.outcome(),
                    () ->
                            result
                                    + " sourceActors="
                                    + fixture.activeActorCountOnSource()
                                    + " actorReloc="
                                    + ZLinkFrameworkRuntimeTestAccess.actors(fixture.source)
                                            .relocationActors()
                                    + " actorInFlight="
                                    + ZLinkFrameworkRuntimeTestAccess.actors(fixture.source)
                                            .hasInFlightPlacement()
                                    + " userSpots="
                                    + ZLinkFrameworkRuntimeTestAccess.spots(fixture.source)
                                            .activeUserSpotIds()
                                    + " memberOwner="
                                    + fixture.owner(Kind.ACTOR, member));
            assertEquals(OTHER_VERSION_RID, fixture.owner(Kind.ACTOR, member));
            assertEquals(0, fixture.activeActorCountOnSource());
        }
    }

    /**
     * Spec §5.1, §7: when an in-flight {@code LeaveActor} is the only workload and no eligible
     * target exists, admission stays open while waiting for a target.
     */
    @Test
    void targetWaitWithOnlyInFlightLeaveActorKeepsAdmissionOpen() throws Exception {
        try (var fixture = new TargetWaitFixture(false, false)) {
            String room = fixture.createOnSource(Kind.SPOT_WIDE_SPOT, "only-room");
            String member = fixture.createOnSource(Kind.ACTOR, "only-member");
            fixture.join(fixture.source, member, room);

            var writeGate = fixture.holdSourceActorWrite(member);
            var leaving =
                    fixture.source
                            .actorClient()
                            .requestToActor(member, new LeaveViaSpot(""))
                            .timeout(WAIT)
                            .submit(String.class)
                            .toCompletableFuture();
            await(writeGate.entered);
            var actors = ZLinkFrameworkRuntimeTestAccess.actors(fixture.source);
            awaitCondition(
                    () -> actors.relocationActors().stream().noneMatch(state -> state.settled()));

            var relocation = fixture.relocateSource(WAIT);
            await(fixture.firstTargetScan);
            assertTrue(fixture.allSourceAdmissionsOpen());
            assertFalse(fixture.everClosedDuringScan.get());
            assertFalse(relocation.toCompletableFuture().isDone());

            writeGate.release.complete(null);
            assertEquals("left", await(leaving));
            assertTrue(fixture.allSourceAdmissionsOpen());
            assertFalse(relocation.toCompletableFuture().isDone());

            var shutdown = fixture.source.shutdown(WAIT).toCompletableFuture();
            var blocked = await(relocation);
            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, blocked.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED, blocked.reason());
            await(shutdown);
        }
    }

    /**
     * Spec §5.1, §7: waiting without an eligible target until the deadline returns {@code
     * Blocked/TargetUnavailable} with admission open throughout the wait.
     */
    @Test
    void targetWaitDeadlineReturnsTargetUnavailableWithAdmissionOpen() throws Exception {
        try (var fixture = new TargetWaitFixture(false, false)) {
            fixture.createOnSource(Kind.SPOT_WIDE_SPOT, "room");

            var relocation = fixture.relocateSource(Duration.ofMillis(600)).toCompletableFuture();
            awaitCondition(
                    () -> {
                        assertTrue(
                                fixture.allSourceAdmissionsOpen(),
                                "admission must stay open while waiting for a target");
                        return relocation.isDone();
                    });

            var blocked = await(relocation);
            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, blocked.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.TARGET_UNAVAILABLE, blocked.reason());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, fixture.source.status().state());
            assertTrue(fixture.allSourceAdmissionsOpen());
            assertFalse(fixture.everClosedDuringScan.get());
            assertTrue(fixture.scanCount.get() > 0);
        }
    }

    /**
     * Spec §5.1, §7, §17: after admission closes with an existing unit left, if the target
     * disappears, admission reopens, accepts new creation, and relocates to a replacement target.
     */
    @Test
    void targetDisappearingAfterAdmissionCloseReopensAcceptsNewCreationAndRelocatesToNewTarget()
            throws Exception {
        try (var fixture = new TargetWaitFixture(false, false)) {
            String room = fixture.createOnSource(Kind.SPOT_WIDE_SPOT, "room");
            String existing = fixture.createOnSource(Kind.ACTOR, "existing");
            fixture.join(fixture.source, existing, room);

            var heldGate = gate("factory:held");
            var heldCreation =
                    fixture.source
                            .actorManager()
                            .create("held", "actor")
                            .submit()
                            .toCompletableFuture();
            await(heldGate.entered);

            fixture.startConnectedTarget();
            var relocation = fixture.relocateSource(WAIT.multipliedBy(4)).toCompletableFuture();
            awaitCondition(() -> !fixture.allSourceAdmissionsOpen());
            assertFalse(fixture.relocatingPublished.get());

            fixture.stopTarget();
            heldGate.release.complete(null);
            assertInstanceOf(ZLinkActorCreateResult.Created.class, await(heldCreation));

            awaitCondition(fixture::allSourceAdmissionsOpen);
            assertFalse(fixture.relocatingPublished.get());
            assertFalse(relocation.isDone());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, fixture.source.status().state());

            String afterReopen = fixture.createOnSource(Kind.ACTOR, "after-reopen");
            RoutingId replacement = RoutingId.from("workload-target-replacement");
            fixture.startTarget(replacement);
            assertRelocated(relocation);

            assertEquals(ZLinkFrameworkRuntimeState.RELOCATED, fixture.source.status().state());
            assertEquals(replacement, fixture.owner(Kind.SPOT_WIDE_SPOT, room));
            assertEquals(replacement, fixture.owner(Kind.ACTOR, existing));
            assertEquals(replacement, fixture.owner(Kind.ACTOR, "held"));
            assertEquals(replacement, fixture.owner(Kind.ACTOR, afterReopen));
            assertEquals(
                    room,
                    await(fixture.target.actorManager().findSpot(existing))
                            .map(spot -> spot.spotId())
                            .orElse("<absent>"));
            assertEquals(0, fixture.activeActorCountOnSource());
        }
    }

    /**
     * Spec §7: if an accepted creation fails while the target disappears leaving only a previously
     * passed unit, the target is rechecked before transitioning to {@code Relocating}, so admission
     * reopens and waits per §5.1.
     */
    @Test
    void failedAcceptedCreationWhileTargetDisappearsReopensAdmissionAndWaits() throws Exception {
        try (var fixture = new TargetWaitFixture(false, false)) {
            String existing = fixture.createOnSource(Kind.ACTOR, "existing");

            var failingGate = new ZLinkRelocationPreflightWorkloadTest.Gate();
            FAILING_FACTORY_GATE.set(failingGate);
            var failingCreation =
                    fixture.source
                            .actorManager()
                            .create("failing", "failing-actor")
                            .submit()
                            .toCompletableFuture();
            await(failingGate.entered);

            fixture.startConnectedTarget();
            var relocation = fixture.relocateSource(WAIT.multipliedBy(4)).toCompletableFuture();
            awaitCondition(() -> !fixture.allSourceAdmissionsOpen());
            assertFalse(fixture.relocatingPublished.get());

            fixture.stopTarget();
            failingGate.release.completeExceptionally(new IllegalStateException("creation failed"));
            var creationOutcome =
                    failingCreation.handle((ignored, failure) -> failure).get(15, TimeUnit.SECONDS);
            assertTrue(creationOutcome != null, "expected accepted creation to fail");

            awaitCondition(fixture::allSourceAdmissionsOpen);
            assertFalse(
                    fixture.relocatingPublished.get(),
                    "must recheck target before publishing Relocating");
            assertFalse(relocation.isDone());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, fixture.source.status().state());

            RoutingId replacement = RoutingId.from("workload-target-replacement");
            fixture.startTarget(replacement);
            assertRelocated(relocation);

            assertEquals(ZLinkFrameworkRuntimeState.RELOCATED, fixture.source.status().state());
            assertEquals(replacement, fixture.owner(Kind.ACTOR, existing));
            assertEquals(0, fixture.activeActorCountOnSource());
        }
    }

    /**
     * Spec §13: deadline expiry before target validation succeeds always reports {@code
     * TargetUnavailable} on both the first attempt and retries; deadline expiry after target
     * validation succeeds or on an empty workload reports {@code DeadlineExceeded}.
     */
    @Test
    void targetWaitDeadlineReturnsSameReasonOnFirstAttemptAndRetry() throws Exception {
        // First attempt times out while checking targets (never confirmed).
        try (var fixture = new TargetWaitFixture(false, false)) {
            fixture.createOnSource(Kind.ACTOR, "existing");
            var scanGate = new ZLinkRelocationPreflightWorkloadTest.Gate();
            fixture.holdTargetScan(1, scanGate);
            var relocation = fixture.relocateSource(Duration.ofMillis(400)).toCompletableFuture();
            await(scanGate.entered);
            var blocked = await(relocation);
            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, blocked.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.TARGET_UNAVAILABLE, blocked.reason());
        }

        // Retry times out while checking targets (first scan returned empty, second hung).
        try (var fixture = new TargetWaitFixture(false, false)) {
            fixture.createOnSource(Kind.ACTOR, "existing");
            fixture.emptyTargetScans.set(1);
            var scanGate = new ZLinkRelocationPreflightWorkloadTest.Gate();
            fixture.holdTargetScan(2, scanGate);
            var relocation = fixture.relocateSource(Duration.ofMillis(400)).toCompletableFuture();
            await(scanGate.entered);
            var blocked = await(relocation);
            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, blocked.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.TARGET_UNAVAILABLE, blocked.reason());
        }

        // Retry confirms target, then accepted creation blocks past deadline -> DeadlineExceeded.
        try (var fixture = new TargetWaitFixture(false, false)) {
            fixture.createOnSource(Kind.ACTOR, "existing");
            var heldGate = gate("factory:after-confirm");
            var heldCreation =
                    fixture.source
                            .actorManager()
                            .create("after-confirm", "actor")
                            .submit()
                            .toCompletableFuture();
            await(heldGate.entered);
            fixture.startConnectedTarget();
            fixture.emptyTargetScans.set(1);

            var relocation = fixture.relocateSource(Duration.ofSeconds(1)).toCompletableFuture();
            awaitCondition(() -> fixture.scanCount.get() >= 2);
            var blocked = await(relocation);
            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, blocked.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.DEADLINE_EXCEEDED, blocked.reason());
            heldGate.release.complete(null);
            assertInstanceOf(ZLinkActorCreateResult.Created.class, await(heldCreation));
        }

        // Empty workload never searches for a target -> DeadlineExceeded.
        try (var fixture = new TargetWaitFixture(false, false)) {
            String closing = fixture.createOnSource(Kind.SPOT_WIDE_SPOT, "closing");
            var closeGate = new ZLinkRelocationPreflightWorkloadTest.Gate();
            fixture.heldWriteGate.set(closeGate);
            fixture.heldWriteKey.set(
                    ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.spot(closing)));
            var spotRef = await(fixture.source.spotManager().find(closing)).orElseThrow();
            var closingFuture = fixture.source.spotManager().close(spotRef).toCompletableFuture();
            await(closeGate.entered);

            var relocation = fixture.relocateSource(Duration.ofMillis(400)).toCompletableFuture();
            var blocked = await(relocation);
            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, blocked.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.DEADLINE_EXCEEDED, blocked.reason());
            assertEquals(0, fixture.scanCount.get());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, fixture.source.status().state());
            closeGate.release.complete(null);
            assertTrue(await(closingFuture));
        }
    }

    private static final AtomicReference<ZLinkRelocationPreflightWorkloadTest.Gate>
            FAILING_FACTORY_GATE = new AtomicReference<>();

    public record FailingPlayer(ZLinkActorContext context)
            implements ZLinkRelocationPreflightWorkloadTest.Member {}

    public static final class FailingPlayerFactory
            implements systems.zlink.framework.actors.ZLinkActorFactory {
        @Override
        public CompletionStage<systems.zlink.framework.actors.ZLinkActor> create(
                ZLinkActorContext context) {
            var gate = FAILING_FACTORY_GATE.getAndSet(null);
            if (gate == null) {
                return CompletableFuture.completedFuture(new FailingPlayer(context));
            }
            gate.entered.complete(null);
            return gate.release.thenApply(ignored -> new FailingPlayer(context));
        }
    }

    private static final String SECOND_MESH = "workload-secondary";
    private static final systems.zlink.contracts.core.RoutingId OTHER_VERSION_RID =
            systems.zlink.contracts.core.RoutingId.from("workload-other-v2");
    private static final AtomicReference<CompletableFuture<Void>> ACTIVE_STREAM_CONNECTED =
            new AtomicReference<>();

    public record TargetWaitStreamSession(ZLinkSessionContext context) implements ZLinkSession {
        @Override
        public CompletionStage<Void> onConnected() {
            var connected = ACTIVE_STREAM_CONNECTED.get();
            if (connected != null) connected.complete(null);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            return CompletableFuture.completedFuture(null);
        }
    }

    private final class TargetWaitFixture implements AutoCloseable {
        final ZLinkInMemoryLocationRepository sharedStore = new ZLinkInMemoryLocationRepository();
        final ZLinkProviderLocationRepository repository =
                new ZLinkProviderLocationRepository(sharedStore);
        final CompletableFuture<Void> firstTargetScan = new CompletableFuture<>();
        final CompletableFuture<Void> streamConnected = new CompletableFuture<>();

        final AtomicBoolean acceptTarget = new AtomicBoolean();
        final CompletableFuture<Integer> targetCheck = new CompletableFuture<>();
        final String controlledMesh;
        final AtomicBoolean everClosedDuringScan = new AtomicBoolean();
        final AtomicBoolean relocatingPublished = new AtomicBoolean();
        final AtomicInteger closedDescriptorScans = new AtomicInteger();
        final AtomicInteger closedAuthorityReads = new AtomicInteger();
        final AtomicInteger openAuthorityReads = new AtomicInteger();
        final AtomicInteger scanCount = new AtomicInteger();
        final AtomicInteger emptyTargetScans = new AtomicInteger();
        final AtomicInteger holdTargetScanAt = new AtomicInteger(-1);
        volatile ZLinkInternalMeshNode sourceNode;
        final AtomicReference<ZLinkRelocationPreflightWorkloadTest.Gate> heldScanGate =
                new AtomicReference<>();
        final AtomicReference<ZLinkStoreKey> heldWriteKey = new AtomicReference<>();
        final AtomicReference<ZLinkRelocationPreflightWorkloadTest.Gate> heldWriteGate =
                new AtomicReference<>();
        final ZLinkFrameworkRuntime source;
        final ZLinkFrameworkRuntime other;
        ZLinkFrameworkRuntime target;
        private int nextId;

        // Scan zero selects the first scan after placement closes.
        void holdTargetScan(int scanNumber, ZLinkRelocationPreflightWorkloadTest.Gate gate) {
            heldScanGate.set(gate);
            holdTargetScanAt.set(scanNumber);
        }

        boolean admitted(RoutingId rid, boolean hasRoom) {
            return repository
                    .listMeshNodes(MESH, ZLinkPageRequest.firstPage())
                    .toCompletableFuture()
                    .join()
                    .items()
                    .stream()
                    .anyMatch(
                            node ->
                                    rid.equals(node.rid())
                                            && node.applicationVersion() == 1L
                                            && node.state() == ZLinkFrameworkRuntimeState.SERVING
                                            && hasRoom == node.capacity().actors().hasRoomFor(1)
                                            && sourceNode.isCanonicalRelocationTargetAdmitted(
                                                    node.rid(), node.lifecycleGeneration()));
        }

        private ZLinkInternalMeshNode observeTarget(ZLinkInternalMeshNode node) {
            if (activeMeshName().equals(node.name())) sourceNode = node;
            return (ZLinkInternalMeshNode)
                    Proxy.newProxyInstance(
                            ZLinkInternalMeshNode.class.getClassLoader(),
                            new Class<?>[] {ZLinkInternalMeshNode.class},
                            (proxy, method, args) -> {
                                try {
                                    Object result = method.invoke(node, args);
                                    if (method.getName()
                                                    .equals("isCanonicalRelocationTargetAdmitted")
                                            && controlledMesh.equals(node.name())
                                            && meshRid(TARGET).equals(args[0])
                                            && Boolean.TRUE.equals(result)
                                            && !acceptTarget.get()) {
                                        targetCheck.complete(scanCount.get());
                                        return false;
                                    }
                                    return result;
                                } catch (InvocationTargetException failure) {
                                    throw failure.getCause();
                                }
                            });
        }

        TargetWaitFixture(boolean withStream, boolean withOtherVersionHost) throws Exception {
            this(withStream, withOtherVersionHost, null);
        }

        TargetWaitFixture(boolean withStream, boolean withOtherVersionHost, String controlledMesh)
                throws Exception {
            this(withStream, withOtherVersionHost ? 2L : 0L, controlledMesh);
        }

        TargetWaitFixture(boolean withStream, long otherVersion, String controlledMesh)
                throws Exception {
            this.controlledMesh = controlledMesh;
            ACTIVE_STREAM_CONNECTED.set(streamConnected);
            var sourceStore =
                    new ZLinkLocationStore() {
                        @Override
                        public CompletionStage<ZLinkStoreReadResult> read(
                                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
                            if (key.value().startsWith("authority\0")) {
                                if (inClosedPreflight()) {
                                    closedAuthorityReads.incrementAndGet();
                                } else {
                                    openAuthorityReads.incrementAndGet();
                                }
                            }
                            return sharedStore.read(key, cancellation);
                        }

                        @Override
                        public CompletionStage<ZLinkStoreWriteResult> write(
                                ZLinkStoreWriteRequest request,
                                ZLinkStoreCancellation cancellation) {
                            CompletionStage<Void> start = CompletableFuture.completedFuture(null);
                            if (isSourceRelocatingDescriptorWrite(request)) {
                                relocatingPublished.set(true);
                            }
                            ZLinkStoreKey key = heldWriteKey.get();
                            if (key != null
                                    && request.mutations().stream()
                                            .anyMatch(mutation -> key.equals(mutation.key()))
                                    && heldWriteKey.compareAndSet(key, null)) {
                                var gate = heldWriteGate.getAndSet(null);
                                if (gate != null) {
                                    gate.entered.complete(null);
                                    start = start.thenCompose(ignored -> gate.release);
                                }
                            }
                            return start.thenCompose(
                                    ignored -> sharedStore.write(request, cancellation));
                        }

                        @Override
                        public CompletionStage<ZLinkStoreScanResult> scan(
                                ZLinkStoreScanRequest request,
                                ZLinkStoreCancellation cancellation) {
                            if (request.prefix().contains("mesh-node") && inClosedPreflight()) {
                                closedDescriptorScans.incrementAndGet();
                            }
                            boolean relocationTargetCheck =
                                    request.prefix().contains("mesh-node")
                                            && StackWalker.getInstance()
                                                    .walk(
                                                            frames ->
                                                                    frames.anyMatch(
                                                                            frame -> {
                                                                                String name =
                                                                                        frame
                                                                                                .getMethodName();
                                                                                return name.equals(
                                                                                                "validateRelocationTargetPopulation")
                                                                                        || name
                                                                                                .equals(
                                                                                                        "automaticRouteMeshRetirePreflight");
                                                                            }));
                            if (relocationTargetCheck) {
                                int currentScan = scanCount.incrementAndGet();
                                boolean closed = source != null && !allSourceAdmissionsOpen();
                                if (closed) everClosedDuringScan.set(true);
                                firstTargetScan.complete(null);
                                int requested = holdTargetScanAt.get();
                                if (currentScan == requested || (requested == 0 && closed)) {
                                    var gate = heldScanGate.getAndSet(null);
                                    if (gate != null) {
                                        gate.entered.complete(null);
                                        return gate.release.thenCompose(
                                                ignored -> sharedStore.scan(request, cancellation));
                                    }
                                }
                                if (emptyTargetScans.getAndUpdate(v -> v > 0 ? v - 1 : 0) > 0) {
                                    return CompletableFuture.completedFuture(
                                            new systems.zlink.framework.locationprovider
                                                    .ZLinkStoreScanPageResult(
                                                    new systems.zlink.framework.locationprovider
                                                            .ZLinkStoreScanPage(
                                                            java.util.List.of(),
                                                            null,
                                                            java.time.Instant.now())));
                                }
                            }
                            return sharedStore.scan(request, cancellation);
                        }
                    };
            var sourceOptions = buildOptions(SOURCE, 1L, sourceStore, null, withStream);
            source =
                    controlledMesh == null
                            ? ZLinkFrameworkRuntimeTestAccess.start(sourceOptions)
                            : ZLinkFrameworkRuntimeTestAccess.startHost(
                                    sourceOptions,
                                    ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                                            new ZLinkJavaBackendAdapterFactory(),
                                            this::observeTarget));
            awaitReady(source);
            String sourceEndpoint =
                    source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
            if (otherVersion > 0) {
                other =
                        ZLinkFrameworkRuntimeTestAccess.start(
                                buildOptions(
                                        OTHER_VERSION_RID,
                                        otherVersion,
                                        sharedStore,
                                        sourceEndpoint,
                                        false));
                awaitReady(other);
                for (var host : java.util.List.of(source, other)) {
                    try (var ready =
                            ZLinkRelocationObservationPublicTest.observe(
                                    host.routeMeshRuntime().observe(MESH, 8),
                                    status -> status.isReady() && status.readyPeerCount() > 0)) {
                        await(ready.result);
                    }
                }
            } else {
                other = null;
            }
        }

        void startTarget(RoutingId targetRid) throws Exception {
            String sourceEndpoint =
                    source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, activeMeshName())
                            .endpoint();
            target =
                    ZLinkFrameworkRuntimeTestAccess.start(
                            buildOptions(targetRid, 1L, sharedStore, sourceEndpoint, false));
            awaitReady(target);
        }

        // Once relocation starts the source can leave Ready before observation begins.
        void startConnectedTarget() throws Exception {
            startTarget(TARGET);
            try (var ready =
                    ZLinkRelocationObservationPublicTest.observe(
                            source.routeMeshRuntime().observe(activeMeshName(), 8),
                            status -> status.isReady() && status.readyPeerCount() > 0)) {
                await(ready.result);
            }
            try (var ready =
                    ZLinkRelocationObservationPublicTest.observe(
                            target.routeMeshRuntime().observe(activeMeshName(), 8),
                            status -> status.isReady() && status.readyPeerCount() > 0)) {
                await(ready.result);
            }
        }

        void stopTarget() throws Exception {
            ZLinkFrameworkRuntime stopping = target;
            target = null;
            if (stopping == null) return;
            await(stopping.shutdown(WAIT));
            stopping.close();
            try (var alone =
                    ZLinkRelocationObservationPublicTest.observe(
                            source.routeMeshRuntime().observe(activeMeshName(), 8),
                            status -> status.readyPeerCount() == 0)) {
                await(alone.result);
            }
            awaitCondition(
                    () ->
                            repository
                                    .listMeshNodes(MESH, ZLinkPageRequest.firstPage())
                                    .toCompletableFuture()
                                    .join()
                                    .items()
                                    .stream()
                                    .noneMatch(
                                            node ->
                                                    !SOURCE.equals(node.rid())
                                                            && node.state()
                                                                    == ZLinkFrameworkRuntimeState
                                                                            .SERVING
                                                            && node.applicationVersion() == 1L));
        }

        private boolean isSourceRelocatingDescriptorWrite(ZLinkStoreWriteRequest request) {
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

        CompletionStage<ZLinkFrameworkRelocationResult> relocateSource(Duration deadline) {
            return source.relocate(
                    new ZLinkFrameworkRelocationOptions(
                            ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE, null, deadline));
        }

        ZLinkRelocationPreflightWorkloadTest.Gate holdSourceActorWrite(String actorId) {
            var gate = new ZLinkRelocationPreflightWorkloadTest.Gate();
            heldWriteGate.set(gate);
            heldWriteKey.set(
                    ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.actor(actorId)));
            return gate;
        }

        String createOnSource(Kind kind, String name) throws Exception {
            RoutingId sourceMeshRid = meshRid(SOURCE);
            RoutingId otherMeshRid = meshRid(OTHER_VERSION_RID);
            for (int attempt = 0; attempt < 64; attempt++) {
                String id = name + "-" + nextId++;
                create(source, kind, id);
                RoutingId owner = owner(kind, id);
                if (sourceMeshRid.equals(owner)) return id;
                if (otherMeshRid.equals(owner)) remove(other, kind, id);
            }
            throw new AssertionError("no placement selected source");
        }

        String createOnOther(Kind kind, String name) throws Exception {
            RoutingId sourceMeshRid = meshRid(SOURCE);
            RoutingId otherMeshRid = meshRid(OTHER_VERSION_RID);
            for (int attempt = 0; attempt < 64; attempt++) {
                String id = name + "-" + nextId++;
                create(other, kind, id);
                RoutingId owner = owner(kind, id);
                if (otherMeshRid.equals(owner)) return id;
                if (sourceMeshRid.equals(owner)) remove(source, kind, id);
            }
            throw new AssertionError("no placement selected other host");
        }

        private RoutingId meshRid(RoutingId nodeRid) {
            return controlledMesh == null || MESH.equals(controlledMesh)
                    ? nodeRid
                    : RoutingId.from(nodeRid + "-secondary");
        }

        private void remove(ZLinkFrameworkRuntime host, Kind kind, String id) throws Exception {
            switch (kind) {
                case ACTOR ->
                        assertTrue(
                                await(
                                        host.actorManager()
                                                .destroy(
                                                        await(host.actorManager().find(id))
                                                                .orElseThrow())));
                case PER_ACTOR_SPOT, SPOT_WIDE_SPOT ->
                        assertTrue(
                                await(
                                        host.spotManager()
                                                .close(
                                                        await(host.spotManager().find(id))
                                                                .orElseThrow())));
                case INSTANCE_SPOT ->
                        throw new IllegalArgumentException("unsupported kind: " + kind);
            }
            awaitCondition(() -> owner(kind, id) == null);
        }

        private void create(ZLinkFrameworkRuntime host, Kind kind, String id) throws Exception {
            switch (kind) {
                case ACTOR -> {
                    var creation =
                            host.actorManager()
                                    .create(id, "actor")
                                    .inMesh(controlledMesh != null ? controlledMesh : MESH);
                    assertInstanceOf(
                            ZLinkActorCreateResult.Created.class, await(creation.submit()));
                }
                case PER_ACTOR_SPOT ->
                        await(host.spotManager().getOrCreate(id, "per-actor").submit());
                case SPOT_WIDE_SPOT ->
                        await(host.spotManager().getOrCreate(id, "spot-wide").submit());
                case INSTANCE_SPOT ->
                        throw new IllegalArgumentException("unsupported kind: " + kind);
            }
        }

        void join(ZLinkFrameworkRuntime host, String actorId, String spotId) throws Exception {
            assertInstanceOf(
                    ZLinkActorJoinCompletion.Accepted.class,
                    await(beginJoin(host, actorId, spotId)));
        }

        CompletableFuture<ZLinkActorJoinCompletion> beginJoin(
                ZLinkFrameworkRuntime host, String actorId, String spotId) throws Exception {
            var joined = new CompletableFuture<ZLinkActorJoinCompletion>();
            ZLinkRelocationPreflightWorkloadTest.registerJoin(actorId, joined);
            await(
                    host.actorClient()
                            .requestToActor(actorId, new Join(spotId))
                            .timeout(WAIT)
                            .submit(String.class));
            return joined;
        }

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

        int activeActorCountOnSource() {
            return ZLinkFrameworkRuntimeTestAccess.actors(source)
                    .activeActorCount(activeMeshName());
        }

        private String activeMeshName() {
            return controlledMesh == null ? MESH : controlledMesh;
        }

        private boolean inClosedPreflight() {
            return source != null && !relocatingPublished.get() && !allSourceAdmissionsOpen();
        }

        boolean allSourceAdmissionsOpen() {
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(source);
            return isOpen(spots.activationAdmission(activeMeshName()))
                    && isOpen(
                            systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess
                                    .instanceReincarnations(spots))
                    && isOpen(
                            systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess
                                    .membershipAdmissions(spots));
        }

        private boolean isOpen(
                systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission admission) {
            try (var permit = admission.acquire("probe")) {
                return true;
            } catch (ZLinkFrameworkException closed) {
                return false;
            }
        }

        private DefaultZLinkFrameworkOptions buildOptions(
                systems.zlink.contracts.core.RoutingId rid,
                long applicationVersion,
                ZLinkLocationStore store,
                String peer,
                boolean withStream) {
            var options = new DefaultZLinkFrameworkOptions();
            options.setApplicationVersion(applicationVersion);
            options.addLocationStore(store);
            options.configureLocations().setRouteCacheMaxAge(Duration.ZERO);
            var node = options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0").setRoutingId(rid);
            if (OTHER_VERSION_RID.equals(rid) && applicationVersion == 1L) {
                node.setActorCapacity(1);
            }
            if (peer != null) node.peerConnections().connect(peer);
            if (SECOND_MESH.equals(controlledMesh)) {
                var second =
                        options.addRouteMesh(SECOND_MESH)
                                .listen("tcp://127.0.0.1:0")
                                .setRoutingId(RoutingId.from(rid + "-secondary"));
                if (peer != null) {
                    second.peerConnections()
                            .connect(
                                    source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, SECOND_MESH)
                                            .endpoint());
                }
                var secondObjects = second.objects().server();
                secondObjects.addEntrySpot(Lobby.class);
                secondObjects.addActorFactory(
                        "actor",
                        Player.class,
                        PlayerFactory.class,
                        factory -> factory.recreateOnRelocation());
            }
            var objects = node.objects().server();
            objects.addEntrySpot(Lobby.class);
            objects.addActorFactory(
                    "actor", Player.class, PlayerFactory.class, f -> f.recreateOnRelocation());
            objects.addActorFactory(
                    "failing-actor",
                    FailingPlayer.class,
                    FailingPlayerFactory.class,
                    f -> f.recreateOnRelocation());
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
            objects.addSpotFactory("spot-wide", WideRoom.class, f -> f.recreateOnRelocation());
            objects.addInstanceSpotFactory(
                    "instance", LiveInstance.class, f -> f.recreateOnRelocation());
            if (withStream) {
                var stream = options.addStreamNode("gateway");
                stream.bind("tcp://127.0.0.1:0");
                stream.registerSession(TargetWaitStreamSession.class);
            }
            return options;
        }

        private void awaitReady(ZLinkFrameworkRuntime runtime) throws Exception {
            await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
            if (!runtime.isReady()) {
                assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
            }
            assertTrue(runtime.isReady());
        }

        @Override
        public void close() {
            ACTIVE_STREAM_CONNECTED.compareAndSet(streamConnected, null);
            var gate = heldWriteGate.getAndSet(null);
            if (gate != null) gate.release.complete(null);
            var scanGate = heldScanGate.getAndSet(null);
            if (scanGate != null) scanGate.release.complete(null);
            clearGates();
            if (target != null) target.close();
            if (other != null) other.close();
            source.close();
        }
    }
}
