package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.spots.ZLinkCanonicalRelocationStateMachineTest.OPEN;
import static systems.zlink.framework.runtime.spots.ZLinkCanonicalRelocationStateMachineTest.STAGE_DEADLINE;
import static systems.zlink.framework.runtime.spots.ZLinkCanonicalRelocationStateMachineTest.descriptor;
import static systems.zlink.framework.runtime.spots.ZLinkCanonicalRelocationStateMachineTest.readActorAuthority;
import static systems.zlink.framework.runtime.spots.ZLinkCanonicalRelocationStateMachineTest.targetAttempt;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateConflict;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateParticipant;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregatePrepareRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregatePrepared;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservationRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserved;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReleaseResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.spots.ZLinkCanonicalRelocationStateMachineTest.Fixture;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletionException;

final class ZLinkStandaloneActorRelocationAuthorityTest {
    private final ZLinkCanonicalRelocationStateMachineTest fixtures =
            new ZLinkCanonicalRelocationStateMachineTest();

    private Fixture standaloneAuthorityFixture(boolean inMemoryAuthority) {
        return fixtures.standaloneAuthorityFixture(inMemoryAuthority);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void preparedStandaloneCommitRejectsReleasedTargetLease(boolean inMemoryAuthority) {
        var fixture = standaloneAuthorityFixture(inMemoryAuthority);
        var prepared = prepareStandalone(fixture);
        var before = readActorAuthority(fixture);
        assertEquals("prepared", before.relocation().phase());
        assertEquals(
                ZLinkOwnerLeaseReleaseResult.RELEASED,
                fixture.locations()
                        .releaseOwnerLease(prepared.request().targetOwner())
                        .toCompletableFuture()
                        .join());

        assertStandaloneCommitConflict(fixture, prepared);

        var after = readActorAuthority(fixture);
        assertEquals(before.storeVersion(), after.storeVersion());
        assertEquals(before.ownerId(), after.ownerId());
        assertEquals(before.ownerLeaseGeneration(), after.ownerLeaseGeneration());
        assertEquals(before.allocation(), after.allocation());
        assertEquals(before.objectGeneration(), after.objectGeneration());
        assertEquals(before.authorityOwnerGeneration(), after.authorityOwnerGeneration());
        assertEquals(before.aggregateGeneration(), after.aggregateGeneration());
        assertEquals(before.relocation(), after.relocation());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void standaloneCommitAndAggregatePrepareRespectCapacityAcrossDescriptorLifecycles(
            boolean inMemoryAuthority) {
        var fixture = standaloneAuthorityFixture(inMemoryAuthority);
        var prepared = prepareStandalone(fixture);
        var request = prepared.request();
        var locations = fixture.locations();
        var targetKey = request.targetDescriptor();
        var owner = request.targetOwner();
        long oldGeneration = request.targetDescriptorLifecycleGeneration();
        long nextGeneration = oldGeneration + 1;
        var oldDescriptor = descriptor(targetKey.rid(), oldGeneration, owner, "target-entry");
        var before = readActorAuthority(fixture);
        var pending =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                locations
                                        .reserve(
                                                new ZLinkObjectReservationRequest(
                                                        ZLinkPlacementObjectKind.ACTOR,
                                                        ZLinkAuthorityKeyCodec.actor(
                                                                "pending-actor"),
                                                        before.allocation().stableType(),
                                                        "creation-root",
                                                        new byte[32],
                                                        32,
                                                        targetKey,
                                                        oldGeneration,
                                                        owner,
                                                        before.payload(),
                                                        ZLinkPlacementCapacityBundle.actor(
                                                                oldDescriptor
                                                                        .capacity()
                                                                        .actors()
                                                                        .limit())),
                                                OPEN)
                                        .toCompletableFuture()
                                        .join())
                        .reservation();
        republishTargetDescriptor(locations, request);

        assertStandaloneCommitConflict(fixture, prepared);
        assertEquals(before.storeVersion(), readActorAuthority(fixture).storeVersion());
        var participant = request.participants().getFirst();
        var aggregate =
                new ZLinkAggregatePrepareRequest(
                        UUID.randomUUID(),
                        1,
                        List.of(
                                new ZLinkAggregateParticipant(
                                        participant.authorityKey(),
                                        before.objectGeneration(),
                                        before.authorityOwnerGeneration(),
                                        before.storeVersion(),
                                        participant.ownerTransition(),
                                        participant.applicationAuthorityPayload(),
                                        participant.membershipMutation())),
                        targetKey,
                        nextGeneration,
                        request.capacityBundle(),
                        owner);
        var whileFull = locations.prepareAggregate(aggregate, OPEN).toCompletableFuture().join();
        boolean released =
                locations
                        .releaseEndedReservation(
                                pending.authorityKey(), pending.storeVersion(), OPEN)
                        .toCompletableFuture()
                        .join();
        var afterRelease = locations.prepareAggregate(aggregate, OPEN).toCompletableFuture().join();
        assertAll(
                () -> assertInstanceOf(ZLinkAggregateConflict.class, whileFull),
                () -> assertTrue(released),
                () -> assertInstanceOf(ZLinkAggregatePrepared.class, afterRelease));
    }

    @Test
    void standaloneActorRejectsSkippedFirstTargetAttempt() {
        var fixture = standaloneAuthorityFixture(true);
        var request = fixture.request(new byte[] {1}, 2);
        var rejected =
                assertThrows(
                        CompletionException.class,
                        () ->
                                fixture.source()
                                        .stage(
                                                fixture.targetRid(),
                                                request,
                                                Duration.ofSeconds(2),
                                                STAGE_DEADLINE)
                                        .toCompletableFuture()
                                        .join());
        assertInstanceOf(ZLinkFrameworkException.class, rejected.getCause());
        assertEquals(fixture.sourceSnapshot().ownerId(), readActorAuthority(fixture).ownerId());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void standaloneCommitAllowsDescriptorLifecycleChangeWhenCapacityIsAvailable(
            boolean inMemoryAuthority) {
        var fixture = standaloneAuthorityFixture(inMemoryAuthority);
        var prepared = prepareStandalone(fixture);
        var request = prepared.request();
        republishTargetDescriptor(fixture.locations(), request);

        var published =
                new ZLinkAggregateRelocationCoordinator(fixture.locations())
                        .commit(prepared, List.of(), OPEN)
                        .toCompletableFuture()
                        .join();

        var after = readActorAuthority(fixture);
        assertEquals(request.targetOwner().ownerId(), after.ownerId());
        assertEquals(request.targetDescriptor(), after.allocation().descriptor());
        assertEquals(
                published.targetOwnerGenerations().get(fixture.authorityKey()),
                after.authorityOwnerGeneration());
        assertTrue(
                after.authorityOwnerGeneration()
                        > fixture.sourceSnapshot().authorityOwnerGeneration());
        assertEquals("committed", after.relocation().phase());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void standaloneCommitAllowsTargetLivenessToEndWhenCapacityIsAvailable(
            boolean inMemoryAuthority) {
        var fixture = standaloneAuthorityFixture(inMemoryAuthority);
        var prepared = prepareStandalone(fixture);
        var request = prepared.request();
        var target =
                descriptor(
                        request.targetDescriptor().rid(),
                        request.targetDescriptorLifecycleGeneration(),
                        request.targetOwner(),
                        "target-entry",
                        systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState.STOPPED,
                        2);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                fixture.locations()
                        .updateMeshNode(target, ZLinkLocationWriteIntent.RENEW)
                        .toCompletableFuture()
                        .join()
                        .status());

        var published =
                new ZLinkAggregateRelocationCoordinator(fixture.locations())
                        .commit(prepared, List.of(), OPEN)
                        .toCompletableFuture()
                        .join();

        var after = readActorAuthority(fixture);
        assertEquals(request.targetOwner().ownerId(), after.ownerId());
        assertEquals(request.targetDescriptor(), after.allocation().descriptor());
        assertEquals(
                published.targetOwnerGenerations().get(fixture.authorityKey()),
                after.authorityOwnerGeneration());
        assertEquals("committed", after.relocation().phase());
    }

    private static void republishTargetDescriptor(
            ZLinkLocationRepository locations,
            ZLinkAggregateRelocationCoordinator.Request request) {
        var owner = request.targetOwner();
        var target = request.targetDescriptor();
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                locations.removeMeshNode(target, owner).toCompletableFuture().join());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                locations
                        .updateMeshNode(
                                descriptor(
                                        target.rid(),
                                        request.targetDescriptorLifecycleGeneration() + 1,
                                        owner,
                                        "target-entry"),
                                ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .join()
                        .status());
    }

    private static ZLinkAggregateRelocationCoordinator.Prepared prepareStandalone(Fixture fixture) {
        var request = fixture.request(new byte[] {1});
        fixture.source()
                .stage(fixture.targetRid(), request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        return targetAttempt(fixture.target(), request.fence()).prepared().join();
    }

    private static void assertStandaloneCommitConflict(
            Fixture fixture, ZLinkAggregateRelocationCoordinator.Prepared prepared) {
        var coordinator = new ZLinkAggregateRelocationCoordinator(fixture.locations());
        var rejected =
                assertThrows(
                        CompletionException.class,
                        () ->
                                coordinator
                                        .commit(prepared, List.of(), OPEN)
                                        .toCompletableFuture()
                                        .join());
        assertInstanceOf(
                ZLinkAggregateRelocationCoordinator.AuthorityConflictException.class,
                rejected.getCause());
    }
}
