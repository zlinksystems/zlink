/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectConflict;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservationRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserveResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserved;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRecordCodec;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.testing.ZLinkReplaceableStore;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Location runtime §6.1: a batch that creates a record holds the lease of the writing host. */
final class ZLinkWriterLeaseTest {
    private final ZLinkReplaceableStore store = new ZLinkReplaceableStore();
    private final ZLinkProviderLocationRepository requester =
            new ZLinkProviderLocationRepository(store);
    private final ZLinkProviderLocationRepository target =
            new ZLinkProviderLocationRepository(store);

    @Test
    void aReservationOnAnotherHostRequiresTheLeasesOfBoth() {
        var requesterToken = claim(requester, "requester");
        var node = publishTarget();

        assertInstanceOf(ZLinkObjectReserved.class, reserve(requester, node));

        var batch = store.writes.getLast();
        assertTrue(requiresLease(batch, requesterToken));
        assertTrue(requiresLease(batch, token(node)));
    }

    @Test
    void aReservationOnThisHostRequiresItsLeaseOnce() {
        var node = publishTarget();

        assertInstanceOf(ZLinkObjectReserved.class, reserve(target, node));

        var batch = store.writes.getLast();
        assertTrue(requiresLease(batch, token(node)));
        assertEquals(
                1,
                batch.conditions().stream()
                        .flatMap(condition -> condition.keys().stream())
                        .filter(ZLinkOwnerLeaseRecordCodec.key(node.ownerId())::equals)
                        .count());
    }

    @Test
    void aHostWithoutALeaseReservesNothing() {
        assertReservesNothing(publishTarget());
    }

    @Test
    void aHostWhoseLeaseEndedReservesNothing() {
        var requesterToken = claim(requester, "requester");
        var node = publishTarget();
        await(requester.releaseOwnerLease(requesterToken));
        assertReservesNothing(node);
    }

    @Test
    void aLeaseThatEndsBeforeTheBatchRefusesIt() {
        var requesterToken = claim(requester, "requester");
        var node = publishTarget();
        store.writes.clear();
        store.beforeNextWrite = () -> await(target.releaseOwnerLease(requesterToken));

        assertInstanceOf(ZLinkObjectConflict.class, reserve(requester, node));
        assertNoAuthority();
    }

    /** The target joined the new namespace first. The requester still has its old lease. */
    @Test
    void aHostThatMissedTheReplacementOfTheStoreReservesNothing() {
        claim(requester, "requester");
        store.empty();
        assertReservesNothing(publishTarget());
    }

    @Test
    void aConfirmedClaimIsTheLeaseOfTheWriter() {
        var requesterToken = claim(new ZLinkProviderLocationRepository(store), "requester");
        var node = publishTarget();
        assertInstanceOf(
                ZLinkOwnerLeaseFound.class,
                await(
                        requester.confirmOwnerLease(
                                "requester", ignored -> CompletableFuture.completedFuture(null))));

        assertInstanceOf(ZLinkObjectReserved.class, reserve(requester, node));
        assertTrue(requiresLease(store.writes.getLast(), requesterToken));
    }

    private void assertReservesNothing(ZLinkMeshNodeDescriptor node) {
        store.writes.clear();
        assertInstanceOf(ZLinkObjectConflict.class, reserve(requester, node));
        assertEquals(List.of(), store.writes);
        assertNoAuthority();
    }

    private void assertNoAuthority() {
        assertTrue(store.keys().stream().noneMatch(key -> key.startsWith("authority\0")));
    }

    private ZLinkMeshNodeDescriptor publishTarget() {
        var node =
                ZLinkLocationDescriptorFixture.descriptor(
                        claim(target, "target"),
                        "target-node",
                        ZLinkPlacementObjectKind.USER_SPOT,
                        10);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                await(target.updateMeshNode(node, ZLinkLocationWriteIntent.NEW_CLAIM)).status());
        return node;
    }

    private static ZLinkLocationOwnerToken claim(
            ZLinkProviderLocationRepository repository, String ownerId) {
        return assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        await(repository.claimOwnerLease(ownerId, Duration.ofMinutes(1))))
                .token();
    }

    private static ZLinkObjectReserveResult reserve(
            ZLinkProviderLocationRepository repository, ZLinkMeshNodeDescriptor node) {
        return await(
                repository.reserve(
                        new ZLinkObjectReservationRequest(
                                ZLinkPlacementObjectKind.ACTOR,
                                ZLinkAuthorityKeyCodec.actor("actor"),
                                "player",
                                systems.zlink.framework.testing.ZLinkTestCreationOperations.next(),
                                new ZLinkMeshNodeDescriptorKey(node.meshName(), node.rid()),
                                node.lifecycleGeneration(),
                                token(node),
                                new ZLinkActorAuthorityPayloadCodec()
                                        .encode(
                                                ZLinkActorAuthorityPayloadCodec.State.CREATING,
                                                "player",
                                                "actor",
                                                node.entrySpotId().orElseThrow(),
                                                1,
                                                1,
                                                node.ownerId(),
                                                node.leaseGeneration(),
                                                node.meshName(),
                                                node.rid(),
                                                node.lifecycleGeneration()),
                                ZLinkPlacementCapacityBundle.actor(1)),
                        () -> false));
    }

    private static boolean requiresLease(
            ZLinkStoreWriteRequest batch, ZLinkLocationOwnerToken token) {
        return ZLinkReplaceableStore.requires(
                batch,
                ZLinkOwnerLeaseRecordCodec.valueCondition(
                        token.ownerId(), token.leaseGeneration()));
    }

    private static ZLinkLocationOwnerToken token(ZLinkMeshNodeDescriptor node) {
        return new ZLinkLocationOwnerToken(node.ownerId(), node.leaseGeneration());
    }

    private static <T> T await(CompletionStage<T> stage) {
        return stage.toCompletableFuture().join();
    }
}
