package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.locations.ZLinkOwnerLeaseReadOrder;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/** Framework-private repository for decoded location and relocation state. */
public interface ZLinkLocationRepository {
    /** A repository without a durable namespace always holds the same Store. */
    ZLinkStoreId IN_PROCESS_STORE_ID = new ZLinkStoreId(0L, 0L);

    default CompletionStage<ZLinkLocationWriteResult> updateMeshNode(
            ZLinkMeshNodeDescriptor descriptor, ZLinkLocationWriteIntent intent) {
        return updateMeshNode(descriptor, (ZLinkDescriptorWriteIntent) intent);
    }

    CompletionStage<ZLinkLocationWriteResult> updateMeshNode(
            ZLinkMeshNodeDescriptor descriptor, ZLinkDescriptorWriteIntent intent);

    CompletionStage<ZLinkLocationWriteStatus> removeMeshNode(
            ZLinkMeshNodeDescriptorKey key, ZLinkLocationOwnerToken owner);

    default CompletionStage<ZLinkLocationWriteStatus> removeMeshNode(
            ZLinkMeshNodeDescriptorKey key,
            ZLinkLocationOwnerToken owner,
            ZLinkStoreCancellation cancellation) {
        return removeMeshNode(key, owner);
    }

    CompletionStage<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> listMeshNodes(
            String meshName, ZLinkPageRequest page);

    default CompletionStage<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> listMeshNodes(
            String meshName, ZLinkPageRequest page, ZLinkStoreCancellation.Admission cancellation) {
        if (cancellation.isCancellationRequested()) {
            return CompletableFuture.failedFuture(new CancellationException());
        }
        return listMeshNodes(meshName, page);
    }

    /** Refreshes the confirmed metric record for one local descriptor polling cycle. */
    default CompletionStage<Void> refreshCapacityMetrics(ZLinkMeshNodeDescriptorKey local) {
        return CompletableFuture.completedFuture(null);
    }

    CompletionStage<ZLinkLocationWriteResult> updateClientServer(
            ZLinkClientServerServerDescriptor descriptor, ZLinkLocationWriteIntent intent);

    CompletionStage<ZLinkLocationWriteStatus> removeClientServer(
            ZLinkClientServerServerDescriptorKey key, ZLinkLocationOwnerToken owner);

    CompletionStage<ZLinkLocationPage<ZLinkClientServerServerDescriptor>> listClientServers(
            String channelName, ZLinkPageRequest page);

    CompletionStage<ZLinkLocationWriteResult> updateFanoutPublisher(
            ZLinkFanoutPublisherDescriptor descriptor, ZLinkLocationWriteIntent intent);

    CompletionStage<ZLinkLocationWriteStatus> removeFanoutPublisher(
            ZLinkFanoutPublisherDescriptorKey key, ZLinkLocationOwnerToken owner);

    CompletionStage<ZLinkLocationPage<ZLinkFanoutPublisherDescriptor>> listFanoutPublishers(
            String channelName, ZLinkPageRequest page);

    /** Observes decoded MeshNode descriptors and owner leases read from the Store (§4.1). */
    interface PeerOwnerReadObserver {
        long storeEpoch();

        void onMeshNodesRead(
                ZLinkOwnerLeaseReadOrder.ReadIdentity readIdentity,
                List<ZLinkMeshNodeDescriptor> descriptors);

        void onOwnerLeaseRead(
                String ownerId,
                ZLinkOwnerLeaseReadOrder.ReadIdentity readIdentity,
                ZLinkOwnerLeaseReadResult result);
    }

    /** Reports each Store time and a detected rollback. Without a durable Store nothing is. */
    default void observeStore(ZLinkStoreObserver observer) {}

    /** Connects the observer that updates remembered peer owner values from Store reads (§4.1). */
    default void observePeerOwnerReads(PeerOwnerReadObserver observer) {}

    /** Reports the Store ID that this host accepted for the current lifecycle. */
    default void storeIdentified(ZLinkStoreId storeId) {}

    /** Finishes a committed marker before the participant can release its relocation slot. */
    default CompletionStage<Void> normalizeCommittedMarker(
            ZLinkAggregateFence fence, String key, ZLinkStoreCancellation cancellation) {
        return CompletableFuture.completedFuture(null);
    }

    /** Reports the owner lease token that this host accepted. */
    default void ownerLeaseAccepted(ZLinkLocationOwnerToken token) {}

    /** Drops what was remembered about the Store, because it was replaced or went back. */
    default void storeReplaced() {}

    /** Every MeshNode descriptor of the namespace, across mesh names. */
    default CompletionStage<List<ZLinkMeshNodeDescriptor>> listAllMeshNodes() {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("This repository cannot list all meshes"));
    }

    /**
     * Reads the ID of the Store namespace and creates it when there is none. A host that remembers
     * a Store ID must not call this: an emptied Store would then look like the one it left.
     */
    default CompletionStage<ZLinkStoreId> readOrCreateStoreId(ZLinkStoreCancellation cancellation) {
        return CompletableFuture.completedFuture(IN_PROCESS_STORE_ID);
    }

    /** Completes any persistent format conversion required before startup writes. */
    default CompletionStage<ZLinkStoreFormatResult> convertStoreFormat(
            ZLinkStoreId storeId, ZLinkStoreCancellation cancellation) {
        return CompletableFuture.completedFuture(ZLinkStoreFormatResult.READY);
    }

    CompletionStage<ZLinkOwnerLeaseClaimResult> claimOwnerLease(String ownerId, Duration leaseTtl);

    /** A host acknowledges isolated IDs only after its local executions have stopped. */
    default CompletionStage<ZLinkOwnerLeaseClaimResult> claimOwnerLease(
            String ownerId,
            Duration leaseTtl,
            ZLinkStoreId storeId,
            Function<Set<String>, CompletionStage<Set<String>>> discard) {
        return claimOwnerLease(ownerId, leaseTtl);
    }

    default CompletionStage<ZLinkOwnerLeaseReadResult> confirmOwnerLease(
            String ownerId, Function<Set<String>, CompletionStage<Set<String>>> discard) {
        return readOwnerLease(ownerId);
    }

    CompletionStage<ZLinkOwnerLeaseReadResult> readOwnerLease(String ownerId);

    default CompletionStage<ZLinkOwnerLeaseReadResult> readOwnerLease(
            String ownerId, ZLinkStoreCancellation cancellation) {
        if (cancellation.isCancellationRequested()) {
            return CompletableFuture.failedFuture(new CancellationException());
        }
        return readOwnerLease(ownerId);
    }

    CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
            ZLinkLocationOwnerToken token, Duration leaseTtl);

    /** A host acknowledges isolated IDs only after its local executions have stopped. */
    default CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
            ZLinkLocationOwnerToken token,
            Duration leaseTtl,
            Function<Set<String>, CompletionStage<Set<String>>> discard) {
        return renewOwnerLease(token, leaseTtl);
    }

    default CompletionStage<Boolean> cleanupIsolation(
            String key, ZLinkStoreCancellation cancellation) {
        return java.util.concurrent.CompletableFuture.completedFuture(false);
    }

    CompletionStage<ZLinkOwnerLeaseReleaseResult> releaseOwnerLease(ZLinkLocationOwnerToken token);

    CompletionStage<ZLinkAuthorityReadResult> read(String key, ZLinkStoreCancellation cancellation);

    CompletionStage<ZLinkAuthorityWriteResult> compareExchange(
            String key,
            ZLinkAuthorityExpectation expectation,
            ZLinkAuthorityMutation mutation,
            ZLinkStoreCancellation cancellation);

    /**
     * Cleans one locally discarded incarnation after accepted membership additions have settled.
     * False leaves it for the existing renewal interval; the repository owns Store eligibility.
     */
    default CompletionStage<Boolean> cleanupDiscarded(
            String key,
            ZLinkAuthoritySnapshot discarded,
            ZLinkLocationOwnerToken currentOwner,
            ZLinkStoreCancellation cancellation) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("Discard cleanup is not supported"));
    }

    CompletionStage<ZLinkAuthorityScanResult> list(
            String prefix,
            Optional<ZLinkAuthorityScanCursor> cursor,
            int limit,
            ZLinkStoreCancellation cancellation);

    CompletionStage<ZLinkObjectReserveResult> reserve(
            ZLinkObjectReservationRequest request, ZLinkStoreCancellation cancellation);

    default CompletionStage<ZLinkObjectReserveResult> reserve(
            ZLinkObjectReservationRequest request,
            ZLinkStoreCancellation cancellation,
            String reservationId) {
        return reserve(request, cancellation);
    }

    default CompletionStage<ZLinkObjectReserveResult> reserve(
            ZLinkObjectReservationRequest request,
            ZLinkStoreCancellation cancellation,
            java.util.function.BooleanSupplier stopRetry) {
        return reserve(request, cancellation);
    }

    default CompletionStage<ZLinkObjectReserveResult> reserve(
            ZLinkObjectReservationRequest request,
            ZLinkStoreCancellation cancellation,
            String reservationId,
            java.util.function.BooleanSupplier stopRetry) {
        return reserve(request, cancellation, reservationId);
    }

    CompletionStage<ZLinkObjectCommitResult> commit(
            ZLinkObjectReservation reservation,
            byte[] readyPayload,
            ZLinkStoreCancellation cancellation);

    CompletionStage<ZLinkObjectCommitResult> commit(
            ZLinkObjectReservation reservation,
            byte[] readyPayload,
            ZLinkCreationOperationTerminal terminal,
            ZLinkStoreCancellation cancellation);

    default CompletionStage<ZLinkObjectCommitResult> commit(
            ZLinkObjectReservation reservation, byte[] readyPayload, long deadlineUnixMs) {
        return commit(
                reservation, readyPayload, () -> System.currentTimeMillis() >= deadlineUnixMs);
    }

    default CompletionStage<ZLinkObjectCommitResult> commit(
            ZLinkObjectReservation reservation,
            byte[] readyPayload,
            ZLinkCreationOperationTerminal terminal,
            long deadlineUnixMs) {
        return commit(
                reservation,
                readyPayload,
                terminal,
                () -> System.currentTimeMillis() >= deadlineUnixMs);
    }

    CompletionStage<ZLinkObjectRejectResult> reject(
            ZLinkObjectReservation reservation,
            ZLinkCreationOperationTerminal terminal,
            ZLinkStoreCancellation cancellation);

    default CompletionStage<Boolean> releaseEndedReservation(
            String key, String expectedStoreVersion, ZLinkStoreCancellation cancellation) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException(
                        "Reservation lifecycle recovery is not supported"));
    }

    CompletionStage<ZLinkObjectAbortResult> abort(
            ZLinkObjectReservation reservation, ZLinkStoreCancellation cancellation);

    CompletionStage<ZLinkObjectAbortResult> abort(
            ZLinkObjectReservation reservation,
            ZLinkCreationOperationTerminal terminal,
            ZLinkStoreCancellation cancellation);

    CompletionStage<ZLinkCreationTerminalReadResult> readCreationTerminal(
            ZLinkCreationOperationIdentity operation, ZLinkStoreCancellation cancellation);

    CompletionStage<ZLinkAggregatePrepareResult> prepareAggregate(
            ZLinkAggregatePrepareRequest request, ZLinkStoreCancellation cancellation);

    CompletionStage<ZLinkAggregateCommitResult> commitAggregate(
            ZLinkAggregateFence fence,
            List<ZLinkRelocationReplyRow> acceptedReplies,
            ZLinkStoreCancellation cancellation,
            String representativeKey,
            long targetAttemptGeneration,
            String representativeStoreVersion);

    default CompletionStage<ZLinkRelocationReplyRow> updateRelocationReply(
            ZLinkRelocationReplyRow update, ZLinkStoreCancellation cancellation) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("relocation reply rows are not supported"));
    }

    default CompletionStage<Optional<ZLinkRelocationReplyRow>> readRelocationReply(
            UUID relocationId,
            ZLinkRelocationReplyRow.Source source,
            String operationId,
            ZLinkStoreCancellation cancellation) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("relocation reply rows are not supported"));
    }

    default CompletionStage<List<ZLinkRelocationReplyRow.Stored>> readActiveRelocationReplies(
            UUID relocationId, ZLinkStoreCancellation cancellation) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("relocation reply scan is not supported"));
    }

    CompletionStage<ZLinkAggregateAbortResult> abortAggregate(
            ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation);

    default CompletionStage<byte[]> sealAggregateInventory(
            ZLinkAggregateFence fence,
            List<ZLinkAggregateParticipant> participants,
            ZLinkStoreCancellation cancellation) {
        if (this instanceof systems.zlink.framework.locationprovider.ZLinkLocationStore provider) {
            return new ZLinkAggregateInventoryStore(provider)
                    .store(fence, participants, cancellation::isCancellationRequested);
        }
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("aggregate inventory is not supported"));
    }

    default CompletionStage<List<ZLinkAggregateInventoryStore.StoredParticipant>>
            readAggregateInventory(
                    ZLinkAggregateFence fence, byte[] digest, ZLinkStoreCancellation cancellation) {
        if (this instanceof systems.zlink.framework.locationprovider.ZLinkLocationStore provider) {
            return new ZLinkAggregateInventoryStore(provider)
                    .load(fence, -1, digest, cancellation::isCancellationRequested);
        }
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("aggregate inventory is not supported"));
    }

    default CompletionStage<Void> deleteAggregateInventory(
            ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
        if (this instanceof systems.zlink.framework.locationprovider.ZLinkLocationStore provider) {
            return new ZLinkAggregateInventoryStore(provider)
                    .delete(fence, cancellation::isCancellationRequested);
        }
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("aggregate inventory is not supported"));
    }

    /** Reads the private committed aggregate marker, if one exists. */
    default CompletionStage<Optional<ZLinkAggregateProgressSnapshot>> readAggregateProgress(
            ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException(
                        "aggregate progress is not supported by this repository"));
    }

    /** Removes the committed record left after the inventory root has been deleted. */
    default CompletionStage<Boolean> removeCommittedRemainder(
            ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
        return CompletableFuture.completedFuture(true);
    }

    /** Releases a marker after participant rows are steady and verified. */
    default CompletionStage<Boolean> removeAggregateProgress(
            ZLinkAggregateFence fence,
            String expectedStoreVersion,
            ZLinkStoreCancellation cancellation) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException(
                        "aggregate progress is not supported by this repository"));
    }

    CompletionStage<Long> removeAllByOwner(ZLinkLocationOwnerToken owner);

    default CompletionStage<Long> removeAllByOwner(
            ZLinkLocationOwnerToken owner, ZLinkStoreCancellation cancellation) {
        if (cancellation.isCancellationRequested())
            return CompletableFuture.failedFuture(
                    new java.util.concurrent.TimeoutException("host shutdown deadline expired"));
        return removeAllByOwner(owner);
    }

    default CompletionStage<ZLinkOwnerLeaseReleaseResult> releaseOwnerLease(
            ZLinkLocationOwnerToken token, ZLinkStoreCancellation cancellation) {
        if (cancellation.isCancellationRequested())
            return CompletableFuture.failedFuture(
                    new java.util.concurrent.TimeoutException("host shutdown deadline expired"));
        return releaseOwnerLease(token);
    }

    default CompletionStage<OptionalLong> getMeshNodeChangeStamp(String meshName) {
        return CompletableFuture.completedFuture(OptionalLong.empty());
    }
}
