package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics.LocationOperation;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;

/** Keeps the public opaque provider boundary separate from Framework-owned location records. */
public final class ZLinkProviderLocationRepository implements ZLinkLocationRepository {
    final ProviderBoundary provider;
    private final ZLinkProviderOwnerLeaseRepository owners;
    private final ZLinkProviderDescriptorRepository descriptors;
    private final ZLinkProviderAuthorityRepository authority;
    private final ZLinkOwnerLeaseWaitTracker ownerLeaseWait;
    private final ZLinkStoreIdRecord storeIds;
    private final ZLinkWriterLease writer = new ZLinkWriterLease();
    private final ZLinkStoreObservation observation = new ZLinkStoreObservation(writer);

    public ZLinkProviderLocationRepository(ZLinkLocationStore provider) {
        this(provider, System::nanoTime, Duration.ZERO);
    }

    public ZLinkProviderLocationRepository(
            ZLinkLocationStore provider, LongSupplier monotonicNanos, Duration releaseWait) {
        this(provider, monotonicNanos, releaseWait, new ZLinkStoreLifetime(provider));
    }

    public ZLinkProviderLocationRepository(
            ZLinkLocationStore provider,
            LongSupplier monotonicNanos,
            Duration releaseWait,
            ZLinkStoreLifetime lifetime) {
        this.provider =
                new ProviderBoundary(
                        Objects.requireNonNull(provider, "provider"), lifetime, observation);
        this.ownerLeaseWait = new ZLinkOwnerLeaseWaitTracker(monotonicNanos, releaseWait);
        this.storeIds = new ZLinkStoreIdRecord(this.provider);
        this.owners = new ZLinkProviderOwnerLeaseRepository(this.provider, observation);
        this.descriptors =
                new ZLinkProviderDescriptorRepository(
                        this.provider, this.ownerLeaseWait, this.observation);
        this.authority =
                new ZLinkProviderAuthorityRepository(
                        this.provider, this.descriptors, this.ownerLeaseWait, this.writer);
    }

    public static void validateAuthorityRecord(
            byte[] payload,
            long objectGeneration,
            long authorityOwnerGeneration,
            ZLinkLocationOwnerToken owner,
            ZLinkPlacementAllocation allocation,
            ZLinkPendingObjectCreation pending,
            ZLinkAuthorityRelocation relocation) {
        ZLinkProviderAuthorityRepository.encode(
                authorityRecord(
                        payload,
                        objectGeneration,
                        authorityOwnerGeneration,
                        owner,
                        allocation,
                        pending,
                        relocation));
    }

    public static void validateMarkedAuthorityRecord(
            byte[] payload,
            long objectGeneration,
            long authorityOwnerGeneration,
            ZLinkLocationOwnerToken owner,
            ZLinkPlacementAllocation allocation,
            ZLinkAuthorityRelocation relocation,
            String visibleVersion,
            ZLinkAggregatePrepareRequest request,
            int index,
            long targetOwnerGeneration) {
        var current =
                authorityRecord(
                        payload,
                        objectGeneration,
                        authorityOwnerGeneration,
                        owner,
                        allocation,
                        null,
                        relocation);
        ZLinkProviderAuthorityRepository.encode(
                ZLinkProviderAuthorityRepository.markAggregateParticipant(
                        current, request, index, targetOwnerGeneration, visibleVersion));
    }

    private static ZLinkProviderAuthorityRepository.AuthorityRecord authorityRecord(
            byte[] payload,
            long objectGeneration,
            long authorityOwnerGeneration,
            ZLinkLocationOwnerToken owner,
            ZLinkPlacementAllocation allocation,
            ZLinkPendingObjectCreation pending,
            ZLinkAuthorityRelocation relocation) {
        return new ZLinkProviderAuthorityRepository.AuthorityRecord(
                payload,
                objectGeneration,
                authorityOwnerGeneration,
                owner.ownerId(),
                owner.leaseGeneration(),
                allocation,
                Optional.ofNullable(pending),
                null,
                null,
                relocation);
    }

    @Override
    public CompletionStage<ZLinkStoreId> readOrCreateStoreId(ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.READ,
                () ->
                        storeIds.readOrCreate(cancellation::isCancellationRequested)
                                .thenApply(
                                        id -> {
                                            if (!observation.isObserved())
                                                observation.identified(id);
                                            return id;
                                        }));
    }

    @Override
    public CompletionStage<List<ZLinkMeshNodeDescriptor>> listAllMeshNodes() {
        return observeStore(LocationOperation.READ, descriptors::listAllMeshNodes);
    }

    @Override
    public void observeStore(ZLinkStoreObserver observer) {
        observation.observer(Objects.requireNonNull(observer, "observer"));
    }

    @Override
    public void observePeerOwnerReads(PeerOwnerReadObserver observer) {
        observation.peerOwnerObserver(Objects.requireNonNull(observer, "observer"));
    }

    @Override
    public void storeIdentified(ZLinkStoreId storeId) {
        observation.identified(Objects.requireNonNull(storeId, "storeId"));
    }

    @Override
    public CompletionStage<Void> normalizeCommittedMarker(
            ZLinkAggregateFence fence, String key, ZLinkStoreCancellation cancellation) {
        return authority.normalizeCommittedMarker(fence, key, cancellation);
    }

    @Override
    public void ownerLeaseAccepted(ZLinkLocationOwnerToken token) {
        authority.discardCommittedMarkers();
        writer.hold(Objects.requireNonNull(token, "token"));
    }

    @Override
    public void storeReplaced() {
        observation.forget();
        ownerLeaseWait.storeChanged();
        authority.discardCommittedMarkers();
        writer.hold(null);
    }

    @Override
    public CompletionStage<ZLinkStoreFormatResult> convertStoreFormat(
            ZLinkStoreId storeId, ZLinkStoreCancellation cancellation) {
        return new ZLinkLocationStoreFormat(
                        provider,
                        cancellation::isCancellationRequested,
                        storeIds,
                        Objects.requireNonNull(storeId, "storeId"))
                .convert();
    }

    public systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics.Registration
            registerCapacityObservation() {
        return authority.registerCapacityObservation();
    }

    @Override
    public CompletionStage<ZLinkLocationWriteResult> updateMeshNode(
            ZLinkMeshNodeDescriptor descriptor, ZLinkDescriptorWriteIntent intent) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () ->
                        descriptors
                                .updateMeshNode(descriptor, intent)
                                .thenApply(
                                        result -> {
                                            if (result.status() == ZLinkLocationWriteStatus.STORED)
                                                authority.registerCapacityMetrics(descriptor);
                                            return result;
                                        }));
    }

    @Override
    public CompletionStage<ZLinkLocationWriteStatus> removeMeshNode(
            ZLinkMeshNodeDescriptorKey key, ZLinkLocationOwnerToken owner) {
        return removeMeshNode(key, owner, () -> false);
    }

    @Override
    public CompletionStage<ZLinkLocationWriteStatus> removeMeshNode(
            ZLinkMeshNodeDescriptorKey key,
            ZLinkLocationOwnerToken owner,
            ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.RELEASE,
                () ->
                        descriptors
                                .removeMeshNode(key, owner, cancellation::isCancellationRequested)
                                .thenApply(
                                        result -> {
                                            if (result == ZLinkLocationWriteStatus.STORED)
                                                authority.removeCapacityMetrics(key);
                                            return result;
                                        }));
    }

    @Override
    public CompletionStage<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> listMeshNodes(
            String meshName, ZLinkPageRequest page) {
        return listMeshNodes(meshName, page, () -> false);
    }

    @Override
    public CompletionStage<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> listMeshNodes(
            String meshName, ZLinkPageRequest page, ZLinkStoreCancellation.Admission cancellation) {
        return observeStore(
                LocationOperation.READ,
                () ->
                        descriptors
                                .listMeshNodes(meshName, page, cancellation)
                                .thenCompose(
                                        stored -> {
                                            var projected =
                                                    stored.items().stream()
                                                            .map(
                                                                    descriptor ->
                                                                            authority
                                                                                    .projectCapacity(
                                                                                            descriptor,
                                                                                            cancellation))
                                                            .map(
                                                                    CompletionStage
                                                                            ::toCompletableFuture)
                                                            .toList();
                                            return CompletableFuture.allOf(
                                                            projected.toArray(
                                                                    CompletableFuture[]::new))
                                                    .thenApply(
                                                            ignored ->
                                                                    new ZLinkLocationPage<>(
                                                                            projected.stream()
                                                                                    .map(
                                                                                            CompletableFuture
                                                                                                    ::join)
                                                                                    .toList(),
                                                                            stored
                                                                                    .continuationToken()));
                                        }));
    }

    @Override
    public CompletionStage<Void> refreshCapacityMetrics(ZLinkMeshNodeDescriptorKey local) {
        CompletionStage<Void> read;
        try {
            read = authority.refreshCapacityMetrics(local);
        } catch (RuntimeException failure) {
            if (!recordStoreFailure(LocationOperation.READ, failure)) throw failure;
            return CompletableFuture.completedFuture(null);
        }
        return read.handle(
                (ignored, failure) -> {
                    if (failure != null && !recordStoreFailure(LocationOperation.READ, failure))
                        throw new CompletionException(failure);
                    return null;
                });
    }

    @Override
    public CompletionStage<ZLinkLocationWriteResult> updateClientServer(
            ZLinkClientServerServerDescriptor descriptor, ZLinkLocationWriteIntent intent) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () -> descriptors.updateClientServer(descriptor, intent));
    }

    @Override
    public CompletionStage<ZLinkLocationWriteStatus> removeClientServer(
            ZLinkClientServerServerDescriptorKey key, ZLinkLocationOwnerToken owner) {
        return observeStore(
                LocationOperation.RELEASE, () -> descriptors.removeClientServer(key, owner));
    }

    @Override
    public CompletionStage<ZLinkLocationPage<ZLinkClientServerServerDescriptor>> listClientServers(
            String channelName, ZLinkPageRequest page) {
        return observeStore(
                LocationOperation.READ, () -> descriptors.listClientServers(channelName, page));
    }

    @Override
    public CompletionStage<ZLinkLocationWriteResult> updateFanoutPublisher(
            ZLinkFanoutPublisherDescriptor descriptor, ZLinkLocationWriteIntent intent) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () -> descriptors.updateFanoutPublisher(descriptor, intent));
    }

    @Override
    public CompletionStage<ZLinkLocationWriteStatus> removeFanoutPublisher(
            ZLinkFanoutPublisherDescriptorKey key, ZLinkLocationOwnerToken owner) {
        return observeStore(
                LocationOperation.RELEASE, () -> descriptors.removeFanoutPublisher(key, owner));
    }

    @Override
    public CompletionStage<ZLinkLocationPage<ZLinkFanoutPublisherDescriptor>> listFanoutPublishers(
            String channelName, ZLinkPageRequest page) {
        return observeStore(
                LocationOperation.READ, () -> descriptors.listFanoutPublishers(channelName, page));
    }

    @Override
    public CompletionStage<ZLinkOwnerLeaseClaimResult> claimOwnerLease(
            String ownerId, Duration leaseTtl) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () -> owners.claim(ownerId, leaseTtl).thenApply(this::holdClaimed));
    }

    @Override
    public CompletionStage<ZLinkOwnerLeaseClaimResult> claimOwnerLease(
            String ownerId,
            Duration leaseTtl,
            ZLinkStoreId storeId,
            Function<Set<String>, CompletionStage<Set<String>>> discard) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () ->
                        owners.claim(ownerId, leaseTtl, storeId, discard)
                                .thenApply(this::holdClaimed));
    }

    @Override
    public CompletionStage<ZLinkOwnerLeaseReadResult> confirmOwnerLease(
            String ownerId, Function<Set<String>, CompletionStage<Set<String>>> discard) {
        return observeStore(
                LocationOperation.READ,
                () ->
                        owners.confirm(ownerId, discard)
                                .thenApply(
                                        result -> {
                                            if (!observation.isObserved()
                                                    && result instanceof ZLinkOwnerLeaseFound found)
                                                writer.hold(found.token());
                                            return result;
                                        }));
    }

    private ZLinkOwnerLeaseClaimResult holdClaimed(ZLinkOwnerLeaseClaimResult result) {
        if (!observation.isObserved() && result instanceof ZLinkOwnerLeaseClaimed claimed)
            writer.hold(claimed.token());
        return result;
    }

    @Override
    public CompletionStage<ZLinkOwnerLeaseReadResult> readOwnerLease(String ownerId) {
        return observeStore(LocationOperation.READ, () -> owners.read(ownerId));
    }

    @Override
    public CompletionStage<ZLinkOwnerLeaseReadResult> readOwnerLease(
            String ownerId, ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.READ,
                () -> owners.read(ownerId, ZLinkProviderAuthorityRepository.adapt(cancellation)));
    }

    @Override
    public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
            ZLinkLocationOwnerToken token, Duration leaseTtl) {
        return observeStore(LocationOperation.LEASE_RENEW, () -> owners.renew(token, leaseTtl));
    }

    @Override
    public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
            ZLinkLocationOwnerToken token,
            Duration leaseTtl,
            Function<Set<String>, CompletionStage<Set<String>>> discard) {
        return observeStore(
                LocationOperation.LEASE_RENEW, () -> owners.renew(token, leaseTtl, discard));
    }

    @Override
    public CompletionStage<Boolean> cleanupIsolation(
            String key, ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.RELEASE, () -> authority.cleanupIsolation(key, cancellation));
    }

    @Override
    public CompletionStage<ZLinkOwnerLeaseReleaseResult> releaseOwnerLease(
            ZLinkLocationOwnerToken token) {
        return releaseOwnerLease(token, () -> false);
    }

    @Override
    public CompletionStage<ZLinkOwnerLeaseReleaseResult> releaseOwnerLease(
            ZLinkLocationOwnerToken token, ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.RELEASE,
                () -> owners.release(token, cancellation::isCancellationRequested));
    }

    @Override
    public CompletionStage<ZLinkAuthorityReadResult> read(
            String key, ZLinkStoreCancellation cancellation) {
        return observeStore(LocationOperation.READ, () -> authority().read(key, cancellation));
    }

    @Override
    public CompletionStage<ZLinkAuthorityWriteResult> compareExchange(
            String key,
            ZLinkAuthorityExpectation expectation,
            ZLinkAuthorityMutation mutation,
            ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () -> authority().compareExchange(key, expectation, mutation, cancellation));
    }

    @Override
    public CompletionStage<Boolean> cleanupDiscarded(
            String key,
            ZLinkAuthoritySnapshot discarded,
            ZLinkLocationOwnerToken currentOwner,
            ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () -> authority.cleanupDiscarded(key, discarded, currentOwner, cancellation));
    }

    @Override
    public CompletionStage<ZLinkAuthorityScanResult> list(
            String prefix,
            Optional<ZLinkAuthorityScanCursor> cursor,
            int limit,
            ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.READ,
                () -> authority().list(prefix, cursor, limit, cancellation));
    }

    @Override
    public CompletionStage<Boolean> releaseEndedReservation(
            String key, String expectedStoreVersion, ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.RELEASE,
                () ->
                        authority()
                                .releaseEndedReservation(
                                        key,
                                        expectedStoreVersion,
                                        cancellation == null
                                                ? null
                                                : cancellation::isCancellationRequested));
    }

    @Override
    public CompletionStage<ZLinkObjectReserveResult> reserve(
            ZLinkObjectReservationRequest request, ZLinkStoreCancellation cancellation) {
        return reserve(request, cancellation, () -> false);
    }

    @Override
    public CompletionStage<ZLinkObjectReserveResult> reserve(
            ZLinkObjectReservationRequest request,
            ZLinkStoreCancellation cancellation,
            java.util.function.BooleanSupplier stopRetry) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () ->
                        authority()
                                .reserve(
                                        request,
                                        cancellation,
                                        java.util.UUID.randomUUID().toString(),
                                        stopRetry));
    }

    @Override
    public CompletionStage<ZLinkObjectReserveResult> reserve(
            ZLinkObjectReservationRequest request,
            ZLinkStoreCancellation cancellation,
            String reservationId) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () -> authority().reserve(request, cancellation, reservationId));
    }

    @Override
    public CompletionStage<ZLinkObjectReserveResult> reserve(
            ZLinkObjectReservationRequest request,
            ZLinkStoreCancellation cancellation,
            String reservationId,
            java.util.function.BooleanSupplier stopRetry) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () -> authority().reserve(request, cancellation, reservationId, stopRetry));
    }

    @Override
    public CompletionStage<ZLinkObjectCommitResult> commit(
            ZLinkObjectReservation reservation,
            byte[] readyPayload,
            ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () -> authority.commit(reservation, readyPayload, null, cancellation));
    }

    @Override
    public CompletionStage<ZLinkObjectCommitResult> commit(
            ZLinkObjectReservation reservation,
            byte[] readyPayload,
            ZLinkCreationOperationTerminal terminal,
            ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () -> authority.commit(reservation, readyPayload, terminal, cancellation));
    }

    @Override
    public CompletionStage<ZLinkObjectCommitResult> commit(
            ZLinkObjectReservation reservation, byte[] readyPayload, long deadlineUnixMs) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () -> authority.commit(reservation, readyPayload, deadlineUnixMs));
    }

    @Override
    public CompletionStage<ZLinkObjectCommitResult> commit(
            ZLinkObjectReservation reservation,
            byte[] readyPayload,
            ZLinkCreationOperationTerminal terminal,
            long deadlineUnixMs) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () -> authority.commit(reservation, readyPayload, terminal, deadlineUnixMs));
    }

    @Override
    public CompletionStage<ZLinkObjectRejectResult> reject(
            ZLinkObjectReservation reservation,
            ZLinkCreationOperationTerminal terminal,
            ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () -> authority.reject(reservation, terminal, cancellation));
    }

    @Override
    public CompletionStage<ZLinkObjectAbortResult> abort(
            ZLinkObjectReservation reservation, ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () -> authority.abort(reservation, cancellation));
    }

    @Override
    public CompletionStage<ZLinkObjectAbortResult> abort(
            ZLinkObjectReservation reservation,
            ZLinkCreationOperationTerminal terminal,
            ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () -> authority.abort(reservation, terminal, cancellation));
    }

    @Override
    public CompletionStage<ZLinkCreationTerminalReadResult> readCreationTerminal(
            ZLinkCreationOperationIdentity operation, ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.READ,
                () -> authority.readCreationTerminal(operation, cancellation));
    }

    @Override
    public CompletionStage<ZLinkAggregatePrepareResult> prepareAggregate(
            ZLinkAggregatePrepareRequest request, ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () -> authority.prepareAggregate(request, cancellation));
    }

    @Override
    public CompletionStage<ZLinkAggregateCommitResult> commitAggregate(
            ZLinkAggregateFence fence,
            List<ZLinkRelocationReplyRow> acceptedReplies,
            ZLinkStoreCancellation cancellation,
            String representativeKey,
            long targetAttemptGeneration,
            String representativeStoreVersion) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () ->
                        authority.commitAggregate(
                                fence,
                                acceptedReplies,
                                cancellation,
                                representativeKey,
                                targetAttemptGeneration,
                                representativeStoreVersion,
                                false));
    }

    @Override
    public CompletionStage<ZLinkRelocationReplyRow> updateRelocationReply(
            ZLinkRelocationReplyRow update, ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () -> authority.updateRelocationReply(update, cancellation));
    }

    @Override
    public CompletionStage<Optional<ZLinkRelocationReplyRow>> readRelocationReply(
            UUID relocationId,
            ZLinkRelocationReplyRow.Source source,
            String operationId,
            ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.READ,
                () ->
                        authority.readRelocationReply(
                                relocationId, source, operationId, cancellation));
    }

    @Override
    public CompletionStage<List<ZLinkRelocationReplyRow.Stored>> readActiveRelocationReplies(
            UUID relocationId, ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.READ,
                () -> authority.readActiveRelocationReplies(relocationId, cancellation));
    }

    @Override
    public CompletionStage<ZLinkAggregateAbortResult> abortAggregate(
            ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.COMPARE_EXCHANGE,
                () -> authority.abortAggregate(fence, cancellation));
    }

    @Override
    public CompletionStage<byte[]> sealAggregateInventory(
            ZLinkAggregateFence fence,
            List<ZLinkAggregateParticipant> participants,
            ZLinkStoreCancellation cancellation) {
        return authority.sealAggregateInventory(fence, participants, cancellation);
    }

    @Override
    public CompletionStage<List<ZLinkAggregateInventoryStore.StoredParticipant>>
            readAggregateInventory(
                    ZLinkAggregateFence fence, byte[] digest, ZLinkStoreCancellation cancellation) {
        return authority.readAggregateInventory(fence, digest, cancellation);
    }

    @Override
    public CompletionStage<Void> deleteAggregateInventory(
            ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
        return authority.deleteAggregateInventory(fence, cancellation);
    }

    @Override
    public CompletionStage<Optional<ZLinkAggregateProgressSnapshot>> readAggregateProgress(
            ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.READ, () -> authority.readAggregateProgress(fence, cancellation));
    }

    @Override
    public CompletionStage<Boolean> removeCommittedRemainder(
            ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.RELEASE,
                () -> authority.removeCommittedRemainder(fence, cancellation));
    }

    @Override
    public CompletionStage<Boolean> removeAggregateProgress(
            ZLinkAggregateFence fence,
            String expectedStoreVersion,
            ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.RELEASE,
                () -> authority.removeAggregateProgress(fence, expectedStoreVersion, cancellation));
    }

    @Override
    public CompletionStage<Long> removeAllByOwner(ZLinkLocationOwnerToken owner) {
        return removeAllByOwner(owner, () -> false);
    }

    @Override
    public CompletionStage<Long> removeAllByOwner(
            ZLinkLocationOwnerToken owner, ZLinkStoreCancellation cancellation) {
        return observeStore(
                LocationOperation.RELEASE,
                () -> authority.removeAllByOwner(owner, cancellation::isCancellationRequested));
    }

    @Override
    public CompletionStage<OptionalLong> getMeshNodeChangeStamp(String meshName) {
        return CompletableFuture.completedFuture(OptionalLong.empty());
    }

    public ZLinkLocationStore provider() {
        return provider.delegate();
    }

    private static <T> CompletionStage<T> observeStore(
            LocationOperation operation, java.util.function.Supplier<CompletionStage<T>> call) {
        CompletionStage<T> result;
        try {
            result = call.get();
        } catch (RuntimeException failure) {
            recordStoreFailure(operation, failure);
            throw failure;
        }
        return result.whenComplete(
                (ignored, failure) -> {
                    if (failure != null) recordStoreFailure(operation, failure);
                });
    }

    private static boolean recordStoreFailure(LocationOperation operation, Throwable failure) {
        while (!(failure instanceof ZLinkLocationStoreFailure)
                && (failure instanceof CompletionException
                        || failure instanceof ExecutionException
                        || failure instanceof ZLinkFrameworkException framework
                                && framework.kind() == ZLinkFrameworkErrorKind.UNAVAILABLE)
                && failure.getCause() != null) failure = failure.getCause();
        if (failure instanceof ZLinkLocationStoreFailure) {
            operation.failure();
            return true;
        }
        return false;
    }

    private ZLinkProviderAuthorityRepository authority() {
        return authority;
    }

    /** Checks SPI call admission and classifies provider failures before record decoding. */
    private record ProviderBoundary(
            ZLinkLocationStore delegate,
            ZLinkStoreLifetime lifetime,
            ZLinkStoreObservation observation)
            implements ZLinkLocationStore {
        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            var target = delegate;
            return submit(
                    signal -> target.read(key, signal), cancellation, false, observation.read(key));
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            var target = delegate;
            return submit(
                    signal -> target.write(request, signal),
                    cancellation,
                    true,
                    observation.write(request));
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            var target = delegate;
            return submit(
                    signal -> target.scan(request, signal),
                    cancellation,
                    false,
                    observation.scan(request));
        }

        private <T> CompletionStage<T> submit(
                java.util.function.Function<
                                systems.zlink.framework.locationprovider.ZLinkStoreCancellation,
                                CompletionStage<T>>
                        operation,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation,
                boolean write,
                Consumer<T> observed) {
            if ((write || cancellation instanceof ZLinkStoreCancellation.Admission)
                    && cancellation.isCancellationRequested()) {
                return CompletableFuture.failedFuture(
                        new CancellationException("Location Store operation cancelled"));
            }
            try {
                return lifetime.submit(cancellation, operation)
                        .handle(
                                (value, error) -> {
                                    if (error != null) throw failure(error, cancellation);
                                    observed.accept(value);
                                    return value;
                                });
            } catch (RuntimeException error) {
                throw failure(error, cancellation);
            }
        }

        private static RuntimeException failure(
                Throwable error,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            while ((error instanceof CompletionException || error instanceof ExecutionException)
                    && error.getCause() != null) error = error.getCause();
            if ((error instanceof ZLinkFrameworkException typed
                            && typed.kind() != ZLinkFrameworkErrorKind.UNAVAILABLE)
                    || error instanceof IllegalArgumentException
                    || error instanceof ZLinkStoreLifetime.Handoff
                    || (cancellation != null && cancellation.isCancellationRequested())) {
                return error instanceof RuntimeException runtime
                        ? runtime
                        : new CompletionException(error);
            }
            if (error instanceof Error fatal) throw fatal;
            return new ZLinkLocationStoreFailureException(error);
        }
    }
}
