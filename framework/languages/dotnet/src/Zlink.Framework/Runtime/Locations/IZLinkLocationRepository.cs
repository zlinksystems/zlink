using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.Contracts.Locations;

/// <summary>
/// Provides every descriptor, owner lease, and object authority operation in
/// one transaction domain. A provider implements one complete location store;
/// callers do not assemble partial capabilities. This is a provider SPI;
/// application code uses the framework object and operational query APIs.
/// </summary>
internal interface IZLinkLocationRepository
{
    async ValueTask<(bool Ready, ZLinkAuthoritySnapshot? Row)> NormalizeParticipantAsync(
        ZLinkAuthorityKey key,
        ZLinkAggregateFence fence,
        ZLinkAuthoritySnapshot published,
        Func<bool> active,
        CancellationToken cancellationToken,
        bool markersOnly = false
    )
    {
        if (markersOnly)
            return (true, null);
        var read = await ReadAuthorityAsync(key, cancellationToken).ConfigureAwait(false);
        return (true, (read as ZLinkAuthorityReadResult.Found)?.Snapshot);
    }

    ValueTask CleanupCommittedInventoryAsync(
        ZLinkAggregateFence fence,
        CancellationToken cancellationToken
    ) => ValueTask.CompletedTask;

    // Await successful observations before exposing the operation result.
    Func<ZLinkAuthorityKey, string?, ValueTask>? AuthorityObservedAsync { get; set; }

    // Await explicit invalidations (such as DataLost isolation) before exposing the result.
    Func<ZLinkAuthorityKey, ValueTask>? AuthorityInvalidatedAsync { get; set; }

    // Joins the Store this process will claim in and prepares its storage format.
    ValueTask<ZLinkStorePreparationResult> PrepareStoreAsync(CancellationToken cancellationToken);

    // Drops every value read from the joined Store. When expectedMembership is provided, only
    // clears that joined membership so a late replacement notice cannot drop a newer Store.
    void ForgetStore(ZLinkStoreMembership? expectedMembership = null) { }

    // Connects Store time responses and Store replacement notices on one boundary.
    void BindStoreObserver(
        Action<ZLinkStoreId, DateTimeOffset> storeAnswered,
        Action<ZLinkStoreMembership> storeChanged
    ) { }

    // Result of the most recent completed Store call (Location runtime §5).
    bool IsStoreReachable => true;

    // Called when a Store request hits its timeout deadline (distinguished from caller stop).
    void RecordStoreUnreachable() { }

    ValueTask<ZLinkLocationWriteResult> UpdateMeshNodeAsync(
        ZLinkMeshNodeDescriptor descriptor,
        ZLinkLocationWriteIntent intent,
        CancellationToken cancellationToken = default
    );

    ValueTask<ZLinkLocationWriteStatus> RemoveMeshNodeAsync(
        ZLinkMeshNodeDescriptorKey key,
        ZLinkLocationOwnerToken owner,
        CancellationToken cancellationToken = default
    );

    ValueTask<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> ListMeshNodesAsync(
        string meshName,
        ZLinkPageRequest page,
        CancellationToken cancellationToken = default
    );

    // Namespace-wide MeshNode descriptor scan without capacity reads (Location runtime §5.1).
    ValueTask<IReadOnlyList<ZLinkMeshNodeDescriptor>> ListAllMeshNodeDescriptorsAsync(
        CancellationToken cancellationToken = default
    ) => throw new NotSupportedException("Listing all MeshNode descriptors is not supported.");

    ValueTask<ZLinkLocationWriteResult> UpdateClientServerAsync(
        ZLinkClientServerServerDescriptor descriptor,
        ZLinkLocationWriteIntent intent,
        CancellationToken cancellationToken = default
    );

    ValueTask<ZLinkLocationWriteStatus> RemoveClientServerAsync(
        ZLinkClientServerServerDescriptorKey key,
        ZLinkLocationOwnerToken owner,
        CancellationToken cancellationToken = default
    );

    ValueTask<ZLinkLocationPage<ZLinkClientServerServerDescriptor>> ListClientServersAsync(
        string channelName,
        ZLinkPageRequest page,
        CancellationToken cancellationToken = default
    );

    ValueTask<ZLinkLocationWriteResult> UpdateFanoutPublisherAsync(
        ZLinkFanoutPublisherDescriptor descriptor,
        ZLinkLocationWriteIntent intent,
        CancellationToken cancellationToken = default
    );

    ValueTask<ZLinkLocationWriteStatus> RemoveFanoutPublisherAsync(
        ZLinkFanoutPublisherDescriptorKey key,
        ZLinkLocationOwnerToken owner,
        CancellationToken cancellationToken = default
    );

    ValueTask<ZLinkLocationPage<ZLinkFanoutPublisherDescriptor>> ListFanoutPublishersAsync(
        string channelName,
        ZLinkPageRequest page,
        CancellationToken cancellationToken = default
    );

    ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
        string ownerId,
        TimeSpan leaseTtl,
        CancellationToken cancellationToken = default
    );

    ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
        string ownerId,
        TimeSpan leaseTtl,
        ZLinkStoreMembership? expectedMembership,
        CancellationToken cancellationToken = default
    ) => ClaimOwnerLeaseAsync(ownerId, leaseTtl, cancellationToken);

    ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
        string ownerId,
        CancellationToken cancellationToken = default
    );

    ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
        ZLinkLocationOwnerToken token,
        TimeSpan leaseTtl,
        CancellationToken cancellationToken = default
    );

    ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
        ZLinkLocationOwnerToken token,
        CancellationToken cancellationToken = default
    );

    ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
        ZLinkAuthorityKey key,
        CancellationToken cancellationToken = default
    );

    async ValueTask<ZLinkAuthorityReadResult> ReadTypedAuthorityAsync(
        ZLinkAuthorityKey key,
        CancellationToken cancellationToken = default
    )
    {
        var result = await ReadAuthorityAsync(key, cancellationToken).ConfigureAwait(false);
        if (
            result is ZLinkAuthorityReadResult.Found { Snapshot: var snapshot }
            && snapshot.Allocation.State == ZLinkPlacementAllocationState.Active
            && !ZLinkLocationStoreFailure.CanReadTypedAuthorityPayload(
                snapshot.Payload.Span,
                snapshot.Allocation.ObjectKind
            )
        )
            throw ZLinkLocationStoreFailure.UnreadableAuthority(
                key,
                new ZLinkStoreKey(key.Value),
                new InvalidDataException("The authority payload is invalid.")
            );
        return result;
    }

    ValueTask<bool> CleanupDiscardedAuthorityAsync(
        ZLinkAuthorityKey key,
        ZLinkAuthoritySnapshot discarded,
        ZLinkLocationOwnerToken owner,
        CancellationToken cancellationToken = default
    ) => throw new NotSupportedException("Discarded authority cleanup is not supported.");

    ValueTask<ZLinkAuthorityCompareExchangeResult> CompareExchangeAuthorityAsync(
        ZLinkAuthorityKey key,
        string expectedStoreVersion,
        ZLinkAuthorityMutation mutation,
        CancellationToken cancellationToken = default
    );

    ValueTask<ZLinkAuthorityScanResult> ListAuthoritiesAsync(
        string prefix,
        ZLinkAuthorityScanCursor? cursor,
        int limit,
        CancellationToken cancellationToken = default
    );

    ValueTask<ZLinkObjectReserveResult> ReserveAsync(
        ZLinkObjectReservationRequest request,
        CancellationToken cancellationToken = default
    );

    ValueTask<bool> ReleaseEndedReservationAsync(
        ZLinkAuthorityKey key,
        string expectedStoreVersion,
        bool forCreation = false,
        CancellationToken cancellationToken = default
    ) =>
        throw new NotSupportedException(
            forCreation
                ? "Creation authority recovery is not supported."
                : "Reservation lifecycle recovery is not supported."
        );

    ValueTask<ZLinkObjectCommitResult> CommitAsync(
        ZLinkObjectReservation reservation,
        ReadOnlyMemory<byte> readyPayload,
        CancellationToken cancellationToken = default
    );

    ValueTask<ZLinkObjectCommitResult> CommitAsync(
        ZLinkObjectReservation reservation,
        ReadOnlyMemory<byte> readyPayload,
        DateTimeOffset operationDeadline,
        CancellationToken cancellationToken = default
    ) => CommitAsync(reservation, readyPayload, cancellationToken);

    ValueTask<ZLinkObjectCreationCompleteResult> CompleteCreationAsync(
        ZLinkObjectReservation reservation,
        ZLinkObjectCreationCompletion completion,
        CancellationToken cancellationToken = default
    );

    ValueTask<ZLinkCreationTerminalReadResult> ReadCreationTerminalAsync(
        ZLinkCreationOperationId operation,
        CancellationToken cancellationToken = default
    );

    ValueTask<ZLinkObjectAbortResult> AbortAsync(
        ZLinkObjectReservation reservation,
        CancellationToken cancellationToken = default
    );

    ValueTask<string> SealAggregateInventoryAsync(
        ZLinkAggregateFence fence,
        IReadOnlyList<ZLinkAggregateParticipant> participants,
        CancellationToken cancellationToken
    ) => throw new NotSupportedException("This repository does not support relocation inventory.");

    ValueTask<IReadOnlyList<ZLinkAggregateInventory.Participant>> ReadAggregateInventoryAsync(
        ZLinkAggregateFence fence,
        string digest,
        CancellationToken cancellationToken
    ) => throw new NotSupportedException("This repository does not support relocation inventory.");

    ValueTask DiscardUnclaimedAggregateInventoryAsync(
        ZLinkAggregateFence fence,
        CancellationToken cancellationToken
    ) => throw new NotSupportedException("This repository does not support relocation inventory.");

    ValueTask<ZLinkAggregatePrepareResult> PrepareAggregateAsync(
        ZLinkAggregatePrepareRequest request,
        CancellationToken cancellationToken = default
    );

    ValueTask<bool> ReplacePreparedAggregateAttemptAsync(
        ZLinkAggregateFence fence,
        ZLinkAuthorityKey representative,
        string expectedStoreVersion,
        ZLinkAuthorityRelocation relocation,
        CancellationToken cancellationToken
    ) => ValueTask.FromResult(false);

    ValueTask<ZLinkAggregateCommitResult> CommitAggregateAsync(
        ZLinkAggregateFence fence,
        CancellationToken cancellationToken = default
    );

    ValueTask<ZLinkAggregateCommitResult> CommitAggregateAsync(
        ZLinkAggregateFence fence,
        IReadOnlyList<ZLinkRelocationCompletionEntry> acceptedReplies,
        CancellationToken cancellationToken,
        ZLinkAggregateCommitAttempt? attempt = null
    ) =>
        acceptedReplies.Count == 0
            ? CommitAggregateAsync(fence, cancellationToken)
            : throw new NotSupportedException(
                "This repository does not support relocation reply rows."
            );

    ValueTask<ZLinkRelocationReplyRow?> UpdateRelocationReplyAsync(
        ZLinkRelocationReplyRow identity,
        ZLinkRelocationReplyRow next,
        CancellationToken cancellationToken
    ) => throw new NotSupportedException("This repository does not support relocation reply rows.");

    ValueTask<ZLinkAggregateAbortResult> AbortAggregateAsync(
        ZLinkAggregateFence fence,
        CancellationToken cancellationToken = default
    );

    /// <summary>
    /// Removes ephemeral descriptors owned by the exact host lease token.
    /// Durable object authority and reservations remain until an explicit
    /// versioned authority operation removes or completes them.
    /// </summary>
    ValueTask<long> RemoveAllByOwnerAsync(
        ZLinkLocationOwnerToken owner,
        CancellationToken cancellationToken = default
    );

    /// <summary>
    /// Returns an optional counter that changes whenever a MeshNode descriptor
    /// in the named mesh changes. Providers that do not maintain this counter
    /// return null; polling remains the correctness path.
    /// </summary>
    ValueTask<ulong?> GetMeshNodeChangeStampAsync(
        string meshName,
        CancellationToken cancellationToken = default
    ) => ValueTask.FromResult<ulong?>(null);
}
