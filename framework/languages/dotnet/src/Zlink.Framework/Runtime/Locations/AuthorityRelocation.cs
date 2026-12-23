using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization;
using Zlink.Framework.Internal;
using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.Contracts.Locations;

internal readonly record struct ZLinkAuthorityKey(string Value);

[JsonConverter(typeof(ZLinkCamelCaseEnumJsonConverter<ZLinkPlacementAllocationState>))]
internal enum ZLinkPlacementAllocationState
{
    Reserved = 1,
    Active = 2,
}

// Field names/types per 21-location-runtime.md#2.4's authority table:
// descriptorLifecycleGeneration is a decimal string (64-bit value), and
// the wire property is "capacity" (matches ZLinkCapacityVector's own
// camelCase Actors/Spots/SpotType -> actors/spots/spotType already).
internal sealed record ZLinkPlacementAllocation(
    ZLinkPlacementAllocationState State,
    ZLinkPlacementObjectKind ObjectKind,
    string StableType,
    ZLinkMeshNodeDescriptorKey Descriptor,
    [property: JsonPropertyName("descriptorLifecycleGeneration")]
    [property: JsonConverter(typeof(ZLinkJsonSerializerOptions.FrameworkUnsigned64JsonConverter))]
        ulong DescriptorLifecycleGeneration,
    [property: JsonPropertyName("capacity")] ZLinkCapacityVector Capacity
);

// requestSha256 is lowercase hex on the wire (21-location-runtime.md#2.4's
// pendingCreation table), not System.Text.Json's byte[]/ReadOnlyMemory<byte>
// default of base64.
internal sealed record ZLinkReservedObjectCreation(
    string ReservationId,
    string RequestContentReference,
    [property: JsonConverter(typeof(ZLinkHexBytesJsonConverter))]
        ReadOnlyMemory<byte> RequestSha256,
    int RequestEncodedSize
)
{
    internal const string RecordReference = "record-v1";

    // Single owner of "does this creation keep a creation request record" (Location runtime
    // section 7): Actor and User Spot reserve a record-v1 record; Instance Spot keeps its
    // Relocation Store reference and has no record to write, read or delete.
    internal static bool KindKeepsRecord(ZLinkPlacementObjectKind kind) =>
        kind != ZLinkPlacementObjectKind.InstanceSpot;

    private bool HasRecord =>
        string.Equals(RequestContentReference, RecordReference, StringComparison.Ordinal);

    // Reads the creation request record and verifies its length and SHA-256 against this
    // reservation. Null means the record is missing or corrupt; the caller records that as a
    // Failed terminal, never as Corrupt.
    internal async ValueTask<ReadOnlyMemory<byte>?> ReadRecordAsync(
        IZLinkLocationRepository repository,
        CancellationToken cancellationToken
    )
    {
        if (!HasRecord)
            return null;
        var content = await repository
            .ReadCreationRequestAsync(ReservationId, cancellationToken)
            .ConfigureAwait(false);
        if (content is not { } bytes || !MatchesRequest(bytes))
            return null;
        return bytes;
    }

    internal bool MatchesRequest(ReadOnlyMemory<byte> bytes) =>
        bytes.Length == RequestEncodedSize
        && CryptographicOperations.FixedTimeEquals(SHA256.HashData(bytes.Span), RequestSha256.Span);
}

internal sealed class ZLinkHexBytesJsonConverter : JsonConverter<ReadOnlyMemory<byte>>
{
    public override ReadOnlyMemory<byte> Read(
        ref Utf8JsonReader reader,
        Type typeToConvert,
        JsonSerializerOptions options
    ) =>
        reader.GetString() is { } hex && hex.Length > 0
            ? Convert.FromHexString(hex)
            : ReadOnlyMemory<byte>.Empty;

    public override void Write(
        Utf8JsonWriter writer,
        ReadOnlyMemory<byte> value,
        JsonSerializerOptions options
    ) => writer.WriteStringValue(Convert.ToHexString(value.Span).ToLowerInvariant());
}

internal sealed record ZLinkAuthoritySnapshot(
    string StoreVersion,
    ReadOnlyMemory<byte> Payload,
    ulong ObjectGeneration,
    ulong AuthorityOwnerGeneration,
    string OwnerId,
    long OwnerLeaseGeneration,
    ZLinkPlacementAllocation Allocation,
    ZLinkReservedObjectCreation? ReservedCreation,
    DateTimeOffset StoreNow
)
{
    internal Zlink.Framework.Runtime.Locations.ZLinkAuthorityRelocation? Relocation { get; init; }

    /// <summary>
    /// The record belongs to an aggregate that is still preparing or prepared (location runtime
    /// §3.4). An aborted aggregate leaves its relocation phase on member records, so that phase
    /// alone does not tell whether the aggregate is still open.
    /// </summary>
    internal bool HasOpenAggregate { get; init; }

    internal bool HasSameOwnership(ZLinkAuthoritySnapshot other) =>
        ObjectGeneration == other.ObjectGeneration
        && AuthorityOwnerGeneration == other.AuthorityOwnerGeneration
        && string.Equals(OwnerId, other.OwnerId, StringComparison.Ordinal);
}

internal abstract record ZLinkAuthorityReadResult
{
    private protected ZLinkAuthorityReadResult() { }

    public sealed record Missing(DateTimeOffset StoreNow) : ZLinkAuthorityReadResult;

    public sealed record Found(ZLinkAuthoritySnapshot Snapshot) : ZLinkAuthorityReadResult;
}

internal sealed record ZLinkAuthorityEntry(ZLinkAuthorityKey Key, ZLinkAuthoritySnapshot Snapshot);

internal readonly record struct ZLinkAuthorityScanCursor
{
    public ZLinkAuthorityScanCursor(string encoded)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(encoded);
        var size = System.Text.Encoding.UTF8.GetByteCount(encoded);
        if (size is < 1 or > ZLinkLocationStoreLimits.MaximumCursorBytes)
            throw new ArgumentOutOfRangeException(
                nameof(encoded),
                $"Authority scan cursors must be non-empty UTF-8 values of at most {ZLinkLocationStoreLimits.MaximumCursorBytes} bytes."
            );
        Encoded = encoded;
    }

    public string Encoded { get; }
}

internal sealed record ZLinkAuthorityPage(
    IReadOnlyList<ZLinkAuthorityEntry> Items,
    ZLinkAuthorityScanCursor? NextCursor
);

internal abstract record ZLinkAuthorityScanResult
{
    private protected ZLinkAuthorityScanResult() { }

    public sealed record Page(ZLinkAuthorityPage Value) : ZLinkAuthorityScanResult;

    public sealed record ScanExpired : ZLinkAuthorityScanResult;
}

internal abstract record ZLinkAuthorityMutation
{
    private protected ZLinkAuthorityMutation() { }

    internal Zlink.Framework.Runtime.Locations.ZLinkAuthorityRelocation? Relocation { get; init; }
    internal bool ClearRelocation { get; init; }

    internal bool MatchesRelocationToRemove(ZLinkAuthoritySnapshot current) =>
        !ClearRelocation
        || Relocation is null
        || Relocation.RelocationId == current.Relocation?.RelocationId;

    internal Zlink.Framework.Runtime.Locations.ZLinkAuthorityRelocation? ApplyRelocation(
        ZLinkAuthoritySnapshot current
    ) => ClearRelocation ? null : Relocation ?? current.Relocation;

    public sealed record Put(
        ReadOnlyMemory<byte> Payload,
        ZLinkAuthorityGenerationTransition GenerationTransition,
        ZLinkLocationOwnerToken? TargetOwner,
        ZLinkPlacementAllocation? TargetAllocation,
        ulong TargetAuthorityOwnerGeneration = 0
    ) : ZLinkAuthorityMutation
    {
        internal IReadOnlyList<ZLinkRelocationCompletionEntry> AcceptedReplies { get; init; } = [];
    }

    /// <summary>
    /// Updates payload and relocation progress after matching the exact store
    /// version and owner token. The current owner lease need not still be live.
    /// </summary>
    public sealed record Restore(
        ReadOnlyMemory<byte> Payload,
        ZLinkLocationOwnerToken ExpectedOwner
    ) : ZLinkAuthorityMutation;

    internal static void Validate(ZLinkAuthorityMutation mutation)
    {
        if (mutation is not Put put)
            return;
        var preserve = put.GenerationTransition == ZLinkAuthorityGenerationTransition.Preserve;
        var reincarnate =
            put.GenerationTransition == ZLinkAuthorityGenerationTransition.Reincarnate;
        var newOwner = put.GenerationTransition == ZLinkAuthorityGenerationTransition.NewOwner;
        if (
            !preserve && !reincarnate && !newOwner
            || (preserve || reincarnate)
                && (put.TargetAllocation is not null || put.TargetAuthorityOwnerGeneration != 0)
            || reincarnate && put.TargetOwner is not null
            || newOwner
                && (
                    put.TargetOwner is null
                    || put.TargetAllocation
                        is not {
                            State: ZLinkPlacementAllocationState.Active,
                            DescriptorLifecycleGeneration: > 0
                        }
                )
            || put.TargetOwner is { } owner
                && (string.IsNullOrWhiteSpace(owner.OwnerId) || owner.LeaseGeneration <= 0)
        )
            throw new ArgumentException(
                "The authority mutation is inconsistent.",
                nameof(mutation)
            );
    }

    internal static bool MatchesPreservedOwner(ZLinkAuthoritySnapshot current, Put put) =>
        put.GenerationTransition != ZLinkAuthorityGenerationTransition.Preserve
        || put.TargetOwner is not { } target
        || target.OwnerId == current.OwnerId
            && target.LeaseGeneration > current.OwnerLeaseGeneration;

    internal static bool MatchesPreservedDescriptor(
        ZLinkAuthoritySnapshot current,
        ZLinkMeshNodeDescriptor descriptor
    ) =>
        descriptor.MeshName == current.Allocation.Descriptor.MeshName
        && descriptor.Rid == current.Allocation.Descriptor.Rid
        && descriptor.LifecycleGeneration == current.Allocation.DescriptorLifecycleGeneration
        && descriptor.OwnerId == current.OwnerId;

    public sealed record Delete : ZLinkAuthorityMutation;
}

internal enum ZLinkAuthorityGenerationTransition
{
    Preserve = 1,
    NewOwner = 2,
    Reincarnate = 3,
}

internal abstract record ZLinkAuthorityCompareExchangeResult
{
    private protected ZLinkAuthorityCompareExchangeResult() { }

    public sealed record Stored(ZLinkAuthoritySnapshot Snapshot)
        : ZLinkAuthorityCompareExchangeResult;

    public sealed record Deleted(string StoreVersion, DateTimeOffset StoreNow)
        : ZLinkAuthorityCompareExchangeResult;

    public sealed record Conflict(ZLinkAuthorityReadResult Current)
        : ZLinkAuthorityCompareExchangeResult
    {
        public ZLinkFrameworkErrorKind? MembershipFailure { get; init; }
    }

    public sealed record GenerationExhausted : ZLinkAuthorityCompareExchangeResult;
}

internal sealed record ZLinkObjectReservationRequest(
    ZLinkPlacementObjectKind ObjectKind,
    ZLinkAuthorityKey Key,
    string StableType,
    ReadOnlyMemory<byte> CreationRequest,
    ZLinkMeshNodeDescriptorKey TargetDescriptor,
    ulong TargetNodeLifecycleGeneration,
    ZLinkLocationOwnerToken TargetOwner,
    ReadOnlyMemory<byte> CreatingPayload,
    ZLinkCapacityVector Capacity
)
{
    internal ZLinkInstanceSpotReservationRecovery? ActivationRecovery { get; init; }

    /// <summary>
    /// Runs before the reservation is written to a Store whose answer can be lost. A failure without
    /// this call, such as a refused release, has reserved nothing.
    /// </summary>
    internal Action? OnReserving { get; init; }

    internal void ValidateCreationContent()
    {
        if (ObjectKind == ZLinkPlacementObjectKind.InstanceSpot)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(ActivationRecovery?.Reference);
            if (
                !CreationRequest.IsEmpty
                || ActivationRecovery.Sha256.Length != 32
                || ActivationRecovery.EncodedSize
                    is < 0
                        or > ZLinkLocationStoreLimits.MaximumValueBytes
            )
                throw new ArgumentOutOfRangeException(nameof(ActivationRecovery));
        }
        else if (
            ActivationRecovery is not null
            || CreationRequest.Length > ZLinkLocationStoreLimits.MaximumValueBytes
        )
        {
            throw new ArgumentOutOfRangeException(nameof(CreationRequest));
        }
    }

    internal ZLinkReservedObjectCreation DescribeCreation(string reservationId) =>
        ActivationRecovery is { } recovery
            ? new(
                reservationId,
                recovery.Reference,
                recovery.Sha256.ToArray(),
                recovery.EncodedSize
            )
            : new(
                reservationId,
                ZLinkReservedObjectCreation.RecordReference,
                SHA256.HashData(CreationRequest.Span),
                CreationRequest.Length
            );
}

internal sealed record ZLinkInstanceSpotReservationRecovery(
    string Reference,
    ReadOnlyMemory<byte> Sha256,
    int EncodedSize
);

internal readonly record struct ZLinkCreationAuthorityRecovery(
    ZLinkMeshNodeDescriptorKey TargetDescriptor,
    ulong TargetNodeLifecycleGeneration
);

internal sealed record ZLinkObjectReservation(
    ZLinkAuthorityKey Key,
    string StoreVersion,
    ulong ObjectGeneration,
    ulong AuthorityOwnerGeneration,
    string ReservationVersion,
    ZLinkMeshNodeDescriptorKey TargetDescriptor,
    ulong TargetNodeLifecycleGeneration,
    ZLinkLocationOwnerToken TargetOwner
)
{
    internal async ValueTask<(
        ZLinkCreationTerminalRecord? Terminal,
        ZLinkAuthoritySnapshot? Snapshot
    )> ReadCreationStateAsync(
        IZLinkLocationRepository repository,
        ZLinkCreationOperationId operation,
        CancellationToken cancellationToken
    )
    {
        try
        {
            var replay = await repository
                .ReadCreationTerminalAsync(operation, cancellationToken)
                .ConfigureAwait(false);
            if (replay is ZLinkCreationTerminalReadResult.Found retained)
                return (retained.Record, null);
            var authority = await repository
                .ReadAuthorityAsync(Key, cancellationToken)
                .ConfigureAwait(false);
            return (null, (authority as ZLinkAuthorityReadResult.Found)?.Snapshot);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            await repository.AbortAsync(this, CancellationToken.None).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Finds out what became of a Ready commit that did not report its result (Location runtime
    /// §7) and asks until the Store answers. A reservation that is still open is aborted: commit
    /// and abort both require it, so the Store lets only one of them take effect.
    /// </summary>
    internal ValueTask<ZLinkCreationSettlement> SettleCommitAsync(
        IZLinkLocationRepository repository,
        ZLinkCreationOperationId operation,
        CancellationToken hostStopping
    )
    {
        return ZLinkReconciliationRunner.RunAsync(
            SettleOnceAsync,
            failure =>
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"creation settlement retry for '{Key.Value}': {failure.Message}"
                ),
            hostStopping,
            static failure =>
                !ZLinkLocationStoreFailure.IsIndeterminate(failure, CancellationToken.None)
        );

        async ValueTask<ZLinkCreationSettlement> SettleOnceAsync(CancellationToken token)
        {
            var settled = await ReadAsync(token).ConfigureAwait(false);
            if (!settled.ReservationStands)
                return settled;
            if (
                await repository.AbortAsync(this, token).ConfigureAwait(false)
                is ZLinkObjectAbortResult.Aborted
                    or ZLinkObjectAbortResult.AlreadyAborted
            )
                return default;
            // The commit took effect first. If the reservation is open even now, the Store refuses
            // to end it because its owner lease or descriptor ended, and a commit needs both too.
            return await ReadAsync(token).ConfigureAwait(false);
        }

        async ValueTask<ZLinkCreationSettlement> ReadAsync(CancellationToken token)
        {
            var terminal = await ReadTerminalAsync(token).ConfigureAwait(false);
            var authority = (
                await repository.ReadAuthorityAsync(Key, token).ConfigureAwait(false)
                as ZLinkAuthorityReadResult.Found
            )?.Snapshot;
            var committed = authority is not null && IsCommitted(authority) ? authority : null;
            var pending = authority?.ReservedCreation?.ReservationId == ReservationVersion;
            // Ready may have been committed and have ended again since the first read. A result
            // that is missing after the authority was read says that it was not.
            if (terminal is null && committed is null && !pending)
                terminal = await ReadTerminalAsync(token).ConfigureAwait(false);
            return new ZLinkCreationSettlement(terminal, committed, terminal is null && pending);
        }

        async ValueTask<ZLinkCreationTerminalRecord?> ReadTerminalAsync(CancellationToken token) =>
            (
                await repository.ReadCreationTerminalAsync(operation, token).ConfigureAwait(false)
                as ZLinkCreationTerminalReadResult.Found
            )?.Record;
    }

    // A User Spot keeps no terminal for Ready, so its authority is the record of the commit.
    private bool IsCommitted(ZLinkAuthoritySnapshot authority) =>
        authority.ObjectGeneration == ObjectGeneration
        && authority.AuthorityOwnerGeneration == AuthorityOwnerGeneration
        && authority.Allocation.State == ZLinkPlacementAllocationState.Active
        && authority.Allocation.Descriptor == TargetDescriptor
        && authority.Allocation.DescriptorLifecycleGeneration == TargetNodeLifecycleGeneration;
}

/// <summary>
/// The known outcome of a Ready commit: the result the Store retains for the operation, if any,
/// and the authority of the created object while it still exists on the reserved node. A
/// reservation whose owner ended stands until the Store releases it (§6.1).
/// </summary>
internal readonly record struct ZLinkCreationSettlement(
    ZLinkCreationTerminalRecord? Terminal,
    ZLinkAuthoritySnapshot? Committed,
    bool ReservationStands
);

internal readonly record struct ZLinkCreationOperationId(
    RoutingId SourceNodeRid,
    ulong SourceNodeGeneration,
    ulong OperationIdHigh,
    ulong OperationIdLow
);

internal sealed record ZLinkCreationTerminalPublication(
    ZLinkCreationOperationId Operation,
    ReadOnlyMemory<byte> TerminalEnvelope,
    DateTimeOffset ExpiresAt
)
{
    internal static readonly TimeSpan Retention = TimeSpan.FromMinutes(5);
}

internal sealed record ZLinkCreationTerminalRecord(
    ZLinkCreationOperationId Operation,
    ReadOnlyMemory<byte> TerminalEnvelope,
    DateTimeOffset ExpiresAt,
    DateTimeOffset StoreNow
);

internal abstract record ZLinkCreationTerminalReadResult
{
    private protected ZLinkCreationTerminalReadResult() { }

    public sealed record Missing(DateTimeOffset StoreNow) : ZLinkCreationTerminalReadResult;

    public sealed record Found(ZLinkCreationTerminalRecord Record)
        : ZLinkCreationTerminalReadResult;
}

internal abstract record ZLinkObjectReserveResult
{
    private protected ZLinkObjectReserveResult() { }

    public sealed record Reserved(ZLinkObjectReservation Reservation) : ZLinkObjectReserveResult;

    public sealed record Conflict(ZLinkAuthorityReadResult Current) : ZLinkObjectReserveResult;

    public sealed record AlreadyExists(ZLinkAuthoritySnapshot Current) : ZLinkObjectReserveResult;

    public sealed record TypeMismatch(ZLinkAuthoritySnapshot Current) : ZLinkObjectReserveResult;

    public sealed record PlacementCapacityExhausted : ZLinkObjectReserveResult;

    public sealed record GenerationExhausted : ZLinkObjectReserveResult;
}

internal abstract record ZLinkObjectCommitResult
{
    private protected ZLinkObjectCommitResult() { }

    public sealed record Committed(ZLinkAuthoritySnapshot Snapshot) : ZLinkObjectCommitResult;

    public sealed record AlreadyCommitted(ZLinkAuthoritySnapshot Snapshot)
        : ZLinkObjectCommitResult;

    public sealed record Stale : ZLinkObjectCommitResult;

    public sealed record GenerationExhausted : ZLinkObjectCommitResult;
}

internal abstract record ZLinkObjectCreationCompletion
{
    private protected ZLinkObjectCreationCompletion() { }

    public sealed record Created(
        ReadOnlyMemory<byte> ReadyPayload,
        ZLinkCreationTerminalPublication Terminal
    ) : ZLinkObjectCreationCompletion;

    public sealed record Rejected(ZLinkCreationTerminalPublication Terminal)
        : ZLinkObjectCreationCompletion;

    public sealed record Failed(ZLinkCreationTerminalPublication Terminal)
        : ZLinkObjectCreationCompletion;
}

internal abstract record ZLinkObjectCreationCompleteResult
{
    private protected ZLinkObjectCreationCompleteResult() { }

    public sealed record Created(
        ZLinkAuthoritySnapshot Snapshot,
        ZLinkCreationTerminalRecord Terminal
    ) : ZLinkObjectCreationCompleteResult;

    public sealed record Rejected(ZLinkCreationTerminalRecord Terminal)
        : ZLinkObjectCreationCompleteResult;

    public sealed record Failed(ZLinkCreationTerminalRecord Terminal)
        : ZLinkObjectCreationCompleteResult;

    public sealed record AlreadyCompleted(ZLinkCreationTerminalRecord Terminal)
        : ZLinkObjectCreationCompleteResult;

    public sealed record Stale : ZLinkObjectCreationCompleteResult;

    public sealed record GenerationExhausted : ZLinkObjectCreationCompleteResult;
}

internal abstract record ZLinkObjectAbortResult
{
    private protected ZLinkObjectAbortResult() { }

    public sealed record Aborted : ZLinkObjectAbortResult;

    public sealed record AlreadyAborted : ZLinkObjectAbortResult;

    public sealed record Stale : ZLinkObjectAbortResult;

    public sealed record GenerationExhausted : ZLinkObjectAbortResult;
}

internal sealed record ZLinkAggregateParticipant(
    ZLinkAuthorityKey Key,
    string ExpectedStoreVersion,
    ZLinkAuthorityGenerationTransition OwnerTransition,
    ReadOnlyMemory<byte> AuthorityPayload,
    ReadOnlyMemory<byte> MembershipMutation
);

internal sealed record ZLinkAggregatePrepareRequest(
    Guid AggregateId,
    ulong AggregateGeneration,
    IReadOnlyList<ZLinkAggregateParticipant> Participants,
    ReadOnlyMemory<byte> InventoryDigest,
    ZLinkMeshNodeDescriptorKey TargetDescriptor,
    ulong TargetDescriptorLifecycleGeneration,
    ZLinkCapacityVector Capacity,
    ZLinkLocationOwnerToken TargetOwner,
    bool AllowPreparingTarget = false
)
{
    internal ZLinkAuthorityRelocation? Relocation { get; init; }
}

internal readonly record struct ZLinkAggregateFence(Guid AggregateId, ulong AggregateGeneration);

internal readonly record struct ZLinkAggregateCommitAttempt(
    ZLinkAuthorityKey RepresentativeKey,
    ulong Generation
);

internal abstract record ZLinkAggregatePrepareResult
{
    private protected ZLinkAggregatePrepareResult() { }

    public sealed record Prepared(ZLinkAggregateFence Fence) : ZLinkAggregatePrepareResult
    {
        internal IReadOnlyDictionary<
            ZLinkAuthorityKey,
            ulong
        > TargetAuthorityOwnerGenerations { get; init; } =
            new Dictionary<ZLinkAuthorityKey, ulong>();
    }

    public sealed record AlreadyPrepared(ZLinkAggregateFence Fence) : ZLinkAggregatePrepareResult
    {
        internal IReadOnlyDictionary<
            ZLinkAuthorityKey,
            ulong
        > TargetAuthorityOwnerGenerations { get; init; } =
            new Dictionary<ZLinkAuthorityKey, ulong>();
    }

    public sealed record Conflict : ZLinkAggregatePrepareResult;

    public sealed record Stale : ZLinkAggregatePrepareResult;

    public sealed record GenerationExhausted : ZLinkAggregatePrepareResult;
}

internal enum ZLinkAggregateCommitResult
{
    Committed = 1,
    AlreadyCommitted = 2,
    Stale = 3,
    GenerationExhausted = 4,
}

internal enum ZLinkAggregateAbortResult
{
    Aborted = 1,
    AlreadyAborted = 2,
    Stale = 3,
}

internal sealed record ZLinkRelocationStored(
    string Reference,
    uint ChecksumCrc32c,
    DateTimeOffset ExpiresAt,
    DateTimeOffset StoreNow
);

internal abstract record ZLinkRelocationReadResult
{
    private protected ZLinkRelocationReadResult() { }

    public sealed record Found(
        ReadOnlyMemory<byte> Payload,
        DateTimeOffset ExpiresAt = default,
        DateTimeOffset StoreNow = default
    ) : ZLinkRelocationReadResult;

    public sealed record Missing : ZLinkRelocationReadResult;
}

internal enum ZLinkRelocationDeleteResult
{
    Deleted = 0,
    Missing = 1,
}

internal abstract record ZLinkRelocationRenewResult
{
    private protected ZLinkRelocationRenewResult() { }

    public sealed record Renewed(DateTimeOffset ExpiresAt, DateTimeOffset StoreNow)
        : ZLinkRelocationRenewResult;

    public sealed record Missing : ZLinkRelocationRenewResult;
}
