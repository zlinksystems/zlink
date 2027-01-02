namespace Zlink.Framework.Contracts.Locations;

internal enum ZLinkLocationWriteIntent
{
    NewClaim = 1,
    Renew = 2,
    Takeover = 3,
    FixedRidNewClaim = 4,
}

/// <summary>
/// Represents expected write races only. Store failures are reported as
/// exceptions, the same as read failures.
/// </summary>
internal enum ZLinkLocationWriteStatus
{
    Stored = 1,
    IgnoredStale = 2,
    RejectedConflict = 3,
    ReleaseWaitPending = 4,
}

/// <summary>
/// Result of a store write. Stored returns the store-issued row generation
/// and update time. Ownership fencing uses the separately claimed
/// <see cref="ZLinkLocationOwnerToken"/>.
/// </summary>
internal sealed record ZLinkLocationWriteResult(
    ZLinkLocationWriteStatus Status,
    ulong Generation,
    DateTimeOffset UpdatedAt
)
{
    public static ZLinkLocationWriteResult IgnoredStale { get; } =
        new(ZLinkLocationWriteStatus.IgnoredStale, 0, default);

    public static ZLinkLocationWriteResult RejectedConflict { get; } =
        new(ZLinkLocationWriteStatus.RejectedConflict, 0, default);

    public static ZLinkLocationWriteResult ReleaseWaitPending { get; } =
        new(ZLinkLocationWriteStatus.ReleaseWaitPending, 0, default);

    public static ZLinkLocationWriteResult Stored(ulong generation, DateTimeOffset updatedAt) =>
        new(ZLinkLocationWriteStatus.Stored, generation, updatedAt);
}

internal readonly record struct ZLinkLocationOwnerToken(string OwnerId, long LeaseGeneration)
{
    public ZLinkLocationOwnerToken(string ownerId, ulong generation)
        : this(ownerId, checked((long)generation)) { }

    public long Generation => LeaseGeneration;
}

internal abstract record ZLinkOwnerLeaseClaimResult
{
    private protected ZLinkOwnerLeaseClaimResult() { }

    public sealed record Claimed(
        ZLinkLocationOwnerToken Token,
        DateTimeOffset LeaseExpiresAt,
        DateTimeOffset StoreNow
    ) : ZLinkOwnerLeaseClaimResult;

    public sealed record Conflict : ZLinkOwnerLeaseClaimResult;

    public sealed record GenerationExhausted : ZLinkOwnerLeaseClaimResult;

    /// <summary>The Store no longer holds the Store ID this process joined.</summary>
    public sealed record StoreChanged(ZLinkStoreMembership? Membership = null)
        : ZLinkOwnerLeaseClaimResult;
}

internal abstract record ZLinkStorePreparationResult
{
    private protected ZLinkStorePreparationResult() { }

    public sealed record Ready(ZLinkStoreId StoreId, ZLinkStoreMembership? Membership = null)
        : ZLinkStorePreparationResult;

    /// <summary>The Store no longer holds the Store ID this process joined.</summary>
    public sealed record StoreChanged(ZLinkStoreMembership? Membership = null)
        : ZLinkStorePreparationResult;
}

internal abstract record ZLinkOwnerLeaseRenewResult
{
    private protected ZLinkOwnerLeaseRenewResult() { }

    public sealed record Renewed(DateTimeOffset LeaseExpiresAt, DateTimeOffset StoreNow)
        : ZLinkOwnerLeaseRenewResult;

    public sealed record Stale : ZLinkOwnerLeaseRenewResult;
}

internal enum ZLinkOwnerLeaseReleaseResult
{
    Released = 0,
    Stale = 1,
}

internal abstract record ZLinkOwnerLeaseReadResult
{
    private protected ZLinkOwnerLeaseReadResult() { }

    public sealed record Found(
        ZLinkLocationOwnerToken Token,
        DateTimeOffset LeaseExpiresAt,
        DateTimeOffset StoreNow
    ) : ZLinkOwnerLeaseReadResult;

    public sealed record Missing(DateTimeOffset StoreNow = default) : ZLinkOwnerLeaseReadResult;
}
