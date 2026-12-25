using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.Contracts.Locations;

/// <summary>
/// Location runtime policy options. A resolve observes the current location
/// state. A resolved spot handle retains its logical key and refreshes its
/// address according to the spot-address messaging contract.
/// </summary>
public sealed class ZLinkLocationOptions
{
    internal const long DefaultRelocationPayloadChunkLimit = 256 * 1024;
    internal const long DefaultRelocationInFlightPayloadBudget = 16 * 1024 * 1024;

    /// <summary>Owner lease renewal period. One write per runtime instance
    /// per interval; location rows are never written by heartbeat.</summary>
    public TimeSpan OwnerLeaseRenewInterval { get; set; } =
        ZLinkServiceRuntimeRules.OwnerLeaseRenewInterval;

    /// <summary>Owner lease lifetime. Rows of an expired owner are treated
    /// as stale everywhere.</summary>
    public TimeSpan OwnerLeaseTtl { get; set; } = ZLinkServiceRuntimeRules.OwnerLeaseTtl;

    /// <summary>
    /// Time after which a host that reaches neither the store nor another host
    /// closes new work. When null, it is <see cref="OwnerLeaseTtl"/> plus 30 seconds.
    /// </summary>
    public TimeSpan? OwnerIsolationTimeout { get; set; }

    private bool _storeOutageRetention;
    private bool _storeOutageRetentionFrozen;

    /// <summary>Retain eligible execution through the derived store-outage cutoff.
    /// Defaults to false and cannot change after Location startup.</summary>
    public bool StoreOutageRetention
    {
        get => _storeOutageRetention;
        set
        {
            if (_storeOutageRetentionFrozen)
                throw new InvalidOperationException("StoreOutageRetention is startup-only.");
            _storeOutageRetention = value;
        }
    }

    internal void FreezeStoreOutageRetention() => _storeOutageRetentionFrozen = true;

    /// <summary>Store re-read period when the store has no watch support.
    /// Also bounds the staleness of the local owner lease snapshot.</summary>
    public TimeSpan PollingInterval { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Grace boundary for location-state failures. Existing ready
    /// connections remain available; after this time, auto connect does not
    /// start new outbound connections until location state recovers.</summary>
    public TimeSpan StoreFailureGrace { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Time reserved for local authority fencing before the owner lease
    /// expires.
    /// </summary>
    public TimeSpan OwnerLeaseFencingMargin { get; set; } =
        ZLinkServiceRuntimeRules.OwnerLeaseFencingMargin;

    /// <summary>
    /// Maximum time allowed for one owner-lease renewal attempt.
    /// </summary>
    public TimeSpan OwnerLeaseRenewTimeout { get; set; } =
        ZLinkServiceRuntimeRules.OwnerLeaseRenewTimeout;

    /// <summary>
    /// Maximum age of a positive Ready object route retained by this runtime.
    /// Zero disables the route cache.
    /// </summary>
    public TimeSpan RouteCacheMaxAge { get; set; } = TimeSpan.FromSeconds(15);

    /// <summary>
    /// Maximum time that Message Follow relays traffic from the previous owner.
    /// Zero disables Message Follow.
    /// </summary>
    public TimeSpan MessageFollowDuration { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Maximum time a relocated Session route seal may wait for its exact
    /// route update before the physical Session is closed.
    /// </summary>
    public TimeSpan SessionRelocationSealTimeout { get; set; } = TimeSpan.FromSeconds(3);

    /// <summary>
    /// Maximum size in bytes of one encoded relocation payload chunk sent as
    /// a relocationState command. Must be positive and must not exceed the
    /// transport frame limit.
    /// </summary>
    public long RelocationPayloadChunkLimit { get; set; } = DefaultRelocationPayloadChunkLimit;

    /// <summary>
    /// Upper bound on the sum of relocation chunk bytes in flight on one peer
    /// connection. Zero disables the budget.
    /// </summary>
    public long RelocationInFlightPayloadBudget { get; set; } =
        DefaultRelocationInFlightPayloadBudget;

    /// <summary>
    /// Upper bound on the sum of relocation chunk bytes in flight across the
    /// whole node. Zero disables the budget.
    /// </summary>
    public long RelocationNodeInFlightPayloadBudget { get; set; }

    /// <summary>
    /// Time the target waits for the relocation cutover after restore, and
    /// the time the source retains the boundary batch copy for
    /// retransmission after the cutover submit reaches a terminal state.
    /// </summary>
    public TimeSpan RelocationCutoverWaitTimeout { get; set; } = TimeSpan.FromSeconds(1);
}
