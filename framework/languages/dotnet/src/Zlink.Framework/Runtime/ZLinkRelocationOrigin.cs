using System.Diagnostics;

namespace Zlink.Framework.Runtime;

internal enum DeliveryDecision
{
    Accepted,
    Rejected,
    Duplicate,
}

internal sealed class RelocationAuthority(ulong owner, ZLinkRelocationOrigin? origin = null)
{
    private ZLinkRelocationOrigin? _origin = origin;

    internal ulong Owner { get; } = owner;
    internal ZLinkRelocationOrigin? Origin => Volatile.Read(ref _origin);

    internal RelocationAuthority Publish(ulong value, ZLinkRelocationOrigin? next) =>
        new(value, ZLinkRelocationOrigin.Publish(Origin, next));

    internal bool Matches(ObservedAuthority authority) =>
        ZLinkRelocationOrigin.Matches(ref _origin, authority, Owner);

    internal DeliveryDecision Receive(
        ObservedAuthority authority,
        ulong generation,
        ZLinkRelocationOrigin? confirmed = null
    ) => ZLinkRelocationOrigin.Decide(ref _origin, authority, Owner, generation, confirmed);
}

// Each Spot or Actor keeps its source for one object generation (§10).
internal sealed record ZLinkRelocationOrigin(
    RoutingId SourceNodeRid,
    ulong SourceNodeGeneration,
    ulong PreviousOwner,
    ulong CommittedOwner,
    TimeSpan FollowUntil
)
{
    // A record copy shares the operation IDs across publication. Replacing the
    // origin or retiring its object releases the set.
    private readonly Lazy<HashSet<(bool Request, MeshOperationId Id)>> _received = new(static () =>
        new()
    );

    internal static ZLinkRelocationOrigin? Publish(
        ZLinkRelocationOrigin? prepared,
        ZLinkRelocationOrigin? published
    ) =>
        prepared is not null
        && published is not null
        && prepared.PreviousOwner == published.PreviousOwner
        && prepared.SourceNodeRid == published.SourceNodeRid
        && prepared.SourceNodeGeneration == published.SourceNodeGeneration
            ? prepared with
            {
                CommittedOwner = published.CommittedOwner,
                FollowUntil = published.FollowUntil,
            }
            : published;

    internal static bool Matches(
        ref ZLinkRelocationOrigin? origin,
        ObservedAuthority authority,
        ulong current
    ) => Decide(ref origin, authority, current, null) == DeliveryDecision.Accepted;

    internal static DeliveryDecision Decide(
        ref ZLinkRelocationOrigin? origin,
        ObservedAuthority authority,
        ulong current,
        ulong? generation,
        ZLinkRelocationOrigin? confirmed = null
    )
    {
        var moved = Volatile.Read(ref origin);
        // Direct admission already fenced the addressed incarnation. A Store-confirmed
        // delivery still requires its relocation origin to be installed.
        if (moved is null)
            return
                confirmed is null
                && (generation.HasValue || authority.AuthorityOwnerGeneration == current)
                ? DeliveryDecision.Accepted
                : DeliveryDecision.Rejected;

        // Route probes never claim an operation. At delivery, sample the deadline
        // and claim the ID under the same lock shared across publication.
        lock (moved._received)
        {
            if (current != moved.CommittedOwner)
                return DeliveryDecision.Rejected;

            var now = Stopwatch.GetElapsedTime(0);
            if (current == moved.PreviousOwner)
            {
                if (
                    confirmed is null
                    || confirmed.PreviousOwner != current
                    || confirmed.SourceNodeRid != moved.SourceNodeRid
                    || confirmed.SourceNodeGeneration != moved.SourceNodeGeneration
                )
                    return DeliveryDecision.Rejected;
                moved = confirmed;
            }
            else
            {
                // Retain IDs for retries already in flight when Follow expires.
                if (now - moved.FollowUntil >= ZLinkManagedMeshNode.DefaultServiceRequestTimeout)
                    Interlocked.CompareExchange(ref origin, null, moved);
            }
            if (
                (
                    generation is null
                    || authority.ObjectGeneration is null
                    || authority.ObjectGeneration == generation
                    || authority.Follow
                )
                && !moved.Accepts(
                    authority.SourceNodeRid,
                    authority.SourceNodeGeneration,
                    authority.AuthorityOwnerGeneration,
                    now
                )
            )
                return DeliveryDecision.Rejected;

            if (
                generation is null
                || authority.OperationId == default
                || authority.SourceNodeRid != moved.SourceNodeRid
                || authority.SourceNodeGeneration != moved.SourceNodeGeneration
            )
                return DeliveryDecision.Accepted;

            var key = (authority.Request, authority.OperationId);
            var duplicate =
                now >= moved.FollowUntil
                    ? moved._received.IsValueCreated && moved._received.Value.Contains(key)
                    : !moved._received.Value.Add(key);
            return duplicate ? DeliveryDecision.Duplicate : DeliveryDecision.Accepted;
        }
    }

    internal bool Accepts(RoutingId sender, ulong generation, ulong owner) =>
        Accepts(sender, generation, owner, Stopwatch.GetElapsedTime(0));

    private bool Accepts(RoutingId sender, ulong generation, ulong owner, TimeSpan now) =>
        owner == CommittedOwner
        || owner == PreviousOwner
            && generation != 0
            && generation == SourceNodeGeneration
            && sender == SourceNodeRid
            && now < FollowUntil;
}
