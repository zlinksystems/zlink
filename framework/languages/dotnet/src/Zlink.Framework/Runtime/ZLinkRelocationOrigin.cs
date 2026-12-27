using System.Diagnostics;

namespace Zlink.Framework.Runtime;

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
    private readonly Lazy<HashSet<MeshOperationId>> _received = new(static () => new());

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
        ulong current,
        bool receive = false,
        ZLinkRelocationOrigin? confirmed = null
    )
    {
        var moved = Volatile.Read(ref origin);
        // Direct admission already fenced the addressed incarnation. A Store-confirmed
        // delivery still requires its relocation origin to be installed.
        if (moved is null)
            return (receive && confirmed is null) || authority.AuthorityOwnerGeneration == current;

        // Route probes never claim an operation. At delivery, sample the deadline
        // and claim the ID under the same lock shared across publication.
        lock (moved._received)
        {
            if (current != moved.CommittedOwner)
                return false;

            var now = Stopwatch.GetElapsedTime(0);
            if (current == moved.PreviousOwner)
            {
                if (
                    confirmed is null
                    || confirmed.PreviousOwner != current
                    || confirmed.SourceNodeRid != moved.SourceNodeRid
                    || confirmed.SourceNodeGeneration != moved.SourceNodeGeneration
                )
                    return false;
                moved = confirmed;
            }
            else
            {
                // Retain IDs for retries already in flight when Follow expires.
                if (now - moved.FollowUntil >= ZLinkManagedMeshNode.DefaultServiceRequestTimeout)
                    Interlocked.CompareExchange(ref origin, null, moved);
            }
            if (
                !moved.Accepts(
                    authority.SourceNodeRid,
                    authority.SourceNodeGeneration,
                    authority.AuthorityOwnerGeneration,
                    now
                )
            )
                return false;

            if (
                !receive
                || authority.OperationId == default
                || authority.SourceNodeRid != moved.SourceNodeRid
                || authority.SourceNodeGeneration != moved.SourceNodeGeneration
            )
                return true;

            if (now >= moved.FollowUntil)
                return !moved._received.IsValueCreated
                    || !moved._received.Value.Contains(authority.OperationId);
            return moved._received.Value.Add(authority.OperationId);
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
