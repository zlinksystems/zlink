using Zlink.Framework.LocationProvider;

namespace Zlink.Framework.Runtime.Locations;

internal sealed partial class ZLinkInMemoryLocationRepository
{
    public ValueTask<ZLinkRelocationReplyRow?> UpdateRelocationReplyAsync(
        ZLinkRelocationReplyRow identity,
        ZLinkRelocationReplyRow next,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(identity);
        ArgumentNullException.ThrowIfNull(next);
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync(() =>
        {
            var key = identity.Key.Value;
            if (!_relocationReplies.TryGetValue(key, out var stored))
                return null;
            var now = _time.GetUtcNow();
            if (stored.ExpiresAt <= now)
            {
                _relocationReplies.Remove(key);
                return null;
            }
            if (!MatchesLiveOwnerLease(stored.Row.Writer, now))
                return null;
            var transitioned = next.Transition(stored.Row, now, stored.ExpiresAt);
            if (transitioned is null)
                return stored.Row;
            _relocationReplies[key] = (
                transitioned,
                now
                    + (
                        transitioned.IsActive
                            ? ZLinkRelocationReplyRow.ActiveRetention
                            : ZLinkRelocationReplyRow.TerminalRetention
                    )
            );
            return transitioned;
        });
    }
}
