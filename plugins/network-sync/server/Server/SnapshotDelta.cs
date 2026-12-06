using System.Text.Json;
using Zlink.Framework.Contracts.Streams;

namespace Zlink.NetworkSync.Server;

/// <summary>Builds the delta wire message for one recipient (12 spec).</summary>
internal interface ISnapshotDelta<TState>
{
    /// <summary>Sends the delta message, or returns <c>null</c> when the delta is not smaller than the full state.</summary>
    IZLinkBoundSessionSendCall? TrySend(IZLinkBoundSession session, TState baseline, TState current, ulong baseTick, AnchorV1 anchor, ulong? lastActionId,
        ulong? lastAppliedInputTick, bool usedFallbackInput, FeedbackV1? feedback);
}

internal sealed class SnapshotDelta<TState, TDelta>(INetworkSyncDeltaEncoder<TState, TDelta> encoder)
    : ISnapshotDelta<TState>
{
    public IZLinkBoundSessionSendCall? TrySend(IZLinkBoundSession session, TState baseline, TState current, ulong baseTick, AnchorV1 anchor, ulong? lastActionId,
        ulong? lastAppliedInputTick, bool usedFallbackInput, FeedbackV1? feedback)
    {
        var delta = encoder.Diff(baseline, current);
        // 12 spec section 3: a delta that is not smaller than the full state is not worth sending.
        if (JsonSerializer.SerializeToUtf8Bytes(delta).Length >= JsonSerializer.SerializeToUtf8Bytes(current).Length)
            return null;
        // Send the concrete type: the Framework serializes by the static message type.
        return session.Send(new NetworkSyncDeltaSnapshotV1<TDelta>(anchor, baseTick, delta, lastActionId,
            lastAppliedInputTick, usedFallbackInput, feedback));
    }
}
