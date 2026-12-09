using Zlink.Framework.Contracts.Streams;

namespace Zlink.NetworkSync.Server;

/// <summary>Builds the delta wire message for one recipient (12 spec).</summary>
internal interface ISnapshotDelta<TState>
{
    /// <summary>Sends the delta message, or returns <c>null</c> when the delta is not smaller than the full state.</summary>
    IZLinkBoundSessionSendCall? TrySend(IZLinkBoundSession session, TState baseline, SnapshotState<TState> current,
        ulong baseTick, AnchorV1 anchor, ulong? lastActionId, ulong? lastAppliedInputTick, bool usedFallbackInput,
        FeedbackV1? feedback);
}

internal sealed class SnapshotDelta<TState, TDelta>(
    INetworkSyncDeltaEncoder<TState, TDelta> encoder, NetworkSyncPayloadCodec codec) : ISnapshotDelta<TState>
{
    public IZLinkBoundSessionSendCall? TrySend(IZLinkBoundSession session, TState baseline,
        SnapshotState<TState> current, ulong baseTick, AnchorV1 anchor, ulong? lastActionId,
        ulong? lastAppliedInputTick, bool usedFallbackInput, FeedbackV1? feedback)
    {
        var delta = codec.Prepare(encoder.Diff(baseline, current.Value));
        return delta.Size >= current.Payload.Size
            ? null
            : delta.SendDelta(session, anchor, baseTick, lastActionId, lastAppliedInputTick, usedFallbackInput, feedback);
    }
}
