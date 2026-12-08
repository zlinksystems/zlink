using System.Text.Json;
using Zlink.Framework.Contracts.Streams;

namespace Zlink.NetworkSync.Server;

/// <summary>Builds the delta wire message for one recipient (12 spec).</summary>
internal interface ISnapshotDelta<TState>
{
    /// <summary>Sends the delta message, or returns <c>null</c> when the delta is not smaller than the full state.</summary>
    ValueTask? TrySend(IZLinkBoundSession session, TState baseline, TState current, ulong baseTick, AnchorV1 anchor, ulong? lastActionId,
        ulong? lastAppliedInputTick, bool usedFallbackInput, FeedbackV1? feedback);
}

internal sealed class SnapshotDelta<TState, TDelta>(INetworkSyncDeltaEncoder<TState, TDelta> encoder)
    : ISnapshotDelta<TState>
{
    // The full state is the same object for every recipient of one snapshot tick (no interest filter), so its
    // serialized size is computed once per instance. A value-type state has no identity to compare: it is
    // measured each time.
    private TState? _measured;
    private int _measuredSize;

    private int FullSize(TState current)
    {
        if (typeof(TState).IsValueType)
            return JsonSerializer.SerializeToUtf8Bytes(current, WireJson.Options).Length;
        if (!ReferenceEquals(_measured, current))
        {
            _measuredSize = JsonSerializer.SerializeToUtf8Bytes(current, WireJson.Options).Length;
            _measured = current;
        }
        return _measuredSize;
    }

    public ValueTask? TrySend(IZLinkBoundSession session, TState baseline, TState current, ulong baseTick, AnchorV1 anchor, ulong? lastActionId,
        ulong? lastAppliedInputTick, bool usedFallbackInput, FeedbackV1? feedback)
    {
        var delta = encoder.Diff(baseline, current);
        // 12 spec section 3: a delta that is not smaller than the full state is not worth sending.
        if (JsonSerializer.SerializeToUtf8Bytes(delta, WireJson.Options).Length >= FullSize(current))
            return null;
        // Send the concrete type: the Framework serializes by the static message type.
        return SnapshotRecipient<TState>.SubmitSnapshot(session, new NetworkSyncDeltaSnapshotV1<TDelta>(anchor, baseTick, delta, lastActionId,
            lastAppliedInputTick, usedFallbackInput, feedback));
    }
}
