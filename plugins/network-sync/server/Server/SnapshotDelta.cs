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

internal sealed class SnapshotDelta<TState, TDelta>(
    INetworkSyncDeltaEncoder<TState, TDelta> encoder, NetworkSyncPayloadCodec? codec = null)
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
            return PayloadSize(current);
        if (!ReferenceEquals(_measured, current))
        {
            _measuredSize = PayloadSize(current);
            _measured = current;
        }
        return _measuredSize;
    }

    private int PayloadSize<T>(T payload) => codec is null
        ? JsonSerializer.SerializeToUtf8Bytes(payload, WireJson.Options).Length
        : Base64Size(codec.Encode(payload));

    private static int Base64Size(byte[] bytes) => System.Buffers.Text.Base64.GetMaxEncodedToUtf8Length(bytes.Length);

    public IZLinkBoundSessionSendCall? TrySend(IZLinkBoundSession session, TState baseline, TState current, ulong baseTick, AnchorV1 anchor, ulong? lastActionId,
        ulong? lastAppliedInputTick, bool usedFallbackInput, FeedbackV1? feedback)
    {
        var delta = encoder.Diff(baseline, current);
        // 12 spec section 3: a delta that is not smaller than the full state is not worth sending.
        if (codec is not null)
        {
            var encoded = codec.Encode(delta);
            return Base64Size(encoded) >= FullSize(current)
                ? null
                : session.Send(new NetworkSyncDeltaSnapshotV1<byte[]>(anchor, baseTick, encoded, lastActionId,
                    lastAppliedInputTick, usedFallbackInput, feedback, codec.ContentType));
        }

        if (PayloadSize(delta) >= FullSize(current))
            return null;
        // Send the concrete type: the Framework serializes by the static message type.
        return session.Send(new NetworkSyncDeltaSnapshotV1<TDelta>(anchor, baseTick, delta, lastActionId,
            lastAppliedInputTick, usedFallbackInput, feedback));
    }
}
