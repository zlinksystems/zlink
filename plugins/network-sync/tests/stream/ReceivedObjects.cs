using System.Text.Json;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.NetworkSync.Wire;

namespace Zlink.NetworkSync.Interop;

internal sealed class ReceivedObjects<T>(ObjectPacket packet, T value)
{
    public MatchTimelineAnchor Anchor { get; } = new()
    {
        MatchId = packet.MatchId, Epoch = packet.Epoch, Tick = packet.Tick, TickUs = packet.TickUs,
        SinceTickUs = packet.SinceTickUs, SnapshotUs = packet.SnapshotUs,
    };
    public T State { get; } = value;
    public bool HasState => packet.Records.Count != 0;
    public string PayloadCodec => packet.ContentType;
    public ulong? LastActionId => packet.Feedback?.LastActionId;
    public ulong? LastAppliedInputTick => packet.Feedback?.LastAppliedInputTick;
    public bool UsedFallbackInput => packet.Feedback?.UsedFallbackInput ?? false;
    public InputFeedback? InputFeedback => packet.Feedback?.Input is { } input
        ? new InputFeedback
        {
            TargetTick = input.TargetTick, T1Us = input.T1Us, HoldUs = input.HoldUs,
            ArrivalMarginUs = input.ArrivalMarginUs, Disposition = (InputDisposition)input.Disposition,
        }
        : null;

    public static ReceivedObjects<T> Decode(ZlinkStreamEncodedPayload payload, Func<byte[], T>? decode = null)
    {
        if (payload.Codec != ZlinkStreamCodec.Raw)
            throw new InvalidDataException("Expected a raw object envelope.");
        var packet = ObjectWire.Decode(payload.Payload);
        return new(packet, packet.Records.Count == 0 ? default!
            : (decode ?? (bytes => JsonSerializer.Deserialize<T>(bytes, ZlinkStreamJsonCodec.SerializerOptions)!))
                (packet.Records.Single().Value));
    }
}
