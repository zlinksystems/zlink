namespace Systems.Zlink.Stream.Connector.Contracts;

/// <summary>Flow origin values used by the Framework stream runtime.</summary>
internal enum ZlinkStreamFlowOrigin
{
    Inbound,
    Timer,
    Application,
    Lifecycle,
}

[Flags]
internal enum ZlinkStreamHeaderFlags : byte
{
    None = 0,
    HasRequestSeq = 0x01,
    HasMetadata = 0x02,
    PayloadCompressed = 0x04,
    HasCorrelationId = 0x08,
    HasFlowId = 0x10,
    HasActorSlot = 0x20,
}

internal readonly record struct ZlinkStreamRequestSeq(ulong Value);

internal sealed record ZlinkStreamHeader(
    ZlinkStreamMessageKind Kind,
    ZlinkStreamCodec Codec,
    ZlinkStreamHeaderFlags Flags,
    ZlinkStreamRequestSeq? RequestSeq,
    string Name,
    ZlinkStreamMetadata Metadata,
    string? CorrelationId = null,
    string? FlowId = null,
    ZlinkStreamFlowOrigin? FlowOrigin = null,
    ushort? ActorSlot = null,
    // Unreliable (kind 6) fixed fields (stream-connector spec §4.2). Other kinds keep 0.
    byte Channel = 0,
    ushort BindingGeneration = 0
);
