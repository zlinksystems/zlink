using System.Buffers.Binary;
using System.Text;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime;
using Xunit;

// #6860: Unreliable (kind 6) header, stream-connector spec §4.2, §4.3, §4.5.
public sealed partial class StreamConnectorTests
{
    [Theory]
    [InlineData((byte)0, null, (ushort)0)]
    [InlineData((byte)255, (ushort)4, (ushort)7)]
    [InlineData((byte)9, (ushort)65535, (ushort)65535)]
    public void UnreliableHeaderRoundTripsChannelAndGenerationRightAfterFlags(
        byte channel,
        ushort? slot,
        ushort generation
    )
    {
        var codec = new ZlinkStreamHeaderCodec();
        var source = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Unreliable,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.None,
            null,
            "move",
            ZlinkStreamMetadata.Empty.With("k", "v"),
            CorrelationId: "c1",
            ActorSlot: slot,
            Channel: channel,
            BindingGeneration: generation
        );

        var encoded = codec.Encode(source).ToArray();

        Assert.Equal(ZlinkStreamFlowId.FormatMarker, encoded[0]);
        Assert.Equal(6, encoded[1]);
        Assert.Equal((byte)ZlinkStreamCodec.Json, encoded[2]);
        Assert.Equal(channel, encoded[4]);
        Assert.Equal(generation, BinaryPrimitives.ReadUInt16BigEndian(encoded.AsSpan(5, 2)));
        Assert.Equal(4, encoded[7]);
        Assert.Equal("move", Encoding.UTF8.GetString(encoded, 8, 4));

        var decoded = codec.Decode(encoded);
        Assert.Equal(ZlinkStreamMessageKind.Unreliable, decoded.Kind);
        Assert.Equal(channel, decoded.Channel);
        Assert.Equal(generation, decoded.BindingGeneration);
        Assert.Equal(slot, decoded.ActorSlot);
        Assert.Equal("move", decoded.Name);
        Assert.Equal("v", decoded.Metadata.Get("k"));
        Assert.Equal("c1", decoded.CorrelationId);
        Assert.Null(decoded.RequestSeq);
        Assert.Equal(encoded, codec.Encode(decoded).ToArray());
    }

    [Fact]
    public void UnreliableHeaderIsThreeBytesLongerThanTheSameSend()
    {
        var codec = new ZlinkStreamHeaderCodec();
        var send = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.None,
            null,
            "tick",
            ZlinkStreamMetadata.Empty,
            ActorSlot: 3
        );
        var sendBytes = codec.Encode(send);

        var unreliable = codec.Encode(ZlinkStreamHeaderCodec.AsUnreliable(send, 12, 5));

        Assert.Equal(sendBytes.Length + 3, unreliable.Length);
        Assert.Equal(
            send with
            {
                Kind = ZlinkStreamMessageKind.Unreliable,
                Flags = ZlinkStreamHeaderFlags.HasActorSlot,
                Channel = 12,
                BindingGeneration = 5,
            },
            codec.Decode(unreliable)
        );
    }

    [Theory]
    [InlineData("seq")]
    [InlineData("compressed")]
    [InlineData("slot-without-generation")]
    [InlineData("generation-without-slot")]
    [InlineData("empty-name")]
    [InlineData("reserved-name")]
    [InlineData("admission-push-name")]
    public void UnreliableHeaderEncodeRejectsInvalidFieldsAsValidationFailed(string invalid)
    {
        var codec = new ZlinkStreamHeaderCodec();
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Unreliable,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.None,
            null,
            "move",
            ZlinkStreamMetadata.Empty
        );
        header = invalid switch
        {
            "seq" => header with { RequestSeq = new ZlinkStreamRequestSeq(1) },
            "compressed" => header with { Flags = ZlinkStreamHeaderFlags.PayloadCompressed },
            "slot-without-generation" => header with { ActorSlot = 2 },
            "generation-without-slot" => header with { BindingGeneration = 1 },
            "empty-name" => header with { Name = "" },
            "reserved-name" => header with { Name = "$zlink.x" },
            _ => header with { Name = "$zlink.admission.position" },
        };

        var error = Assert.Throws<ZlinkStreamException>(() => codec.Encode(header));
        Assert.Equal(ZlinkStreamErrorCode.ValidationFailed, error.Error.Code);
    }

    [Fact]
    public void AsUnreliableAcceptsOnlySendHeaders()
    {
        var request = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(1),
            "ask",
            ZlinkStreamMetadata.Empty
        );

        var error = Assert.Throws<ZlinkStreamException>(() =>
            ZlinkStreamHeaderCodec.AsUnreliable(request, 1, 0)
        );
        Assert.Equal(ZlinkStreamErrorCode.ValidationFailed, error.Error.Code);
    }

    [Fact]
    public void UnreliableKindIsAFrameDecodeErrorOnADatagramConnection()
    {
        var codec = new ZlinkStreamHeaderCodec();
        var unreliable = codec.Encode(
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Unreliable,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.None,
                null,
                "move",
                ZlinkStreamMetadata.Empty,
                Channel: 3
            )
        );
        var send = codec.Encode(
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Send,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.None,
                null,
                "move",
                ZlinkStreamMetadata.Empty
            )
        );

        Assert.True(ZlinkStreamHeaderCodec.IsUnreliableKind(unreliable.Span));
        Assert.False(ZlinkStreamHeaderCodec.IsUnreliableKind(send.Span));
        Assert.False(ZlinkStreamHeaderCodec.IsUnreliableKind(ReadOnlySpan<byte>.Empty));
        ZlinkStreamHeaderCodec.RejectUnreliableOnDatagram(ZlinkStreamMessageKind.Send);
        var error = Assert.Throws<ZlinkStreamException>(() =>
            ZlinkStreamHeaderCodec.RejectUnreliableOnDatagram(ZlinkStreamMessageKind.Unreliable)
        );
        Assert.Equal(ZlinkStreamErrorCode.FrameDecodeFailed, error.Error.Code);
    }

    [Theory]
    [InlineData("seq")]
    [InlineData("compressed")]
    [InlineData("slot-without-generation")]
    [InlineData("generation-without-slot")]
    [InlineData("truncated-fixed-fields")]
    [InlineData("empty-name")]
    [InlineData("reserved-name")]
    [InlineData("trailing-byte")]
    public void UnreliableHeaderDecodeErrorsAreFrameDecodeFailed(string invalid)
    {
        var wire = invalid switch
        {
            "seq" => UnreliableWire(ZlinkStreamHeaderFlags.HasRequestSeq, 0, "move", requestSeq: 1),
            "compressed" => UnreliableWire(ZlinkStreamHeaderFlags.PayloadCompressed, 0, "move"),
            "slot-without-generation" => UnreliableWire(
                ZlinkStreamHeaderFlags.HasActorSlot,
                0,
                "move",
                slot: 2
            ),
            "generation-without-slot" => UnreliableWire(ZlinkStreamHeaderFlags.None, 1, "move"),
            "truncated-fixed-fields" => new byte[]
            {
                ZlinkStreamFlowId.FormatMarker,
                6,
                (byte)ZlinkStreamCodec.Raw,
                0,
                1,
                0,
            },
            "empty-name" => UnreliableWire(ZlinkStreamHeaderFlags.None, 0, ""),
            "reserved-name" => UnreliableWire(ZlinkStreamHeaderFlags.None, 0, "$zlink.x"),
            _ => [.. UnreliableWire(ZlinkStreamHeaderFlags.None, 0, "move"), 0],
        };

        var error = Assert.Throws<ZlinkStreamException>(() =>
            new ZlinkStreamHeaderCodec().Decode(wire)
        );
        Assert.Equal(ZlinkStreamErrorCode.FrameDecodeFailed, error.Error.Code);
    }

    [Fact]
    public void UnreliableHeaderDecodeAcceptsTheWellFormedWire()
    {
        var decoded = new ZlinkStreamHeaderCodec().Decode(
            UnreliableWire(ZlinkStreamHeaderFlags.HasActorSlot, 3, "move", slot: 2, channel: 40)
        );

        Assert.Equal(ZlinkStreamMessageKind.Unreliable, decoded.Kind);
        Assert.Equal((byte)40, decoded.Channel);
        Assert.Equal((ushort)3, decoded.BindingGeneration);
        Assert.Equal((ushort?)2, decoded.ActorSlot);
    }

    [Fact]
    public void KindSevenIsStillAnUnknownKind()
    {
        var wire = UnreliableWire(ZlinkStreamHeaderFlags.None, 0, "move");
        wire[1] = 7;

        var error = Assert.Throws<ZlinkStreamException>(() =>
            new ZlinkStreamHeaderCodec().Decode(wire)
        );
        Assert.Equal(ZlinkStreamErrorCode.FrameDecodeFailed, error.Error.Code);
    }

    private static byte[] UnreliableWire(
        ZlinkStreamHeaderFlags flags,
        ushort generation,
        string name,
        ulong? requestSeq = null,
        ushort? slot = null,
        byte channel = 1
    )
    {
        var bytes = new List<byte>
        {
            ZlinkStreamFlowId.FormatMarker,
            6,
            (byte)ZlinkStreamCodec.Raw,
            (byte)flags,
            channel,
            (byte)(generation >> 8),
            (byte)generation,
        };
        if (requestSeq is { } seq)
        {
            var buffer = new byte[sizeof(ulong)];
            BinaryPrimitives.WriteUInt64BigEndian(buffer, seq);
            bytes.AddRange(buffer);
        }
        var nameBytes = Encoding.UTF8.GetBytes(name);
        bytes.Add((byte)nameBytes.Length);
        bytes.AddRange(nameBytes);
        if (slot is { } actorSlot)
        {
            bytes.Add((byte)(actorSlot >> 8));
            bytes.Add((byte)actorSlot);
        }
        return [.. bytes];
    }
}
