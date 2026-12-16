using System.Text;
using Google.Protobuf;
using Zlink.Framework.Runtime.Protocol.ChannelHeaderV1;
using Zlink.Framework.Runtime.Service;
using Command = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ApplicationMetadataSizeTests
{
    [Theory]
    [InlineData(1018, false, 1027)]
    [InlineData(1009, true, 1024)]
    [InlineData(1010, true, 1025)]
    public void Field_13_size_controls_outbound_and_inbound_metadata(
        int valueLength,
        bool includeEmptyValue,
        int expectedSize
    )
    {
        var values = new Dictionary<string, string> { ["k"] = new('v', valueLength) };
        if (includeEmptyValue)
            values.Add("é", string.Empty);

        Assert.True(
            values.Sum(pair =>
                Encoding.UTF8.GetByteCount(pair.Key) + Encoding.UTF8.GetByteCount(pair.Value)
            ) <= 1024
        );

        var proto = new ChannelHeader
        {
            Kind = ChannelKind.Command,
            ChannelName = "route",
            MessageName = "event",
            ContentType = ZLinkEnvelopeCodec.DefaultContentType,
        };
        var sizeWithoutMetadata = proto.CalculateSize();
        foreach (var (key, value) in values)
            proto.Metadata.Add(new MetadataEntry { Key = key, Value = value });
        Assert.Equal(expectedSize, proto.CalculateSize() - sizeWithoutMetadata);

        var call = new ZLinkCallMetadata();
        foreach (var (key, value) in values)
            call.Set(key, value);
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Command,
            proto.ChannelName,
            proto.MessageName,
            proto.ContentType,
            null,
            null,
            null,
            null,
            null,
            null
        )
        {
            Metadata = call.Snapshot().Values,
        };
        using var receivedHeader = Message.From(proto.ToByteArray());
        var inbound = new Pb.ServiceRecord
        {
            NodeSend = new()
            {
                Metadata = new(),
                PayloadDescriptor = new() { PacketName = "Ping", ContentType = "application/json" },
            },
        };
        foreach (var (key, value) in values)
            inbound.NodeSend.Metadata.Items.Add(new Pb.MetadataEntry { Key = key, Value = value });
        var receivedFrame = inbound.ToByteArray();

        if (expectedSize == 1024)
        {
            Assert.Multiple(
                () =>
                {
                    var head = ZLinkServiceWireCodec.EncodeApplicationRecord(
                        Command.NodeSend,
                        0,
                        null,
                        call.Encode(),
                        payloadBytes: 0
                    );
                    Assert.Equal(
                        inbound.NodeSend.Metadata,
                        Pb.ServiceRecord.Parser.ParseFrom(head).NodeSend.Metadata
                    );
                },
                () =>
                {
                    using var encoded = ZLinkEnvelopeCodec.EncodeHeader(header);
                    Assert.Equal(proto.ToByteArray(), encoded.AsReadOnlySpan().ToArray());
                },
                () =>
                    Assert.Equal(values, ZLinkEnvelopeCodec.DecodeHeader(receivedHeader).Metadata),
                () =>
                {
                    Assert.True(
                        ZLinkServiceWireCodec.TryDecodeServiceRecord(
                            receivedFrame,
                            2,
                            out var record,
                            out _,
                            payloadBytes: 0
                        )
                    );
                    Assert.Equal(
                        values,
                        ZLinkMeshMetadataCodec.ProjectWireMetadata(record.NodeSend.Metadata).Values
                    );
                },
                () => ZLinkMeshMetadataCodec.ValidateWireMetadata(inbound.NodeSend.Metadata)
            );
        }
        else
        {
            Assert.Multiple(
                () =>
                    Assert.Throws<ArgumentException>(() =>
                        ZLinkServiceWireCodec.EncodeApplicationRecord(
                            Command.NodeSend,
                            0,
                            null,
                            call.Encode(),
                            payloadBytes: 0
                        )
                    ),
                () =>
                    Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
                        ZLinkEnvelopeCodec.EncodeHeader(header)
                    ),
                () =>
                    Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
                        ZLinkEnvelopeCodec.DecodeHeader(receivedHeader)
                    ),
                () =>
                    Assert.False(
                        ZLinkServiceWireCodec.TryDecodeServiceRecord(
                            receivedFrame,
                            2,
                            out _,
                            out _,
                            payloadBytes: 0
                        )
                    ),
                () =>
                    Assert.Throws<ArgumentException>(() =>
                        ZLinkMeshMetadataCodec.ValidateWireMetadata(inbound.NodeSend.Metadata)
                    )
            );
        }
    }

    // The command heads were encoded independently with protoc. Malformed framing
    // is exercised by truncating or extending the independent valid head.
    [Theory]
    [InlineData("8201220a080a060a016b12017612160a02503112106170706c69636174696f6e2f6a736f6e", true)]
    [InlineData(
        "8201280a0e0a050a016b12000a050a016b120012160a02503112106170706c69636174696f6e2f6a736f6e",
        false
    )]
    [InlineData("8201210a070a050a0100120012160a02503112106170706c69636174696f6e2f6a736f6e", false)]
    [InlineData(
        "8201220a080a060a016b1201ff12160a02503112106170706c69636174696f6e2f6a736f6e",
        false
    )]
    [InlineData("8201220a080a060a016b12", false)]
    [InlineData(
        "8201220a080a060a016b12017612160a02503112106170706c69636174696f6e2f6a736f6e00",
        false
    )]
    [InlineData("0200", false)]
    [InlineData("82011812160a02503112106170706c69636174696f6e2f6a736f6e", true)]
    public void Application_ingress_enforces_metadata_and_record_framing(string hex, bool valid)
    {
        Assert.Equal(
            valid,
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                Convert.FromHexString(hex),
                2,
                out _,
                out _,
                payloadBytes: 0
            )
        );
    }
}
