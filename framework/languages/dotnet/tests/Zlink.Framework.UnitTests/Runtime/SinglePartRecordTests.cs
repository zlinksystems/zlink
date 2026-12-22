// SPDX-License-Identifier: Elastic-2.0

using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class SinglePartRecordTests
{
    [Fact]
    public void Service_record_without_payload_has_a_single_framed_head()
    {
        var probe = new Pb.ServiceRecord { LivenessProbe = new() { ProbeId = 1 } };
        using var record = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ZLinkServiceWireCodec.WriteServiceHeadBytes(probe),
            ReadOnlySpan<byte>.Empty
        );
        Assert.Equal("01000000042A020801", Convert.ToHexString(record.AsReadOnlySpan()));
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeWireRecord([record], out var decoded, out _, out _)
        );
        Assert.Equal(1UL, decoded.LivenessProbe.ProbeId);
    }

    [Theory]
    [InlineData("01", false)]
    [InlineData("01000000052A020801", false)]
    [InlineData("FF000000042A020801", false)]
    [InlineData("01000000042A020801", true)]
    public void Service_record_rejects_invalid_framing(string hex, bool multipart)
    {
        using var record = Message.From(Convert.FromHexString(hex));
        using var extra = Message.Allocate(0);
        Assert.False(
            ZLinkServiceWireCodec.TryDecodeWireRecord(
                multipart ? [record, extra] : [record],
                out _,
                out _,
                out _
            )
        );
    }

    [Theory]
    [InlineData("")]
    [InlineData("CAFE")]
    public void Channel_record_has_the_exact_payload_after_the_head(string hex)
    {
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Command,
            "c",
            "m",
            "application/json",
            null,
            null,
            null,
            null,
            null,
            null
        );
        using var body = Message.From(Convert.FromHexString(hex));
        using var head = ZLinkEnvelopeCodec.EncodeHeader(header);
        var parts = ZLinkEnvelopeCodec.EncodeChannelRecord(header, body, typeof(Message), null);
        try
        {
            var record = Assert.Single(parts).AsReadOnlySpan();
            Assert.Equal(2, record[0]);
            Assert.Equal(
                head.Size,
                System.Buffers.Binary.BinaryPrimitives.ReadInt32BigEndian(record[1..])
            );
            Assert.True(head.AsReadOnlySpan().SequenceEqual(record.Slice(5, head.Size)));
            Assert.Equal(hex, Convert.ToHexString(record[(5 + head.Size)..]));
            var decoded = ZLinkEnvelopeCodec.DecodeChannelRecord(parts);
            Assert.Equal(header, ZLinkEnvelopeCodec.DecodeHeader(decoded));
            Assert.Equal(hex, Convert.ToHexString(decoded.GetSpan(1)));
        }
        finally
        {
            foreach (var part in parts)
                part.Dispose();
        }
    }

    [Theory]
    [InlineData("", true, true)]
    [InlineData("CAFE", true, true)]
    [InlineData("", false, false)]
    [InlineData("CAFE", false, false)]
    public void Service_record_payload_presence_comes_from_the_descriptor(
        string hex,
        bool hasDescriptor,
        bool valid
    )
    {
        var wire = new Pb.ServiceRecord
        {
            NodeSend = new()
            {
                PayloadDescriptor = hasDescriptor
                    ? ZLinkServiceWireCodec.FrameworkMultipartDescriptor()
                    : null,
            },
        };
        using var record = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ZLinkServiceWireCodec.WriteServiceHeadBytes(wire),
            Convert.FromHexString(hex)
        );
        var accepted = ZLinkServiceWireCodec.TryDecodeWireRecord(
            [record],
            out var decoded,
            out var view,
            out _
        );
        Assert.Equal(valid, accepted);
        Assert.Equal(wire, decoded);
        Assert.Equal(hex, Convert.ToHexString(view.Payload));
        if (accepted)
            Assert.NotNull(decoded.NodeSend.PayloadDescriptor);
    }
}
