using System.Text;
using Google.Protobuf;
using Zlink.Framework.Runtime.Messaging;
using ProtoChannelHeader = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelHeader;
using ProtoChannelKind = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelKind;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class DotnetHotPathCodecTests
{
    private sealed record Base64Payload(string Data);

    [Fact]
    public void FrameworkPayload_serializes_base64_plus_without_html_escaping_and_round_trips()
    {
        var input = new Base64Payload("abc+def/ghi=");

        var jsonBytes = ZLinkFrameworkJsonPayloadCodec.Serialize(input);
        var jsonText = Encoding.UTF8.GetString(jsonBytes);

        Assert.DoesNotContain("\\u002B", jsonText, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("abc+def/ghi=", jsonText, StringComparison.Ordinal);

        var decoded = ZLinkFrameworkJsonPayloadCodec.Deserialize<Base64Payload>(jsonBytes);
        Assert.Equal(input, decoded);

        using var pooled = ZLinkFrameworkJsonPayloadCodec.SerializePooled(
            input,
            typeof(Base64Payload)
        );
        var pooledText = Encoding.UTF8.GetString(pooled.WrittenSpan);

        Assert.DoesNotContain("\\u002B", pooledText, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("abc+def/ghi=", pooledText, StringComparison.Ordinal);
        Assert.Equal(
            input,
            ZLinkFrameworkJsonPayloadCodec.Deserialize<Base64Payload>(pooled.WrittenSpan)
        );
    }

    [Fact]
    public void EncodeChannelRecordMessage_prefix_only_matches_proto_bytes_and_round_trips()
    {
        var encoding = new ZLinkEnvelopeCodec.PreparedEncoding();
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Command,
            "orders",
            "place",
            ZLinkEnvelopeCodec.DefaultContentType,
            null,
            null,
            null,
            null,
            null
        )
        {
            Encoding = encoding,
        };
        var expected = new ProtoChannelHeader
        {
            Kind = ProtoChannelKind.Command,
            ChannelName = "orders",
            MessageName = "place",
            ContentType = ZLinkEnvelopeCodec.DefaultContentType,
        }.ToByteArray();

        // First call populates PreparedEncoding prefix; second call hits the prefix-only fast path.
        for (var i = 0; i < 2; i++)
        {
            using var record = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
                header,
                null,
                null,
                null
            );
            var actualBytes = ZLinkEnvelopeCodec.DecodeChannelRecord(record).GetSpan(0).ToArray();

            Assert.Equal(expected, actualBytes);

            var decoded = ZLinkEnvelopeCodec.DecodeHeader(actualBytes, validateFlow: true);
            Assert.Equal(ZLinkMessageKind.Command, decoded.Kind);
            Assert.Equal("orders", decoded.ChannelName);
            Assert.Equal("place", decoded.MessageName);
            Assert.Equal(ZLinkEnvelopeCodec.DefaultContentType, decoded.ContentType);
            Assert.Null(decoded.CorrelationId);
            Assert.Null(decoded.DeadlineText);
            Assert.Null(decoded.Topic);
            Assert.Null(decoded.ErrorCode);
            Assert.Null(decoded.ErrorMessage);
            Assert.Null(decoded.Source);
            Assert.Null(decoded.FlowId);
            Assert.Null(decoded.FlowOrigin);
            Assert.Null(decoded.Metadata);
        }
    }

    [Theory]
    [InlineData("a")]
    [InlineData("req-1234567890abcdef")]
    [InlineData("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")]
    public void EncodeChannelRecordMessage_prefix_with_correlation_id_matches_proto_bytes_and_round_trips(
        string correlationId
    )
    {
        var encoding = new ZLinkEnvelopeCodec.PreparedEncoding();
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Response,
            "orders",
            "place",
            ZLinkEnvelopeCodec.DefaultContentType,
            correlationId,
            null,
            null,
            null,
            null
        )
        {
            Encoding = encoding,
        };
        var expected = new ProtoChannelHeader
        {
            Kind = ProtoChannelKind.Response,
            ChannelName = "orders",
            MessageName = "place",
            ContentType = ZLinkEnvelopeCodec.DefaultContentType,
            CorrelationId = correlationId,
        }.ToByteArray();

        // First call populates PreparedEncoding prefix; second call hits the direct correlationId path.
        for (var i = 0; i < 2; i++)
        {
            using var record = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
                header,
                null,
                null,
                null
            );
            var actualBytes = ZLinkEnvelopeCodec.DecodeChannelRecord(record).GetSpan(0).ToArray();

            Assert.Equal(expected, actualBytes);

            var decoded = ZLinkEnvelopeCodec.DecodeHeader(actualBytes, validateFlow: true);
            Assert.Equal(ZLinkMessageKind.Response, decoded.Kind);
            Assert.Equal("orders", decoded.ChannelName);
            Assert.Equal("place", decoded.MessageName);
            Assert.Equal(ZLinkEnvelopeCodec.DefaultContentType, decoded.ContentType);
            Assert.Equal(correlationId, decoded.CorrelationId);
            Assert.Null(decoded.DeadlineText);
            Assert.Null(decoded.Topic);
            Assert.Null(decoded.ErrorCode);
            Assert.Null(decoded.ErrorMessage);
            Assert.Null(decoded.Source);
            Assert.Null(decoded.FlowId);
            Assert.Null(decoded.FlowOrigin);
            Assert.Null(decoded.Metadata);
        }
    }

    [Fact]
    public void EncodeChannelRecordMessage_with_error_fields_matches_proto_bytes_on_warm_prefix()
    {
        var encoding = new ZLinkEnvelopeCodec.PreparedEncoding();
        var warmHeader = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Error,
            "orders",
            "place",
            ZLinkEnvelopeCodec.DefaultContentType,
            null,
            null,
            null,
            null,
            null
        )
        {
            Encoding = encoding,
        };
        using (ZLinkEnvelopeCodec.EncodeChannelRecordMessage(warmHeader, null, null, null)) { }

        var errorHeader = warmHeader with
        {
            CorrelationId = "err-corr-1",
            ErrorCode = "E_FAIL",
            ErrorMessage = "failed",
        };
        var expected = new ProtoChannelHeader
        {
            Kind = ProtoChannelKind.Error,
            ChannelName = "orders",
            MessageName = "place",
            ContentType = ZLinkEnvelopeCodec.DefaultContentType,
            CorrelationId = "err-corr-1",
            ErrorCode = "E_FAIL",
            ErrorMessage = "failed",
        }.ToByteArray();

        using var record = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
            errorHeader,
            null,
            null,
            null
        );
        var actualBytes = ZLinkEnvelopeCodec.DecodeChannelRecord(record).GetSpan(0).ToArray();

        Assert.Equal(expected, actualBytes);

        var decoded = ZLinkEnvelopeCodec.DecodeHeader(actualBytes, validateFlow: true);
        Assert.Equal(ZLinkMessageKind.Error, decoded.Kind);
        Assert.Equal("err-corr-1", decoded.CorrelationId);
        Assert.Equal("E_FAIL", decoded.ErrorCode);
        Assert.Equal("failed", decoded.ErrorMessage);
    }
}
