using System.Text;
using Google.Protobuf;
using Microsoft.Extensions.Logging.Abstractions;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Handlers;
using Zlink.Framework.Runtime.Messaging;
using ProtoChannelHeader = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelHeader;
using ProtoChannelKind = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelKind;
using ProtoFlowOrigin = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.FlowOrigin;
using ProtoMetadataEntry = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.MetadataEntry;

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

    [Theory]
    [InlineData((int)ProtoChannelKind.Command, "orders", "place", "application/json", null)]
    [InlineData((int)ProtoChannelKind.Request, "orders", "get", "application/json", "req-1")]
    [InlineData(
        (int)ProtoChannelKind.Response,
        "orders",
        "",
        "application/octet-stream",
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    )]
    [InlineData((int)ProtoChannelKind.Command, "채널", "주문-생성", "application/json", null)]
    public void DecodeHeader_fast_path_matches_protobuf_parser_for_all_fields(
        int kind,
        string channelName,
        string messageName,
        string contentType,
        string? correlationId
    )
    {
        var proto = new ProtoChannelHeader
        {
            Kind = (ProtoChannelKind)kind,
            ChannelName = channelName,
            MessageName = messageName,
            ContentType = contentType,
        };
        if (correlationId is not null)
            proto.CorrelationId = correlationId;

        var bytes = proto.ToByteArray();
        var parsed = ProtoChannelHeader.Parser.ParseFrom(bytes);
        var decoded = ZLinkEnvelopeCodec.DecodeHeader(bytes, validateFlow: true);

        Assert.Equal((ZLinkMessageKind)(int)parsed.Kind, decoded.Kind);
        Assert.Equal(parsed.ChannelName, decoded.ChannelName);
        Assert.Equal(parsed.MessageName, decoded.MessageName);
        Assert.Equal(parsed.ContentType, decoded.ContentType);
        Assert.Equal(parsed.HasCorrelationId ? parsed.CorrelationId : null, decoded.CorrelationId);
        Assert.Null(decoded.DeadlineText);
        Assert.Null(decoded.Topic);
        Assert.Null(decoded.ErrorCode);
        Assert.Null(decoded.ErrorMessage);
        Assert.Null(decoded.Source);
        Assert.Null(decoded.FlowId);
        Assert.Null(decoded.FlowOrigin);
        Assert.Null(decoded.Metadata);
    }

    [Fact]
    public void DecodeHeader_falls_back_for_extended_unknown_and_truncated_headers()
    {
        var withMetadata = new ProtoChannelHeader
        {
            Kind = ProtoChannelKind.Command,
            ChannelName = "orders",
            MessageName = "place",
            ContentType = ZLinkEnvelopeCodec.DefaultContentType,
        };
        withMetadata.Metadata.Add(new ProtoMetadataEntry { Key = "k", Value = "v" });
        var metaDecoded = ZLinkEnvelopeCodec.DecodeHeader(
            withMetadata.ToByteArray(),
            validateFlow: true
        );
        Assert.Equal("v", Assert.Contains("k", metaDecoded.Metadata!));

        var withDeadline = new ProtoChannelHeader
        {
            Kind = ProtoChannelKind.Request,
            ChannelName = "orders",
            MessageName = "place",
            ContentType = ZLinkEnvelopeCodec.DefaultContentType,
            CorrelationId = "c-1",
            Deadline = "2026-12-21T00:00:00+00:00",
        };
        var deadlineDecoded = ZLinkEnvelopeCodec.DecodeHeader(
            withDeadline.ToByteArray(),
            validateFlow: true
        );
        Assert.Equal("2026-12-21T00:00:00+00:00", deadlineDecoded.DeadlineText);

        var withFlow = new ProtoChannelHeader
        {
            Kind = ProtoChannelKind.Command,
            ChannelName = "orders",
            MessageName = "place",
            ContentType = ZLinkEnvelopeCodec.DefaultContentType,
            FlowId = "0196f7c2-4cb4-7cc8-89d4-2d6aee6fca2d",
            FlowOrigin = ProtoFlowOrigin.Inbound,
        };
        var flowDecoded = ZLinkEnvelopeCodec.DecodeHeader(
            withFlow.ToByteArray(),
            validateFlow: true
        );
        Assert.Equal("0196f7c2-4cb4-7cc8-89d4-2d6aee6fca2d", flowDecoded.FlowId);
        Assert.Equal(ZLinkFlowOrigin.Inbound, flowDecoded.FlowOrigin);

        var withError = new ProtoChannelHeader
        {
            Kind = ProtoChannelKind.Error,
            ChannelName = "orders",
            MessageName = "place",
            ContentType = ZLinkEnvelopeCodec.DefaultContentType,
            CorrelationId = "e-1",
            ErrorCode = "E_BAD",
            ErrorMessage = "bad input",
        };
        var errorDecoded = ZLinkEnvelopeCodec.DecodeHeader(
            withError.ToByteArray(),
            validateFlow: true
        );
        Assert.Equal("E_BAD", errorDecoded.ErrorCode);
        Assert.Equal("bad input", errorDecoded.ErrorMessage);

        // Unknown field (field 14, varint 1) must fall back and still decode known fields.
        var baseBytes = new ProtoChannelHeader
        {
            Kind = ProtoChannelKind.Command,
            ChannelName = "orders",
            MessageName = "place",
            ContentType = ZLinkEnvelopeCodec.DefaultContentType,
        }.ToByteArray();
        var withUnknown = baseBytes.Concat(new byte[] { (14 << 3) | 0, 1 }).ToArray();
        var unknownDecoded = ZLinkEnvelopeCodec.DecodeHeader(withUnknown, validateFlow: true);
        Assert.Equal("orders", unknownDecoded.ChannelName);
        Assert.Equal("place", unknownDecoded.MessageName);

        // Truncated bytes must fall back and raise ZLinkEnvelopeProtocolException.
        var truncated = baseBytes[..^2];
        Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
            ZLinkEnvelopeCodec.DecodeHeader(truncated, validateFlow: true)
        );
    }

    [Fact]
    public void ChannelCommandDispatchPipeline_completes_synchronously_as_ValueTask()
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Off);
        var errors = new ZLinkDispatchErrorReporter(
            registration.DispatchOptions,
            NullLogger.Instance
        );
        var groups = new HashSet<string>(StringComparer.Ordinal);
        var pipeline = new ZLinkChannelCommandDispatchPipeline(
            null,
            new ZLinkHandlerRegistry([]),
            null!,
            _ => groups,
            errors,
            registration.Codecs
        );
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Command,
            "orders",
            "missing",
            ZLinkEnvelopeCodec.DefaultContentType,
            null,
            null,
            null,
            null,
            null
        );

        ValueTask result = pipeline.DispatchAsync(
            "orders",
            default(ZLinkMultipartPayloadView),
            header,
            CancellationToken.None
        );

        Assert.True(result.IsCompletedSuccessfully);
    }
}
