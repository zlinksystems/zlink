using Google.Protobuf;
using ProtoChannelHeader = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelHeader;
using ProtoChannelKind = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelKind;
using ProtoFlowOrigin = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.FlowOrigin;
using ProtoMetadataEntry = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.MetadataEntry;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class EnvelopeCodecWireParityTests
{
    private const string FlowId = "0192f3a0-7b1c-7def-8123-456789abcdef";

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    public void Header_matches_generated_protobuf_with_and_without_prepared_prefix(int kind)
    {
        var prepared = new ZLinkEnvelopeCodec.PreparedEncoding();
        foreach (var empty in new[] { false, true })
        {
            for (var mask = 0; mask < 256; mask++)
            {
                var text = empty ? string.Empty : "한글😀";
                var expected = new ProtoChannelHeader
                {
                    Kind = (ProtoChannelKind)kind,
                    ChannelName = empty ? string.Empty : "채널",
                    MessageName = empty ? string.Empty : "packet",
                    ContentType = empty ? string.Empty : "application/x-protobuf",
                };
                if ((mask & 1) != 0)
                    expected.CorrelationId = "correlation";
                if ((mask & 2) != 0)
                    expected.Deadline = text;
                if ((mask & 4) != 0)
                    expected.ErrorCode = text;
                if ((mask & 8) != 0)
                    expected.ErrorMessage = text;
                if ((mask & 16) != 0)
                {
                    expected.FlowId = FlowId;
                    expected.FlowOrigin = (ProtoFlowOrigin)(1 + mask % 4);
                }
                if ((mask & 32) != 0)
                    expected.Source = text;
                if ((mask & 64) != 0)
                    expected.Topic = text;
                var metadata = new Dictionary<string, string>
                {
                    ["\U00010000"] = "supplementary",
                    ["\uE000"] = "private-use",
                    ["z"] = new string('x', 130),
                    ["a"] = string.Empty,
                };
                if ((mask & 128) != 0)
                {
                    // This order differs from UTF-16 ordinal order for the last two keys.
                    expected.Metadata.Add(new ProtoMetadataEntry { Key = "a" });
                    expected.Metadata.Add(
                        new ProtoMetadataEntry { Key = "z", Value = metadata["z"] }
                    );
                    expected.Metadata.Add(
                        new ProtoMetadataEntry { Key = "\uE000", Value = metadata["\uE000"] }
                    );
                    expected.Metadata.Add(
                        new ProtoMetadataEntry
                        {
                            Key = "\U00010000",
                            Value = metadata["\U00010000"],
                        }
                    );
                }
                var header = new ZLinkEnvelopeHeader(
                    (ZLinkMessageKind)kind,
                    expected.ChannelName,
                    expected.MessageName,
                    "application/json",
                    expected.HasCorrelationId ? expected.CorrelationId : null,
                    null,
                    expected.HasTopic ? expected.Topic : null,
                    expected.HasErrorCode ? expected.ErrorCode : null,
                    expected.HasErrorMessage ? expected.ErrorMessage : null,
                    expected.HasSource ? expected.Source : null
                )
                {
                    DeadlineText = expected.HasDeadline ? expected.Deadline : null,
                    FlowId = expected.HasFlowId ? expected.FlowId : null,
                    FlowOrigin = expected.HasFlowOrigin
                        ? (ZLinkFlowOrigin)(int)expected.FlowOrigin
                        : null,
                    Metadata = (mask & 128) != 0 ? metadata : null,
                };
                var bytes = expected.ToByteArray();
                using var plain = ZLinkEnvelopeCodec.EncodeHeader(header, expected.ContentType);
                Assert.Equal(bytes, plain.ToArray());
                Assert.Equal(expected, ProtoChannelHeader.Parser.ParseFrom(plain.AsReadOnlySpan()));
                var cachedHeader = header with { Encoding = prepared };
                using var first = ZLinkEnvelopeCodec.EncodeHeader(
                    cachedHeader,
                    expected.ContentType
                );
                var prefix = prepared.Find(cachedHeader, expected.ContentType);
                Assert.NotNull(prefix);
                using var second = ZLinkEnvelopeCodec.EncodeHeader(
                    cachedHeader,
                    expected.ContentType
                );
                Assert.Same(prefix, prepared.Find(cachedHeader, expected.ContentType));
                Assert.Equal(bytes, first.ToArray());
                Assert.Equal(bytes, second.ToArray());
                AssertDecoded(expected, ZLinkEnvelopeCodec.DecodeHeader(bytes, validateFlow: true));
                AssertDecoded(
                    expected,
                    ZLinkEnvelopeCodec.DecodeHeader(bytes, validateFlow: false),
                    false
                );
            }
        }
    }

    [Fact]
    public void Wire_defaults_and_optional_presence_match_generated_protobuf()
    {
        var header = new ZLinkEnvelopeHeader(0, "", "", "", "", null, "", "", "", "")
        {
            DeadlineText = "",
            FlowId = "",
            FlowOrigin = (ZLinkFlowOrigin)0,
            Metadata = new Dictionary<string, string> { [""] = "" },
        };
        var proto = new ProtoChannelHeader
        {
            CorrelationId = "",
            Deadline = "",
            ErrorCode = "",
            ErrorMessage = "",
            FlowId = "",
            FlowOrigin = (ProtoFlowOrigin)0,
            Source = "",
            Topic = "",
        };
        proto.Metadata.Add(new ProtoMetadataEntry());
        // Exercise wire encoding independently of the semantic header validation.
        var prefix = new ZLinkEnvelopeCodec.PreparedEncoding().Encode(header, header.ContentType);
        Assert.Empty(prefix);
        foreach (var preparedPrefix in new byte[]?[] { null, prefix })
        {
            var encoded = new ZLinkEnvelopeCodec.EncodedHeader(
                header,
                header.ContentType,
                header.FlowId,
                header.FlowOrigin,
                preparedPrefix
            );
            var bytes = new byte[encoded.Size];
            encoded.WriteTo(bytes);
            Assert.Equal(proto.ToByteArray(), bytes);
        }

        proto.Kind = (ProtoChannelKind)1;
        proto.ClearCorrelationId();
        proto.Metadata.Clear();
        Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
            ZLinkEnvelopeCodec.DecodeHeader(proto.ToByteArray(), true)
        );
        AssertDecoded(proto, ZLinkEnvelopeCodec.DecodeHeader(proto.ToByteArray(), false), false);
        proto.ClearFlowId();
        proto.ClearFlowOrigin();
        proto.CorrelationId = "";
        Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
            ZLinkEnvelopeCodec.DecodeHeader(proto.ToByteArray(), false)
        );
        Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
            ZLinkEnvelopeCodec.EncodeHeader(header)
        );
    }

    [Fact]
    public void Unknown_fields_and_repeated_singular_fields_follow_protobuf_rules()
    {
        var bytes = Convert.FromHexString(
            "080112036f6c6412036e6577"
                + // Last channel_name wins.
                "2801"
                + // Known field number with a different wire type is unknown.
                "8001960189010102030405060708920102fffe9d0101020304a001ffffffffffffffffff01"
                + // Unknown wire types 0, 1, 2, 5.
                "6a080a016b1201761801" // Metadata entry with an unknown field.
        );
        var expected = ProtoChannelHeader.Parser.ParseFrom(bytes);
        AssertDecoded(expected, ZLinkEnvelopeCodec.DecodeHeader(bytes, true));
    }

    [Fact]
    public void Duplicate_metadata_keys_are_rejected()
    {
        var proto = new ProtoChannelHeader { Kind = (ProtoChannelKind)1 };
        proto.Metadata.Add(new ProtoMetadataEntry { Key = "key", Value = "first" });
        proto.Metadata.Add(new ProtoMetadataEntry { Key = "key", Value = "second" });
        var error = Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
            ZLinkEnvelopeCodec.DecodeHeader(proto.ToByteArray(), true)
        );
        Assert.Contains("duplicate", error.Message);
        Assert.Equal("first", error.Header.Metadata!["key"]);
    }

    [Theory]
    [InlineData("00")]
    [InlineData("12")]
    [InlineData("120261")]
    [InlineData("1201ff")]
    [InlineData("12ffffffff0f")]
    [InlineData("088080808080808080808000")]
    [InlineData("0880808080808080808002")]
    [InlineData("8001")]
    [InlineData("89010102")]
    [InlineData("9201030102")]
    [InlineData("9d0101")]
    [InlineData("8301")]
    [InlineData("8401")]
    [InlineData("8601")]
    [InlineData("8701")]
    [InlineData("6a030a0261")]
    [InlineData("6a030a01ff")]
    [InlineData("4a01ff")]
    public void Invalid_headers_raise_protocol_errors_even_without_flow_validation(string hex)
    {
        var bytes = Convert.FromHexString("0801" + hex);
        foreach (var validateFlow in new[] { true, false })
        {
            var error = Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
                ZLinkEnvelopeCodec.DecodeHeader(bytes, validateFlow)
            );
            Assert.Equal(ZLinkMessageKind.Command, error.Header.Kind);
            Assert.Equal(string.Empty, error.Header.ChannelName);
        }
    }

    private static void AssertDecoded(
        ProtoChannelHeader expected,
        ZLinkEnvelopeHeader actual,
        bool validateFlow = true
    )
    {
        Assert.Equal((int)expected.Kind, (int)actual.Kind);
        Assert.Equal(expected.ChannelName, actual.ChannelName);
        Assert.Equal(expected.MessageName, actual.MessageName);
        Assert.Equal(expected.ContentType, actual.ContentType);
        Assert.Equal(
            expected.HasCorrelationId ? expected.CorrelationId : null,
            actual.CorrelationId
        );
        Assert.Equal(expected.HasDeadline ? expected.Deadline : null, actual.DeadlineText);
        Assert.Equal(expected.HasErrorCode ? expected.ErrorCode : null, actual.ErrorCode);
        Assert.Equal(expected.HasErrorMessage ? expected.ErrorMessage : null, actual.ErrorMessage);
        Assert.Equal(validateFlow && expected.HasFlowId ? expected.FlowId : null, actual.FlowId);
        Assert.Equal(
            validateFlow && expected.HasFlowOrigin ? (int?)expected.FlowOrigin : null,
            (int?)actual.FlowOrigin
        );
        Assert.Equal(expected.HasSource ? expected.Source : null, actual.Source);
        Assert.Equal(expected.HasTopic ? expected.Topic : null, actual.Topic);
        Assert.Null(actual.Deadline);
        if (expected.Metadata.Count == 0)
            Assert.Null(actual.Metadata);
        else
        {
            Assert.NotNull(actual.Metadata);
            Assert.Equal(expected.Metadata.Count, actual.Metadata.Count);
            foreach (var entry in expected.Metadata)
                Assert.Equal(entry.Value, actual.Metadata[entry.Key]);
        }
    }
}
