using Google.Protobuf;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Runtime.Codecs;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class EnvelopeCodecTests
{
    [Fact]
    public void Off_decode_drops_flow_fields_without_changing_protocol_correlation()
    {
        var proto = new Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelHeader
        {
            Kind = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelKind.Request,
            ChannelName = "route",
            MessageName = "request",
            ContentType = "application/json",
            CorrelationId = "request-correlation",
            FlowId = "not-a-uuid",
        };
        using var input = Message.From(proto.ToByteArray());

        var decoded = ZLinkEnvelopeCodec.DecodeHeader(input, validateFlow: false);

        Assert.Null(decoded.FlowId);
        Assert.Null(decoded.FlowOrigin);
        Assert.Equal("request-correlation", decoded.CorrelationId);
    }

    [Theory]
    [InlineData((int)ZLinkMessageKind.Command)]
    [InlineData((int)ZLinkMessageKind.Publish)]
    public void One_way_envelope_keeps_correlation_absent(int kindValue)
    {
        var kind = (ZLinkMessageKind)kindValue;
        using var encoded = ZLinkEnvelopeCodec.EncodeHeader(
            new ZLinkEnvelopeHeader(
                kind,
                "route",
                "event",
                ZLinkEnvelopeCodec.DefaultContentType,
                null,
                null,
                null,
                null,
                null
            )
        );

        var decoded = ZLinkEnvelopeCodec.DecodeHeader(encoded);

        Assert.Null(decoded.CorrelationId);
    }

    [Theory]
    [InlineData((int)ZLinkMessageKind.Response)]
    [InlineData((int)ZLinkMessageKind.Error)]
    public void Client_call_envelope_rejects_reply_kinds(int kindValue)
    {
        var kind = (ZLinkMessageKind)kindValue;
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ZLinkClientCallCodec.CreateEnvelope(TimeProvider.System, kind, "route", "message")
        );
    }

    [Fact]
    public void Message_metadata_owns_an_immutable_snapshot()
    {
        var values = new Dictionary<string, string> { ["tenant"] = "before" };
        var metadata = new Zlink.Framework.Contracts.Streams.ZLinkMessageMetadata(values);
        values["tenant"] = "after";

        Assert.Equal("before", metadata.Find("tenant"));
        Assert.Throws<NotSupportedException>(() =>
            ((IDictionary<string, string>)metadata.Values)["tenant"] = "changed"
        );
    }

    [Fact]
    public void Decode_accepts_non_spec_error_fields_and_deadline_text()
    {
        var proto = new Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelHeader
        {
            Kind = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelKind.Request,
            ChannelName = "route",
            MessageName = "request",
            ContentType = "application/json",
            Deadline = "not-a-date",
            ErrorMessage = "peer field",
        };
        using var input = Message.From(proto.ToByteArray());

        var decoded = ZLinkEnvelopeCodec.DecodeHeader(input);

        Assert.Equal("not-a-date", decoded.DeadlineText);
        Assert.Null(decoded.Deadline);
        Assert.Equal("peer field", decoded.ErrorMessage);
    }

    [Fact]
    public void Encode_rejects_unpaired_surrogate_in_header_metadata()
    {
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Request,
            "route",
            "request",
            "application/json",
            "correlation",
            null,
            null,
            null,
            null
        )
        {
            Metadata = new Dictionary<string, string> { ["key"] = "\uD800" },
        };

        Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
            ZLinkEnvelopeCodec.EncodeHeader(header)
        );
    }

    [Theory]
    [InlineData(0L, "2030-01-02T03:04:05+02:00")]
    [InlineData(1L, "2030-01-02T03:04:05.0000001+02:00")]
    [InlineData(1_230_000L, "2030-01-02T03:04:05.123+02:00")]
    public void Deadline_encoding_trims_only_trailing_fractional_zeroes(long ticks, string expected)
    {
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Request,
            "route",
            "request",
            "application/json",
            "correlation",
            new DateTimeOffset(2030, 1, 2, 3, 4, 5, TimeSpan.FromHours(2)).AddTicks(ticks),
            null,
            null,
            null
        );

        using var encoded = ZLinkEnvelopeCodec.EncodeHeader(header);
        var parsed =
            Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelHeader.Parser.ParseFrom(
                encoded.AsReadOnlySpan()
            );

        Assert.Equal(expected, parsed.Deadline);
    }

    [Fact]
    public void DecodeBody_Returns_Message_When_BodyType_Is_Message()
    {
        using var body = Message.From("raw-join-request");

        var decoded = ZLinkEnvelopeCodec.DecodeBody(
            body,
            typeof(Message),
            ZLinkEnvelopeCodec.DefaultContentType,
            null
        );

        Assert.Same(body, decoded);
    }

    [Fact]
    public void DecodeBody_Rejects_Unregistered_NonJson_ContentType_Before_Json_Decode()
    {
        using var body = Message.From("""{"Value":"valid-json"}""");

        var exception = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkEnvelopeCodec.DecodeBody(
                body,
                typeof(object),
                "application/x-unregistered",
                new ZLinkCodecRegistryBuilder()
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, exception.Kind);
        Assert.Null(exception.InnerException);
    }

    [Fact]
    public void EncodeBody_Copies_Message_When_BodyType_Is_Message()
    {
        using var body = Message.From("raw-join-reply");
        using var encoded = ZLinkEnvelopeCodec.EncodeBody(body, typeof(Message), null);

        Assert.NotSame(body, encoded);
        Assert.Equal(body.ToArray(), encoded.ToArray());
    }

    [Fact]
    public void BoundSessionBindPacketName_Can_Be_Encoded_As_Stream_Send()
    {
        Assert.False(
            ZLinkRemoteActorJoinPackets.BoundSessionBindPacketName.StartsWith(
                "__zlink.",
                StringComparison.Ordinal
            )
        );

        var encoded = ZLinkStreamHeaderCodec.Encode(
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Send,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.None,
                null,
                ZLinkRemoteActorJoinPackets.BoundSessionBindPacketName,
                ZlinkStreamMetadata.Empty
            )
        );

        Assert.False(encoded.IsEmpty);
    }

    [Theory]
    [InlineData("internal_failure", ZLinkFrameworkErrorKind.InternalFailure)]
    [InlineData("definitely_unknown", ZLinkFrameworkErrorKind.ProtocolError)]
    [InlineData(nameof(InvalidOperationException), ZLinkFrameworkErrorKind.ProtocolError)]
    [InlineData(nameof(OperationCanceledException), ZLinkFrameworkErrorKind.ProtocolError)]
    [InlineData(nameof(TaskCanceledException), ZLinkFrameworkErrorKind.ProtocolError)]
    [InlineData("ZLinkActorHandoffRejectedException", ZLinkFrameworkErrorKind.ProtocolError)]
    public void DecodeEnvelopeReply_Reads_Only_Wire_Error_Names(
        string errorCode,
        ZLinkFrameworkErrorKind expectedKind
    )
    {
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Error,
            "yield.route",
            "YieldReq",
            ZLinkEnvelopeCodec.DefaultContentType,
            "failed",
            null,
            null,
            errorCode,
            "handler failed"
        );
        var parts = ZLinkEnvelopeCodec.EncodeParts(header, null, null, null);

        var exception = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkClientCallCodec.DecodeEnvelopeReplyAndDispose<object>(
                parts,
                "empty",
                "failed",
                null
            )
        );

        Assert.Equal(expectedKind, exception.Kind);
        Assert.Equal("handler failed", exception.Message);
    }

    [Fact]
    public void DecodeEnvelopeReply_Maps_Empty_Reply_To_Framework_Error()
    {
        var exception = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkClientCallCodec.DecodeEnvelopeReplyAndDispose<object>(
                [],
                "reply was empty",
                "failed",
                null
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, exception.Kind);
    }

    [Fact]
    public void DecodeEnvelopeReply_Maps_Malformed_Header_To_Framework_Error()
    {
        var parts = ZLinkMessageParts.Create(
            Message.From("not-json"u8),
            Message.From(ReadOnlySpan<byte>.Empty)
        );

        var exception = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkClientCallCodec.DecodeEnvelopeReplyAndDispose<object>(
                parts,
                "empty",
                "failed",
                null
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, exception.Kind);
    }

    [Fact]
    public void DecodeEnvelopeReply_Rejects_Unregistered_NonJson_ContentType_As_PayloadDecodeFailed()
    {
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Response,
            "route",
            "Reply",
            "application/x-unregistered",
            "correlation",
            null,
            null,
            null,
            null
        );
        var parts = ZLinkMessageParts.Create(
            ZLinkEnvelopeCodec.EncodeHeader(header),
            Message.From("""{"Value":"valid-json"}""")
        );

        var exception = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkClientCallCodec.DecodeEnvelopeReplyAndDispose<object>(
                parts,
                "empty",
                "failed",
                new ZLinkCodecRegistryBuilder()
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, exception.Kind);
        Assert.Null(exception.InnerException);
    }

    [Theory]
    [InlineData("UnknownRemoteError")]
    [InlineData("999")]
    public void DecodeEnvelopeReply_Maps_Unknown_Remote_Error_To_Framework_Error(string errorCode)
    {
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Error,
            "route",
            "Request",
            ZLinkEnvelopeCodec.DefaultContentType,
            "correlation",
            null,
            null,
            errorCode,
            "remote failed"
        );
        var parts = ZLinkEnvelopeCodec.EncodeParts(header, null, null, null);

        var exception = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkClientCallCodec.DecodeEnvelopeReplyAndDispose<object>(
                parts,
                "empty",
                "failed",
                null
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, exception.Kind);
    }

    [Fact]
    public void DecodeEnvelopeReply_Maps_NonResponse_Kind_To_Protocol_Error()
    {
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Command,
            "route",
            "Message",
            ZLinkEnvelopeCodec.DefaultContentType,
            null,
            null,
            null,
            null,
            null
        );
        var parts = ZLinkEnvelopeCodec.EncodeParts(header, new object(), typeof(object), null);

        var exception = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkClientCallCodec.DecodeEnvelopeReplyAndDispose<object>(
                parts,
                "empty",
                "failed",
                null
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, exception.Kind);
    }

    [Fact]
    public void DecodeEnvelopeReply_Maps_Missing_Response_Body_To_Protocol_Error()
    {
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Response,
            "route",
            "Reply",
            ZLinkEnvelopeCodec.DefaultContentType,
            "correlation",
            null,
            null,
            null,
            null
        );
        IReadOnlyList<Message> parts = [ZLinkEnvelopeCodec.EncodeHeader(header)];

        var exception = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkClientCallCodec.DecodeEnvelopeReplyAndDispose<object>(
                parts,
                "empty",
                "failed",
                null
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, exception.Kind);
    }

    [Fact]
    public void ReusedProtoHeaderClearsAllOptionalFieldsBeforeNextEncode()
    {
        var prepared = new ZLinkEnvelopeCodec.PreparedEncoding();
        var full = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Command,
            "orders",
            "CreateOrder",
            ZLinkEnvelopeCodec.DefaultContentType,
            "corr-1",
            DateTimeOffset.UnixEpoch.AddSeconds(10),
            "topic-a",
            "ERR_SAMPLE",
            "sample error",
            "source-a"
        )
        {
            FlowId = "0195b6f0-7c4a-7a3b-8e2d-1a2b3c4d5e6f",
            FlowOrigin = ZLinkFlowOrigin.Inbound,
            Metadata = new Dictionary<string, string>(StringComparer.Ordinal) { ["k1"] = "v1" },
            Encoding = prepared,
        };
        var minimal = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Command,
            "orders",
            "CreateOrder",
            ZLinkEnvelopeCodec.DefaultContentType,
            null,
            null,
            null,
            null,
            null
        )
        {
            Encoding = prepared,
        };

        using var fullRecord = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
            full,
            null,
            null,
            null
        );
        using var reusedRecord = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
            minimal,
            null,
            null,
            null
        );
        var expected = new Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelHeader
        {
            Kind = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelKind.Command,
            ChannelName = "orders",
            MessageName = "CreateOrder",
            ContentType = ZLinkEnvelopeCodec.DefaultContentType,
        };
        using var expectedRecord = ZLinkRecordCodec.Encode(ZLinkRecordKind.Channel, expected);
        Assert.True(
            reusedRecord.AsReadOnlySpan().SequenceEqual(expectedRecord.AsReadOnlySpan()),
            "Reused protobuf header retained fields from the previous encode."
        );

        var minimalWithoutPrefix = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Command,
            "orders",
            "CreateOrder",
            ZLinkEnvelopeCodec.DefaultContentType,
            null,
            null,
            null,
            null,
            null
        );
        using var uncachedRecord = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
            minimalWithoutPrefix,
            null,
            null,
            null
        );
        Assert.True(
            uncachedRecord.AsReadOnlySpan().SequenceEqual(expectedRecord.AsReadOnlySpan()),
            "Reused protobuf header without prefix differed from a freshly constructed header."
        );
    }

    private static byte[] EncodeRawField(Action<CodedOutputStream> write)
    {
        using var stream = new MemoryStream();
        using (var output = new CodedOutputStream(stream, leaveOpen: true))
            write(output);
        return stream.ToArray();
    }

    private static byte[] Concat(params byte[][] parts)
    {
        var total = parts.Sum(static p => p.Length);
        var result = new byte[total];
        var offset = 0;
        foreach (var part in parts)
        {
            Buffer.BlockCopy(part, 0, result, offset, part.Length);
            offset += part.Length;
        }
        return result;
    }

    [Fact]
    public void DecodeHeader_matches_protobuf_reference_for_wire_edge_cases()
    {
        // 1. Unknown fields (varint, 64-bit, length-delimited, 32-bit) are ignored like ParseFrom.
        var baseProto = new Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelHeader
        {
            Kind = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelKind.Command,
            ChannelName = "edge-ch",
            MessageName = "EdgeMsg",
            ContentType = "application/json",
        };
        var withUnknowns = Concat(
            baseProto.ToByteArray(),
            EncodeRawField(o =>
            {
                o.WriteTag(20, WireFormat.WireType.Varint);
                o.WriteUInt64(123456789UL);
                o.WriteTag(21, WireFormat.WireType.Fixed64);
                o.WriteFixed64(0x1122334455667788UL);
                o.WriteTag(22, WireFormat.WireType.LengthDelimited);
                o.WriteBytes(ByteString.CopyFromUtf8("unknown-payload"));
                o.WriteTag(23, WireFormat.WireType.Fixed32);
                o.WriteFixed32(0x12345678U);
            })
        );
        var decodedUnknown = ZLinkEnvelopeCodec.DecodeHeader(withUnknowns, validateFlow: true);
        Assert.Equal(ZLinkMessageKind.Command, decodedUnknown.Kind);
        Assert.Equal("edge-ch", decodedUnknown.ChannelName);
        Assert.Equal("EdgeMsg", decodedUnknown.MessageName);
        Assert.Equal("application/json", decodedUnknown.ContentType);

        // 2. Reordered fields (4, 3, 2, 1) decode identically.
        var reordered = EncodeRawField(o =>
        {
            o.WriteTag(4, WireFormat.WireType.LengthDelimited);
            o.WriteString("application/json");
            o.WriteTag(3, WireFormat.WireType.LengthDelimited);
            o.WriteString("ReorderedMsg");
            o.WriteTag(2, WireFormat.WireType.LengthDelimited);
            o.WriteString("reordered-ch");
            o.WriteTag(1, WireFormat.WireType.Varint);
            o.WriteEnum((int)ZLinkMessageKind.Command);
        });
        var decodedReordered = ZLinkEnvelopeCodec.DecodeHeader(reordered, validateFlow: true);
        Assert.Equal(ZLinkMessageKind.Command, decodedReordered.Kind);
        Assert.Equal("reordered-ch", decodedReordered.ChannelName);
        Assert.Equal("ReorderedMsg", decodedReordered.MessageName);
        Assert.Equal("application/json", decodedReordered.ContentType);

        // 3. Repeated optional field: last value wins.
        var repeatedOpt = Concat(
            baseProto.ToByteArray(),
            EncodeRawField(o =>
            {
                o.WriteTag(5, WireFormat.WireType.LengthDelimited);
                o.WriteString("first-corr");
                o.WriteTag(5, WireFormat.WireType.LengthDelimited);
                o.WriteString("second-corr");
            })
        );
        var decodedRepeated = ZLinkEnvelopeCodec.DecodeHeader(repeatedOpt, validateFlow: true);
        Assert.Equal("second-corr", decodedRepeated.CorrelationId);

        // 4. Duplicate metadata keys rejected.
        var dupMeta = Concat(
            baseProto.ToByteArray(),
            EncodeRawField(o =>
            {
                var entry1 = new Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.MetadataEntry
                {
                    Key = "k",
                    Value = "v1",
                };
                var entry2 = new Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.MetadataEntry
                {
                    Key = "k",
                    Value = "v2",
                };
                o.WriteTag(13, WireFormat.WireType.LengthDelimited);
                o.WriteMessage(entry1);
                o.WriteTag(13, WireFormat.WireType.LengthDelimited);
                o.WriteMessage(entry2);
            })
        );
        var dupError = Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
            ZLinkEnvelopeCodec.DecodeHeader(dupMeta, validateFlow: true)
        );
        Assert.Contains("duplicate", dupError.Message, StringComparison.OrdinalIgnoreCase);

        // 5. NUL character rejected.
        var nulBytes = new Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelHeader
        {
            Kind = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelKind.Command,
            ChannelName = "bad\0ch",
            MessageName = "Msg",
            ContentType = "application/json",
        }.ToByteArray();
        var nulError = Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
            ZLinkEnvelopeCodec.DecodeHeader(nulBytes, validateFlow: true)
        );
        Assert.Contains("NUL", nulError.Message, StringComparison.Ordinal);

        // 6. Invalid UTF-8 rejected.
        var invalidUtf8 = Concat(
            baseProto.ToByteArray(),
            [0x2A, 0x02, 0xFF, 0xFE] // tag 5 (correlation_id), len 2, invalid UTF-8
        );
        Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
            ZLinkEnvelopeCodec.DecodeHeader(invalidUtf8, validateFlow: true)
        );

        // 7. Truncated inputs (varint & length-delimited) rejected.
        Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
            ZLinkEnvelopeCodec.DecodeHeader(new byte[] { 0x08, 0x80 }, validateFlow: true)
        );
        var truncatedString = Concat(baseProto.ToByteArray(), [0x2A, 0x0A, (byte)'a', (byte)'b']);
        Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
            ZLinkEnvelopeCodec.DecodeHeader(truncatedString, validateFlow: true)
        );
    }

    [Fact]
    public void DecodeHeader_prefix_match_with_repeated_fixed_field_in_tail_matches_protobuf()
    {
        var canonical = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Command,
            "prefix-repeat-ch",
            "PrefixRepeatMsg",
            "application/json",
            null,
            null,
            null,
            null,
            null
        );
        using var canonicalMsg = ZLinkEnvelopeCodec.EncodeHeader(canonical);
        var prefixBytes = canonicalMsg.AsReadOnlySpan().ToArray();

        // Warm the prefix cache.
        var warmed = ZLinkEnvelopeCodec.DecodeHeader(prefixBytes, validateFlow: false);
        Assert.Equal("prefix-repeat-ch", warmed.ChannelName);

        // Tail overwrites channel_name with non-empty value.
        var overrideChannel = Concat(
            prefixBytes,
            EncodeRawField(o =>
            {
                o.WriteTag(2, WireFormat.WireType.LengthDelimited);
                o.WriteString("override-ch");
            })
        );
        Assert.Equal(
            "override-ch",
            ZLinkEnvelopeCodec.DecodeHeader(overrideChannel, validateFlow: false).ChannelName
        );

        // Tail overwrites channel_name / message_name / content_type with empty string.
        var emptyChannel = Concat(
            prefixBytes,
            EncodeRawField(o =>
            {
                o.WriteTag(2, WireFormat.WireType.LengthDelimited);
                o.WriteString(string.Empty);
            })
        );
        Assert.Equal(
            string.Empty,
            ZLinkEnvelopeCodec.DecodeHeader(emptyChannel, validateFlow: false).ChannelName
        );

        var emptyMessage = Concat(
            prefixBytes,
            EncodeRawField(o =>
            {
                o.WriteTag(3, WireFormat.WireType.LengthDelimited);
                o.WriteString(string.Empty);
            })
        );
        Assert.Equal(
            string.Empty,
            ZLinkEnvelopeCodec.DecodeHeader(emptyMessage, validateFlow: false).MessageName
        );

        var emptyContentType = Concat(
            prefixBytes,
            EncodeRawField(o =>
            {
                o.WriteTag(4, WireFormat.WireType.LengthDelimited);
                o.WriteString(string.Empty);
            })
        );
        Assert.Equal(
            string.Empty,
            ZLinkEnvelopeCodec.DecodeHeader(emptyContentType, validateFlow: false).ContentType
        );

        // Tail overwrites kind with Unspecified (0) -> must be rejected just like ParseFrom.
        var invalidKindTail = Concat(
            prefixBytes,
            EncodeRawField(o =>
            {
                o.WriteTag(1, WireFormat.WireType.Varint);
                o.WriteEnum(0);
            })
        );
        Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
            ZLinkEnvelopeCodec.DecodeHeader(invalidKindTail, validateFlow: false)
        );

        // Tail overwrites channel_name with NUL -> must be rejected just like ParseFrom.
        var nulChannelTail = Concat(
            prefixBytes,
            EncodeRawField(o =>
            {
                o.WriteTag(2, WireFormat.WireType.LengthDelimited);
                o.WriteString("bad\0tail");
            })
        );
        Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
            ZLinkEnvelopeCodec.DecodeHeader(nulChannelTail, validateFlow: false)
        );
    }

    [Fact]
    public void DecodeHeader_reused_scratch_header_clears_optional_metadata_and_unknown_fields()
    {
        var full = new Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelHeader
        {
            Kind = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelKind.Error,
            ChannelName = "scratch-ch",
            MessageName = "ScratchErr",
            ContentType = "application/json",
            CorrelationId = "corr-1",
            Deadline = "2030-01-02T03:04:05.0000000+00:00",
            ErrorCode = "E_FAIL",
            ErrorMessage = "boom",
            FlowId = "0192f3a0-7b1c-7def-8123-456789abcdef",
            FlowOrigin = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.FlowOrigin.Inbound,
            Source = "src-1",
            Topic = "topic-1",
        };
        full.Metadata.Add(
            new Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.MetadataEntry
            {
                Key = "a",
                Value = "1",
            }
        );
        var fullWithUnknown = Concat(
            full.ToByteArray(),
            EncodeRawField(o =>
            {
                o.WriteTag(99, WireFormat.WireType.Varint);
                o.WriteUInt64(42);
            })
        );
        var decodedFull = ZLinkEnvelopeCodec.DecodeHeader(fullWithUnknown, validateFlow: true);
        Assert.Equal("corr-1", decodedFull.CorrelationId);
        Assert.Single(decodedFull.Metadata!);

        // Next decode on the same thread (both slow miss and prefix+tail) must not retain any prior field.
        var minimal = new Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelHeader
        {
            Kind = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelKind.Request,
            ChannelName = "clean-ch",
            MessageName = "CleanReq",
            ContentType = "application/json",
            CorrelationId = "corr-2",
        }.ToByteArray();

        for (var i = 0; i < 2; i++)
        {
            var decodedMinimal = ZLinkEnvelopeCodec.DecodeHeader(minimal, validateFlow: true);
            Assert.Equal("corr-2", decodedMinimal.CorrelationId);
            Assert.Null(decodedMinimal.DeadlineText);
            Assert.Null(decodedMinimal.ErrorCode);
            Assert.Null(decodedMinimal.ErrorMessage);
            Assert.Null(decodedMinimal.FlowId);
            Assert.Null(decodedMinimal.FlowOrigin);
            Assert.Null(decodedMinimal.Source);
            Assert.Null(decodedMinimal.Topic);
            Assert.Null(decodedMinimal.Metadata);
        }
    }

    [Fact]
    public void DecodeHeader_returns_independent_instances_that_survive_later_decodes_and_flow_mutation()
    {
        var source = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Command,
            "lifetime-ch",
            "LifetimeMsg",
            "application/json",
            null,
            null,
            null,
            null,
            null
        );
        using var wire = ZLinkEnvelopeCodec.EncodeHeader(source);

        var first = ZLinkEnvelopeCodec.DecodeHeader(wire, validateFlow: false);
        var second = ZLinkEnvelopeCodec.DecodeHeader(wire, validateFlow: false);
        Assert.False(ReferenceEquals(first, second));

        first.FlowId = "0192f3a0-7b1c-7def-8123-456789abcdef";
        first.FlowOrigin = ZLinkFlowOrigin.Inbound;

        var third = ZLinkEnvelopeCodec.DecodeHeader(wire, validateFlow: false);
        Assert.Null(second.FlowId);
        Assert.Null(second.FlowOrigin);
        Assert.Null(third.FlowId);
        Assert.Null(third.FlowOrigin);
        Assert.Equal("0192f3a0-7b1c-7def-8123-456789abcdef", first.FlowId);
        Assert.Equal(ZLinkFlowOrigin.Inbound, first.FlowOrigin);
    }

    [Fact]
    public void DecodeHeader_caches_response_headers_with_empty_message_or_channel_name_and_validates_tail_overrides()
    {
        // Channel Response headers carry empty MessageName; UserSpot Response headers carry empty ChannelName and MessageName.
        var channelResponse = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Response,
            "resp-ch",
            string.Empty,
            "application/json",
            "corr-resp-1",
            null,
            null,
            null,
            null
        );
        using var channelRespMsg = ZLinkEnvelopeCodec.EncodeHeader(channelResponse);
        var channelRespBytes = channelRespMsg.AsReadOnlySpan().ToArray();
        for (var i = 0; i < 3; i++)
        {
            var decoded = ZLinkEnvelopeCodec.DecodeHeader(channelRespBytes, validateFlow: false);
            Assert.Equal(ZLinkMessageKind.Response, decoded.Kind);
            Assert.Equal("resp-ch", decoded.ChannelName);
            Assert.Equal(string.Empty, decoded.MessageName);
            Assert.Equal("application/json", decoded.ContentType);
            Assert.Equal("corr-resp-1", decoded.CorrelationId);
        }

        var spotResponse = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Response,
            string.Empty,
            string.Empty,
            "application/json",
            "corr-spot-1",
            null,
            null,
            null,
            null
        );
        using var spotRespMsg = ZLinkEnvelopeCodec.EncodeHeader(spotResponse);
        var spotRespBytes = spotRespMsg.AsReadOnlySpan().ToArray();
        for (var i = 0; i < 3; i++)
        {
            var decoded = ZLinkEnvelopeCodec.DecodeHeader(spotRespBytes, validateFlow: false);
            Assert.Equal(ZLinkMessageKind.Response, decoded.Kind);
            Assert.Equal(string.Empty, decoded.ChannelName);
            Assert.Equal(string.Empty, decoded.MessageName);
            Assert.Equal("application/json", decoded.ContentType);
            Assert.Equal("corr-spot-1", decoded.CorrelationId);
        }

        // Tail overriding empty MessageName with NUL must still be rejected.
        var nulMsgTail = Concat(
            channelRespBytes,
            EncodeRawField(o =>
            {
                o.WriteTag(3, WireFormat.WireType.LengthDelimited);
                o.WriteString("bad\0msg");
            })
        );
        Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
            ZLinkEnvelopeCodec.DecodeHeader(nulMsgTail, validateFlow: false)
        );
    }

    [Fact]
    public void DecodeHeader_skips_prefix_cache_for_128_byte_channel_or_message_names()
    {
        var longChannel = new string('c', 128);
        var longMessage = new string('m', 128);

        var longChannelHeader = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Request,
            longChannel,
            "Ping",
            "application/json",
            "corr-long-channel",
            null,
            null,
            null,
            null
        );
        using var longChannelWire = ZLinkEnvelopeCodec.EncodeHeader(longChannelHeader);
        var longChannelBytes = longChannelWire.AsReadOnlySpan().ToArray();

        for (var i = 0; i < 64; i++)
        {
            var decoded = ZLinkEnvelopeCodec.DecodeHeader(longChannelBytes, validateFlow: false);
            Assert.Equal(ZLinkMessageKind.Request, decoded.Kind);
            Assert.Equal(longChannel, decoded.ChannelName);
            Assert.Equal("Ping", decoded.MessageName);
            Assert.Equal("application/json", decoded.ContentType);
            Assert.Equal("corr-long-channel", decoded.CorrelationId);
        }

        Assert.Equal(0, ZLinkEnvelopeCodec.DecodedPrefixLengthHint(longChannelBytes));
        Assert.False(ZLinkEnvelopeCodec.IsDecodedPrefixCached(longChannelBytes));

        var longMessageHeader = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Request,
            "orders",
            longMessage,
            "application/json",
            "corr-long-message",
            null,
            null,
            null,
            null
        );
        using var longMessageWire = ZLinkEnvelopeCodec.EncodeHeader(longMessageHeader);
        var longMessageBytes = longMessageWire.AsReadOnlySpan().ToArray();

        for (var i = 0; i < 64; i++)
        {
            var decoded = ZLinkEnvelopeCodec.DecodeHeader(longMessageBytes, validateFlow: false);
            Assert.Equal(ZLinkMessageKind.Request, decoded.Kind);
            Assert.Equal("orders", decoded.ChannelName);
            Assert.Equal(longMessage, decoded.MessageName);
            Assert.Equal("application/json", decoded.ContentType);
            Assert.Equal("corr-long-message", decoded.CorrelationId);
        }

        Assert.Equal(0, ZLinkEnvelopeCodec.DecodedPrefixLengthHint(longMessageBytes));
        Assert.False(ZLinkEnvelopeCodec.IsDecodedPrefixCached(longMessageBytes));
    }

    [Fact]
    public void DecodeHeader_prefix_cache_is_bounded_and_thread_safe()
    {
        // Feed many distinct remote headers and oversized headers: cache must stay bounded.
        for (var i = 0; i < 200; i++)
        {
            using var msg = ZLinkEnvelopeCodec.EncodeHeader(
                new ZLinkEnvelopeHeader(
                    ZLinkMessageKind.Command,
                    $"remote-ch-{i}",
                    $"RemoteMsg-{i}",
                    "application/json",
                    null,
                    null,
                    null,
                    null,
                    null
                )
            );
            var h = ZLinkEnvelopeCodec.DecodeHeader(msg, validateFlow: false);
            Assert.Equal($"remote-ch-{i}", h.ChannelName);
        }
        using var oversized = ZLinkEnvelopeCodec.EncodeHeader(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Command,
                new string('c', 200),
                new string('m', 200),
                "application/json",
                null,
                null,
                null,
                null,
                null
            )
        );
        Assert.Equal(
            200,
            ZLinkEnvelopeCodec.DecodeHeader(oversized, validateFlow: false).ChannelName.Length
        );
        Assert.True(
            ZLinkEnvelopeCodec.DecodedPrefixCacheCount
                <= ZLinkEnvelopeCodec.DecodedPrefixCacheCapacity
        );

        // Concurrent reads and inserts must never mix the four fields.
        var samples = Enumerable
            .Range(0, 16)
            .Select(i =>
            {
                var kind = (i % 2 == 0) ? ZLinkMessageKind.Command : ZLinkMessageKind.Request;
                var ch = $"mt-ch-{i}";
                var msgName = $"MtMsg-{i}";
                var ct = (i % 3 == 0) ? "application/json" : "application/octet-stream";
                var corr = kind == ZLinkMessageKind.Request ? $"corr-{i}" : null;
                using var m = ZLinkEnvelopeCodec.EncodeHeader(
                    new ZLinkEnvelopeHeader(kind, ch, msgName, ct, corr, null, null, null, null)
                );
                return (
                    Kind: kind,
                    Channel: ch,
                    Message: msgName,
                    ContentType: ct,
                    Corr: corr,
                    Bytes: m.AsReadOnlySpan().ToArray()
                );
            })
            .ToArray();

        Parallel.For(
            0,
            8,
            worker =>
            {
                for (var iter = 0; iter < 500; iter++)
                {
                    var sample = samples[(worker + iter) % samples.Length];
                    var decoded = ZLinkEnvelopeCodec.DecodeHeader(
                        sample.Bytes,
                        validateFlow: false
                    );
                    Assert.Equal(sample.Kind, decoded.Kind);
                    Assert.Equal(sample.Channel, decoded.ChannelName);
                    Assert.Equal(sample.Message, decoded.MessageName);
                    Assert.Equal(sample.ContentType, decoded.ContentType);
                    Assert.Equal(sample.Corr, decoded.CorrelationId);
                }
            }
        );
    }
}
