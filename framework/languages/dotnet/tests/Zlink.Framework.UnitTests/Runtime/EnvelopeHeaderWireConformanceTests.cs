using System.Text;
using Google.Protobuf;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime;
using ProtoChannelHeader = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelHeader;
using ProtoChannelKind = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelKind;
using ProtoFlowOrigin = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.FlowOrigin;
using ProtoMetadataEntry = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.MetadataEntry;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class EnvelopeHeaderWireConformanceTests
{
    private static byte[] EncodeWithReferenceProto(ZLinkEnvelopeHeader header)
    {
        var proto = new ProtoChannelHeader
        {
            Kind = (ProtoChannelKind)(int)header.Kind,
            ChannelName = header.ChannelName,
            MessageName = header.MessageName,
            ContentType = header.ContentType,
        };
        if (header.CorrelationId is not null)
            proto.CorrelationId = header.CorrelationId;
        if (header.DeadlineText is not null)
            proto.Deadline = header.DeadlineText;
        else if (header.Deadline is { } deadline)
        {
            var raw = deadline.ToString("O", System.Globalization.CultureInfo.InvariantCulture);
            var dot = raw.IndexOf('.');
            var sign = raw.Length - 6;
            var frac = raw[(dot + 1)..sign].TrimEnd('0');
            proto.Deadline =
                frac.Length == 0 ? raw[..dot] + raw[sign..] : raw[..dot] + "." + frac + raw[sign..];
        }
        if (header.ErrorCode is not null)
            proto.ErrorCode = header.ErrorCode;
        if (header.ErrorMessage is not null)
            proto.ErrorMessage = header.ErrorMessage;
        if (header.FlowId is not null)
            proto.FlowId = header.FlowId;
        if (header.FlowOrigin is { } origin)
            proto.FlowOrigin = (ProtoFlowOrigin)(int)origin;
        if (header.Source is not null)
            proto.Source = header.Source;
        if (header.Topic is not null)
            proto.Topic = header.Topic;
        if (header.Metadata is { Count: > 0 } metadata)
        {
            foreach (
                var (k, v) in metadata.OrderBy(static p => p.Key, ZLinkUtf8ByteComparer.Instance)
            )
                proto.Metadata.Add(new ProtoMetadataEntry { Key = k, Value = v });
        }
        return proto.ToByteArray();
    }

    [Fact]
    public void Write_bytes_match_protobuf_for_all_field_combinations_empty_long_and_korean()
    {
        var flowId = "0192f3a0-7b1c-7def-8123-456789abcdef";
        var longAscii = new string('a', 300);
        var veryLongAscii = new string('b', 17_000);
        var koreanLong = string.Concat(Enumerable.Repeat("한글메시지🚀", 60));

        var cases = new ZLinkEnvelopeHeader[]
        {
            // Minimal command (no optional fields)
            new(
                ZLinkMessageKind.Command,
                "orders",
                "CreateOrder",
                "application/json",
                null,
                null,
                null,
                null,
                null
            ),
            // Empty non-optional strings (proto3 omits empty non-optional strings)
            new(
                ZLinkMessageKind.Response,
                "",
                "",
                "application/json",
                "corr-1",
                null,
                null,
                null,
                null
            ),
            new(ZLinkMessageKind.Command, "", "", "", null, null, null, null, null),
            // Empty optional strings (proto3 writes tag + 0x00 for present optional empty strings)
            new(ZLinkMessageKind.Error, "ch", "msg", "application/json", "c1", null, "", "", "", "")
            {
                DeadlineText = "",
                Metadata = new Dictionary<string, string> { ["empty-val"] = "" },
            },
            // All 13 fields present simultaneously with Korean + emoji + multiple metadata keys
            new(
                ZLinkMessageKind.Request,
                "주문-채널-한글",
                "주문생성요청-🚀",
                "application/json",
                "corr-0123456789abcdef",
                new DateTimeOffset(2030, 5, 6, 7, 8, 9, TimeSpan.FromHours(9)).AddTicks(1234500),
                "토픽-알림",
                "internal_failure",
                "처리 중 오류가 발생했습니다: 상세 내용",
                "서비스-소스-1"
            )
            {
                FlowId = flowId,
                FlowOrigin = ZLinkFlowOrigin.Inbound,
                Metadata = new Dictionary<string, string>
                {
                    ["z-key"] = "값-z",
                    ["a-key"] = "값-a",
                    ["한글키"] = "한글값-데이터",
                },
            },
            // Long values (>128 B and >16384 B for 2-byte and 3-byte varint lengths)
            new(
                ZLinkMessageKind.Publish,
                longAscii,
                koreanLong,
                "application/octet-stream",
                null,
                null,
                veryLongAscii,
                null,
                koreanLong,
                longAscii
            ),
            // Deadline with 0 fraction, 1-tick fraction, negative offset
            new(
                ZLinkMessageKind.Request,
                "route",
                "ping",
                "application/json",
                "c2",
                new DateTimeOffset(2030, 12, 31, 23, 59, 59, TimeSpan.FromMinutes(-330)),
                null,
                null,
                null
            ),
            new(
                ZLinkMessageKind.Request,
                "route",
                "ping",
                "application/json",
                "c3",
                new DateTimeOffset(2030, 12, 31, 23, 59, 59, TimeSpan.Zero).AddTicks(1),
                null,
                null,
                null
            ),
        };

        foreach (var testCase in cases)
        {
            var expected = EncodeWithReferenceProto(testCase);

            // Cold (no PreparedEncoding)
            using var actualCold = ZLinkEnvelopeCodec.EncodeHeader(testCase);
            Assert.Equal(expected, actualCold.AsReadOnlySpan().ToArray());

            // Warm (with PreparedEncoding)
            var prepared = new ZLinkEnvelopeCodec.PreparedEncoding();
            var withPrepared = testCase with { Encoding = prepared };
            using var actualWarm1 = ZLinkEnvelopeCodec.EncodeHeader(withPrepared);
            using var actualWarm2 = ZLinkEnvelopeCodec.EncodeHeader(withPrepared);
            Assert.Equal(expected, actualWarm1.AsReadOnlySpan().ToArray());
            Assert.Equal(expected, actualWarm2.AsReadOnlySpan().ToArray());

            // Struct write path (ZLinkEnvelopeHeaderWrite)
            var write = ZLinkEnvelopeHeaderWrite.From(withPrepared);
            using var actualStruct = ZLinkEnvelopeCodec.EncodeHeader(in write);
            Assert.Equal(expected, actualStruct.AsReadOnlySpan().ToArray());
        }
    }

    [Fact]
    public void Read_accepts_unknown_reordered_and_repeated_fields_identically_to_protobuf()
    {
        // Unknown fields: varint (0), fixed64 (1), length-delimited (2), nested group (3/4), fixed32 (5)
        var raw = new List<byte>();
        void AddRaw(Action<CodedOutputStream> write)
        {
            using var ms = new MemoryStream();
            using (var cos = new CodedOutputStream(ms, leaveOpen: true))
                write(cos);
            raw.AddRange(ms.ToArray());
        }

        // Reordered: topic (12), unknown group (20), deadline (6), content_type (4),
        // unknown fixed64 (21), message_name (3), channel_name (2), kind (1),
        // repeated deadline (6) -> last wins, unknown fixed32 (22), unknown varint (23)
        AddRaw(o =>
        {
            o.WriteTag(12, WireFormat.WireType.LengthDelimited);
            o.WriteString("topic-1");

            // Nested group: field 20 StartGroup -> inner field 25 varint -> inner group 26 -> EndGroup 26 -> EndGroup 20
            o.WriteTag(20, WireFormat.WireType.StartGroup);
            o.WriteTag(25, WireFormat.WireType.Varint);
            o.WriteUInt64(42);
            o.WriteTag(26, WireFormat.WireType.StartGroup);
            o.WriteTag(27, WireFormat.WireType.Fixed32);
            o.WriteFixed32(0x12345678);
            o.WriteTag(26, WireFormat.WireType.EndGroup);
            o.WriteTag(20, WireFormat.WireType.EndGroup);

            o.WriteTag(6, WireFormat.WireType.LengthDelimited);
            o.WriteString("2029-01-01T00:00:00Z");

            o.WriteTag(4, WireFormat.WireType.LengthDelimited);
            o.WriteString("application/json");

            o.WriteTag(21, WireFormat.WireType.Fixed64);
            o.WriteFixed64(0xCAFEBABEDEADBEEF);

            o.WriteTag(3, WireFormat.WireType.LengthDelimited);
            o.WriteString("첫번째");
            o.WriteTag(3, WireFormat.WireType.LengthDelimited);
            o.WriteString("두번째-한글");

            o.WriteTag(2, WireFormat.WireType.LengthDelimited);
            o.WriteString("ch-reordered");

            o.WriteTag(1, WireFormat.WireType.Varint);
            o.WriteEnum((int)ProtoChannelKind.Command);
            o.WriteTag(1, WireFormat.WireType.Varint);
            o.WriteEnum((int)ProtoChannelKind.Request);

            o.WriteTag(5, WireFormat.WireType.LengthDelimited);
            o.WriteString("first-corr");
            o.WriteTag(5, WireFormat.WireType.LengthDelimited);
            o.WriteString("second-corr");

            o.WriteTag(6, WireFormat.WireType.LengthDelimited);
            o.WriteString("2030-06-07T08:09:10.5+09:00");

            o.WriteTag(22, WireFormat.WireType.Fixed32);
            o.WriteFixed32(0xAABBCCDD);

            o.WriteTag(23, WireFormat.WireType.Varint);
            o.WriteUInt64(9999999999UL);
        });

        var wireBytes = raw.ToArray();
        var refProto = ProtoChannelHeader.Parser.ParseFrom(wireBytes);
        var decoded = ZLinkEnvelopeCodec.DecodeHeader(wireBytes, validateFlow: true);

        Assert.Equal((ZLinkMessageKind)(int)refProto.Kind, decoded.Kind);
        Assert.Equal(refProto.ChannelName, decoded.ChannelName);
        Assert.Equal(refProto.MessageName, decoded.MessageName);
        Assert.Equal(refProto.ContentType, decoded.ContentType);
        Assert.Equal(refProto.CorrelationId, decoded.CorrelationId);
        Assert.Equal(refProto.Deadline, decoded.DeadlineText);
        Assert.Equal(refProto.Topic, decoded.Topic);

        var view = ZLinkEnvelopeCodec.DecodeHeaderView(wireBytes, validateFlow: true);
        Assert.True(view.TryGetDeadline(out var parsedDeadline));
        Assert.Equal(
            new DateTimeOffset(2030, 6, 7, 8, 9, 10, 500, TimeSpan.FromHours(9)),
            parsedDeadline
        );
    }

    [Fact]
    public void Read_rejects_truncated_malformed_and_invalid_utf8_in_all_string_fields()
    {
        var validPrefix = new ProtoChannelHeader
        {
            Kind = ProtoChannelKind.Command,
            ChannelName = "ch",
            MessageName = "msg",
            ContentType = "application/json",
        }.ToByteArray();

        // Malformed wire frames
        var malformedFrames = new byte[][]
        {
            [0x00], // tag 0
            [0x07], // wire type 7
            [0x06], // wire type 6
            [0x0C], // unexpected EndGroup (field 1, wire type 4)
            [0x08, 0x80], // truncated varint
            [0x08, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80], // >10-byte varint
            [.. validPrefix, 0x12, 0x05, (byte)'a', (byte)'b'], // truncated string
            [.. validPrefix, 0xA9, 0x01, 0x01, 0x02, 0x03], // truncated fixed64 (field 21)
            [.. validPrefix, 0xB5, 0x01, 0x01, 0x02], // truncated fixed32 (field 22)
            [.. validPrefix, 0xA3, 0x01, 0x08, 0x01], // unmatched StartGroup (field 20)
            [.. validPrefix, 0x6A, 0x04, 0x0A, 0x05, (byte)'k'], // truncated metadata submessage
        };

        foreach (var frame in malformedFrames)
        {
            Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
                ZLinkEnvelopeCodec.DecodeHeader(frame, validateFlow: true)
            );
        }

        // Invalid UTF-8 sequences in every string field (2,3,4,5,6,7,8,9,11,12) and metadata key/value
        var badUtf8Payloads = new byte[][]
        {
            [0xFF, 0xFE],
            [0xC0, 0xAF], // overlong
            [0xEA, 0xB0], // truncated 3-byte Korean sequence
            [0xED, 0xA0, 0x80], // surrogate code point in UTF-8
        };
        byte[] stringFieldTags = [0x12, 0x1A, 0x22, 0x2A, 0x32, 0x3A, 0x42, 0x4A, 0x5A, 0x62];
        foreach (var tag in stringFieldTags)
        {
            foreach (var bad in badUtf8Payloads)
            {
                var frame = new byte[validPrefix.Length + 2 + bad.Length];
                validPrefix.CopyTo(frame, 0);
                frame[validPrefix.Length] = tag;
                frame[validPrefix.Length + 1] = (byte)bad.Length;
                bad.CopyTo(frame, validPrefix.Length + 2);
                Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
                    ZLinkEnvelopeCodec.DecodeHeader(frame, validateFlow: true)
                );
            }
        }

        // Invalid UTF-8 in first occurrence of a repeated field whose second occurrence is valid:
        // Google.Protobuf rejects on first ReadString(), so our decoder must also reject.
        var badThenGood = new byte[validPrefix.Length + 4 + 4];
        validPrefix.CopyTo(badThenGood, 0);
        var o = validPrefix.Length;
        badThenGood[o++] = 0x12;
        badThenGood[o++] = 0x02;
        badThenGood[o++] = 0xFF;
        badThenGood[o++] = 0xFE;
        badThenGood[o++] = 0x12;
        badThenGood[o++] = 0x02;
        badThenGood[o++] = (byte)'o';
        badThenGood[o++] = (byte)'k';
        Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
            ZLinkEnvelopeCodec.DecodeHeader(badThenGood, validateFlow: true)
        );
    }

    [Theory]
    [InlineData("2030-01-02T03:04:05Z", true)]
    [InlineData("2030-01-02t03:04:05z", true)]
    [InlineData("2030-01-02T03:04:05+00:00", true)]
    [InlineData("2030-01-02T03:04:05-00:00", true)]
    [InlineData("2030-01-02T03:04:05+09:00", true)]
    [InlineData("2030-01-02T03:04:05-05:30", true)]
    [InlineData("2030-01-02T03:04:05+14:00", true)]
    [InlineData("2030-01-02T03:04:05-14:00", true)]
    [InlineData("2030-01-02T03:04:05+23:59", false)]
    [InlineData("2030-01-02T03:04:05-23:59", false)]
    [InlineData("2030-01-02T03:04:05.1Z", true)]
    [InlineData("2030-01-02T03:04:05.123Z", true)]
    [InlineData("2030-01-02T03:04:05.1234567+02:00", true)]
    [InlineData("2030-01-02T03:04:05.123456789Z", true)] // 9-digit nanoseconds
    [InlineData("", false)]
    [InlineData("2030-01-02T03:04:05", false)] // missing offset
    [InlineData("2030-01-02T03:04:05.Z", false)] // trailing dot
    [InlineData("2030-01-02 03:04:05Z", false)] // space instead of T
    [InlineData("2030-02-30T03:04:05Z", false)] // invalid calendar date
    [InlineData("2030-13-01T03:04:05Z", false)] // invalid month
    [InlineData("2030-01-02T25:04:05Z", false)] // invalid hour
    [InlineData("2030-01-02T03:04:05+24:00", false)] // offset hour > 23
    [InlineData("2030-01-02T03:04:05+00:60", false)] // offset min > 59
    [InlineData("2030-01-02T03:04:05Zextra", false)] // trailing garbage
    [InlineData("not-a-deadline", false)]
    public void TryParseDeadlineUtf8_matches_string_TryParseDeadline_across_formats(
        string text,
        bool expectedValid
    )
    {
        var strOk = ZLinkClientServerReplyQueue.TryParseDeadline(text, out var strResult);
        var utf8Ok = ZLinkEnvelopeHeaderWire.TryParseDeadlineUtf8(
            Encoding.UTF8.GetBytes(text),
            out var utf8Result
        );

        Assert.Equal(expectedValid, strOk);
        Assert.Equal(strOk, utf8Ok);
        if (strOk)
        {
            Assert.Equal(strResult, utf8Result);
            Assert.Equal(strResult.Offset, utf8Result.Offset);
        }
    }

    [Fact]
    public async Task DispatchHeader_copies_values_so_returned_buffer_reuse_never_corrupts_across_await()
    {
        var deadline = new DateTimeOffset(2030, 6, 7, 8, 9, 10, TimeSpan.FromHours(2)).AddTicks(
            7654321
        );
        var source = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Request,
            "unique-lifetime-ch",
            "UniqueLifetimeMsg",
            "application/x-custom-lifetime",
            "corr-lifetime-0123456789",
            deadline,
            null,
            null,
            null
        )
        {
            FlowId = "0192f3a0-7b1c-7def-8123-456789abcdef",
            FlowOrigin = ZLinkFlowOrigin.Inbound,
            Metadata = new Dictionary<string, string> { ["k1"] = "v1" },
        };

        using var wire = ZLinkEnvelopeCodec.EncodeHeader(source);
        var mutableBuffer = wire.AsReadOnlySpan().ToArray();

        static ZLinkDispatchHeader DecodeSync(byte[] buffer)
        {
            var view = ZLinkEnvelopeCodec.DecodeHeaderView(buffer, validateFlow: true);
            return view.ToDispatchHeader(validateFlow: true);
        }

        var dispatched = DecodeSync(mutableBuffer);

        // Simulate buffer return & overwrite immediately after DecodeHeaderView returns.
        Array.Fill(mutableBuffer, (byte)'X');

        // Cross an await boundary.
        await Task.Yield();

        Assert.Equal(ZLinkMessageKind.Request, dispatched.Kind);
        Assert.Equal("unique-lifetime-ch", dispatched.ChannelName);
        Assert.Equal("UniqueLifetimeMsg", dispatched.MessageName);
        Assert.Equal("application/x-custom-lifetime", dispatched.ContentType);
        Assert.Equal("corr-lifetime-0123456789", dispatched.CorrelationId);
        Assert.Equal(deadline, dispatched.Deadline);
        Assert.Equal("0192f3a0-7b1c-7def-8123-456789abcdef", dispatched.FlowId);
        Assert.Equal(ZLinkFlowOrigin.Inbound, dispatched.FlowOrigin);
        Assert.Equal("v1", dispatched.Metadata!["k1"]);
    }
}
