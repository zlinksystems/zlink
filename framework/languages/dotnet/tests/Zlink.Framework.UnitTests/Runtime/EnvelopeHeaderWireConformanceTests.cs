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

    // -----------------------------------------------------------------------
    // 5. Differential fuzzing & edge cases against Google.Protobuf reference
    // -----------------------------------------------------------------------

    [Fact]
    public void TryParseWireFields_matches_ProtoChannelHeader_on_deterministic_fuzz_corpus()
    {
        var seeds = new[]
        {
            BuildProtoBytes(
                new ProtoChannelHeader
                {
                    Kind = ProtoChannelKind.Command,
                    ChannelName = "orders",
                    MessageName = "Ping",
                    ContentType = "application/json",
                }
            ),
            BuildProtoBytes(
                new ProtoChannelHeader
                {
                    Kind = ProtoChannelKind.Request,
                    ChannelName = "orders",
                    MessageName = "CreateOrder",
                    ContentType = "application/json",
                    CorrelationId = "corr-12345",
                    Deadline = "2027-01-02T03:04:05.1234567+09:00",
                    FlowId = "0192f3a0-7b1c-7def-8123-456789abcdef",
                    FlowOrigin = ProtoFlowOrigin.Inbound,
                    Source = "svc-a",
                    Topic = "topic-1",
                }
            ),
            BuildProtoBytes(
                new ProtoChannelHeader
                {
                    Kind = ProtoChannelKind.Error,
                    ChannelName = "주문채널",
                    MessageName = "오류메시지",
                    ContentType = "application/octet-stream",
                    CorrelationId = "err-1",
                    ErrorCode = "E_FAIL",
                    ErrorMessage = "실패 사유",
                    FlowId = "0192f3a0-7b1c-7def-8123-456789abcdef",
                    FlowOrigin = (ProtoFlowOrigin)2,
                    Metadata =
                    {
                        new ProtoMetadataEntry { Key = "k1", Value = "v1" },
                        new ProtoMetadataEntry { Key = "한글키", Value = "한글값" },
                    },
                }
            ),
            BuildMetadataWithUnknownsAndDuplicates(),
        };

        var rng = new Random(20270102);
        const int Iterations = 4000;
        var acceptedCount = 0;
        var rejectedCount = 0;

        var fuzzFailures = new List<string>();
        for (var i = 0; i < Iterations; i++)
        {
            var baseBytes = seeds[rng.Next(seeds.Length)];
            var mutated = MutateBytes(rng, baseBytes, seeds);
            try
            {
                var (ok, _) = AssertTryParseWireFieldsMatchesProto(mutated, $"fuzz[{i}]");
                if (ok)
                    acceptedCount++;
                else
                    rejectedCount++;
            }
            catch (Exception ex)
            {
                if (fuzzFailures.Count < 25)
                    fuzzFailures.Add($"fuzz[{i}]: {ex.Message.Replace('\n', ' ')}");
            }
        }
        if (fuzzFailures.Count > 0)
            Assert.Fail(
                $"Fuzz mismatches (showing {fuzzFailures.Count}):\n"
                    + string.Join("\n", fuzzFailures)
            );

        Assert.True(acceptedCount > 100, $"Expected >100 accepted fuzz cases, got {acceptedCount}");
        Assert.True(rejectedCount > 100, $"Expected >100 rejected fuzz cases, got {rejectedCount}");
    }

    [Fact]
    public void TryParseWireFields_matches_ProtoChannelHeader_on_targeted_edge_cases()
    {
        var cases = new (string Name, byte[] Wire)[]
        {
            ("metadata-unknown-fields-and-duplicate-key", BuildMetadataWithUnknownsAndDuplicates()),
            (
                "flow-origin-values",
                Concat(
                    BuildProtoBytes(
                        new ProtoChannelHeader
                        {
                            Kind = ProtoChannelKind.Request,
                            ChannelName = "ch",
                            MessageName = "msg",
                            ContentType = "application/json",
                            FlowOrigin = (ProtoFlowOrigin)2,
                        }
                    ),
                    // Trailing flow_origin varint = 2, then 99, then -1 (10-byte varint)
                    new byte[] { 0x50, 0x02, 0x50, 0x63 },
                    new byte[] { 0x50, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01 }
                )
            ),
            (
                "length-over-32bit-string-field-eof",
                // field 2 (channel_name), length = 0x1_0000_0000 (varint: 80 80 80 80 10), clean EOF
                new byte[] { 0x12, 0x80, 0x80, 0x80, 0x80, 0x10 }
            ),
            (
                "length-over-32bit-string-field-plus1",
                // field 2 (channel_name), length = 0x1_0000_0001 followed by 1 byte 'a'
                new byte[] { 0x12, 0x81, 0x80, 0x80, 0x80, 0x10, 0x61 }
            ),
            (
                "length-over-32bit-metadata-eof",
                // field 13 (metadata), length = 0x1_0000_0000, clean EOF
                new byte[] { 0x6A, 0x80, 0x80, 0x80, 0x80, 0x10 }
            ),
            (
                "length-over-32bit-unknown-eof",
                // field 99 wire type 2, length = 0x1_0000_0000, clean EOF
                new byte[] { 0x9A, 0x06, 0x80, 0x80, 0x80, 0x80, 0x10 }
            ),
            (
                "length-over-32bit-int32-max-plus-1",
                // field 2 (channel_name), length = 0x8000_0000 (varint: 80 80 80 80 08)
                new byte[] { 0x12, 0x80, 0x80, 0x80, 0x80, 0x08, 0x61 }
            ),
            (
                "length-over-32bit-metadata-entry",
                // field 13 (metadata), length = 0x1_0000_0001
                new byte[] { 0x6A, 0x81, 0x80, 0x80, 0x80, 0x10, 0x0A, 0x01, 0x61 }
            ),
            (
                "length-over-32bit-unknown-len-field",
                // field 99 wire type 2 (tag = (99<<3)|2 = 794 -> 0x9A 0x06), length = 0x1_0000_0000
                new byte[] { 0x9A, 0x06, 0x80, 0x80, 0x80, 0x80, 0x10, 0x00 }
            ),
            ("tag-zero", new byte[] { 0x00 }),
            ("tag-field-number-zero", new byte[] { 0x02, 0x00 }),
            (
                "tag-over-32bit",
                // tag varint with bit 32 set (0x1_0000_0008 -> field 1 + high bit)
                new byte[] { 0x88, 0x80, 0x80, 0x80, 0x10, 0x01 }
            ),
            (
                "varint-11-bytes",
                new byte[]
                {
                    0x08,
                    0x81,
                    0x80,
                    0x80,
                    0x80,
                    0x80,
                    0x80,
                    0x80,
                    0x80,
                    0x80,
                    0x80,
                    0x01,
                }
            ),
            (
                "varint-10-bytes-high-bits-set",
                // 10th byte = 0x02 (overflows 64-bit unsigned)
                new byte[] { 0x08, 0x81, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02 }
            ),
            (
                "unmatched-end-group-tag",
                // field 20, wire type 4 (end group) without start group
                new byte[] { 0xA4, 0x01 }
            ),
        };

        var failures = new List<string>();
        foreach (var (name, wire) in cases)
        {
            try
            {
                AssertTryParseWireFieldsMatchesProto(wire, name);
            }
            catch (Exception ex)
            {
                failures.Add($"{name}: {ex.Message.Replace('\n', ' ')}");
            }
        }
        if (failures.Count > 0)
            Assert.Fail($"Targeted mismatches ({failures.Count}):\n" + string.Join("\n", failures));
    }

    [Fact]
    public void DecodeHeader_rejects_flow_origin_257_that_would_wrap_byte_to_inbound()
    {
        var baseBytes = BuildProtoBytes(
            new ProtoChannelHeader
            {
                Kind = ProtoChannelKind.Request,
                ChannelName = "orders",
                MessageName = "Ping",
                ContentType = "application/json",
                CorrelationId = "c-flow",
                FlowId = "0192f3a0-7b1c-7def-8123-456789abcdef",
            }
        );
        // field 10 (flow_origin) = 257 (0x101 -> varint 0x81 0x02), which wraps to 1 (Inbound) if truncated to byte.
        var wire = Concat(baseBytes, new byte[] { 0x50, 0x81, 0x02 });
        Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
            ZLinkEnvelopeCodec.DecodeHeader(wire, validateFlow: true)
        );
    }

    [Fact]
    public void DecodeHeaderView_with_cached_prefix_followed_by_repeated_fixed_fields_matches_ProtoChannelHeader()
    {
        // Warm DecodedHeaderPrefixCache with a unique valid header.
        var initial = new ZLinkEnvelopeHeader(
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
        using var baseWire = ZLinkEnvelopeCodec.EncodeHeader(initial);
        var baseBytes = baseWire.AsReadOnlySpan().ToArray();
        // The cache is shared by the whole process, and an occupied bucket takes a new
        // prefix only on one miss in 64. Decode until this prefix is the cached one.
        var cached = false;
        for (var attempt = 0; attempt < 1024 && !cached; attempt++)
        {
            _ = ZLinkEnvelopeCodec.DecodeHeader(baseBytes, validateFlow: true);
            cached = ZLinkEnvelopeCodec.IsDecodedPrefixCached(baseBytes);
        }
        Assert.True(cached);

        // Append repeated fixed fields (kind=Request, channel_name, message_name, content_type)
        // plus correlation_id after the cached prefix.
        var overrideFields = BuildProtoBytes(
            new ProtoChannelHeader
            {
                Kind = ProtoChannelKind.Request,
                ChannelName = "override-ch",
                MessageName = "OverrideMsg",
                ContentType = "application/x-override",
                CorrelationId = "corr-override",
            }
        );
        var combined = Concat(baseBytes, overrideFields);

        var proto = ProtoChannelHeader.Parser.ParseFrom(combined);
        var decoded = ZLinkEnvelopeCodec.DecodeHeader(combined, validateFlow: true);

        Assert.Equal((ZLinkMessageKind)(int)proto.Kind, decoded.Kind);
        Assert.Equal(proto.ChannelName, decoded.ChannelName);
        Assert.Equal(proto.MessageName, decoded.MessageName);
        Assert.Equal(proto.ContentType, decoded.ContentType);
        Assert.Equal(proto.CorrelationId, decoded.CorrelationId);
    }

    private static byte[] BuildProtoBytes(ProtoChannelHeader proto) => proto.ToByteArray();

    private static byte[] BuildMetadataWithUnknownsAndDuplicates()
    {
        var baseHeader = BuildProtoBytes(
            new ProtoChannelHeader
            {
                Kind = ProtoChannelKind.Request,
                ChannelName = "meta-ch",
                MessageName = "MetaMsg",
                ContentType = "application/json",
                CorrelationId = "c-meta",
            }
        );

        // MetadataEntry 1: unknown varint (field 5), key="dup", unknown fixed64 (field 6), value="first", unknown len (field 7)
        var entry1 = Concat(
            new byte[] { 0x28, 0x2A }, // field 5 varint = 42
            new byte[] { 0x0A, 0x03, (byte)'d', (byte)'u', (byte)'p' }, // key = "dup"
            new byte[] { 0x31, 1, 2, 3, 4, 5, 6, 7, 8 }, // field 6 fixed64
            new byte[] { 0x12, 0x05, (byte)'f', (byte)'i', (byte)'r', (byte)'s', (byte)'t' }, // value = "first"
            new byte[] { 0x3A, 0x02, 0xAA, 0xBB }, // field 7 bytes
            new byte[] { 0x45, 1, 2, 3, 4 } // field 8 fixed32
        );
        // MetadataEntry 2: duplicate key="dup", value="second"
        var entry2 = new byte[]
        {
            0x0A,
            0x03,
            (byte)'d',
            (byte)'u',
            (byte)'p',
            0x12,
            0x06,
            (byte)'s',
            (byte)'e',
            (byte)'c',
            (byte)'o',
            (byte)'n',
            (byte)'d',
        };
        // MetadataEntry 3: unique key="ok", value=""
        var entry3 = new byte[] { 0x0A, 0x02, (byte)'o', (byte)'k' };

        return Concat(
            baseHeader,
            WrapLenField(0x6A, entry1),
            WrapLenField(0x6A, entry2),
            WrapLenField(0x6A, entry3)
        );
    }

    private static byte[] WrapLenField(byte tag, byte[] payload)
    {
        var buf = new byte[
            1 + ZLinkEnvelopeHeaderWire.VarintSize((uint)payload.Length) + payload.Length
        ];
        buf[0] = tag;
        var pos = 1;
        ZLinkEnvelopeHeaderWire.WriteVarint(buf, ref pos, (uint)payload.Length);
        payload.CopyTo(buf, pos);
        return buf;
    }

    private static byte[] Concat(params byte[][] arrays)
    {
        var total = 0;
        foreach (var a in arrays)
            total += a.Length;
        var result = new byte[total];
        var offset = 0;
        foreach (var a in arrays)
        {
            a.CopyTo(result, offset);
            offset += a.Length;
        }
        return result;
    }

    private static byte[] MutateBytes(Random rng, byte[] source, byte[][] seeds)
    {
        var op = rng.Next(6);
        switch (op)
        {
            case 0: // Flip 1..3 random bytes
            {
                var copy = (byte[])source.Clone();
                if (copy.Length == 0)
                    return copy;
                var flips = 1 + rng.Next(3);
                for (var f = 0; f < flips; f++)
                    copy[rng.Next(copy.Length)] = (byte)rng.Next(256);
                return copy;
            }
            case 1: // Truncate to random length
            {
                var len = rng.Next(source.Length + 1);
                return source[..len];
            }
            case 2: // Insert 1..6 random bytes at random offset
            {
                var pos = rng.Next(source.Length + 1);
                var insLen = 1 + rng.Next(6);
                var result = new byte[source.Length + insLen];
                source.AsSpan(0, pos).CopyTo(result);
                for (var j = 0; j < insLen; j++)
                    result[pos + j] = (byte)rng.Next(256);
                source.AsSpan(pos).CopyTo(result.AsSpan(pos + insLen));
                return result;
            }
            case 3: // Delete 1..6 bytes at random offset
            {
                if (source.Length == 0)
                    return source;
                var pos = rng.Next(source.Length);
                var delLen = Math.Min(1 + rng.Next(6), source.Length - pos);
                var result = new byte[source.Length - delLen];
                source.AsSpan(0, pos).CopyTo(result);
                source.AsSpan(pos + delLen).CopyTo(result.AsSpan(pos));
                return result;
            }
            case 4: // Splice two valid headers (tests reordered / repeated fields)
            {
                var other = seeds[rng.Next(seeds.Length)];
                var a = rng.Next(source.Length + 1);
                var b = rng.Next(other.Length + 1);
                return Concat(source[..a], other[b..]);
            }
            default: // Append a crafted tricky fragment (varint / tag / over-32bit length / group)
            {
                byte[][] fragments =
                [
                    [0x12, 0x80, 0x80, 0x80, 0x80, 0x10],
                    [0x50, 0xFF, 0xFF, 0xFF, 0xFF, 0x0F],
                    [0x6A, 0x04, 0x0A, 0x02, 0xC3, 0x28],
                    [0x9A, 0x06, 0x02, 0x01, 0x02],
                    [0xA3, 0x01, 0x08, 0x01, 0xA4, 0x01],
                    [0xA3, 0x01, 0x08, 0x01],
                ];
                return Concat(source, fragments[rng.Next(fragments.Length)]);
            }
        }
    }

    private static (bool Accepted, string? Error) AssertTryParseWireFieldsMatchesProto(
        byte[] wire,
        string caseName
    )
    {
        ProtoChannelHeader? proto = null;
        bool protoOk;
        try
        {
            proto = ProtoChannelHeader.Parser.ParseFrom(wire);
            protoOk = true;
        }
        catch (Exception ex)
            when (ex is Google.Protobuf.InvalidProtocolBufferException or ArgumentException)
        {
            protoOk = false;
        }

        ZLinkEnvelopeHeaderView view = default;
        var viewOk = ZLinkEnvelopeHeaderWire.TryParseWireFields(wire, ref view, out var parseError);

        if (protoOk != viewOk)
        {
            Assert.Fail(
                $"[{caseName}] Acceptance mismatch: ProtoChannelHeader.Parser={protoOk}, "
                    + $"TryParseWireFields={viewOk} (err={parseError}), hex={Convert.ToHexString(wire)}"
            );
        }

        if (!protoOk)
            return (false, parseError);

        Assert.Equal((int)proto!.Kind, (int)view.Kind);
        Assert.Equal(proto.ChannelName, Encoding.UTF8.GetString(view.ChannelNameUtf8));
        Assert.Equal(proto.MessageName, Encoding.UTF8.GetString(view.MessageNameUtf8));
        Assert.Equal(proto.ContentType, Encoding.UTF8.GetString(view.ContentTypeUtf8));

        Assert.Equal(proto.HasCorrelationId, view.HasCorrelationId);
        if (proto.HasCorrelationId)
            Assert.Equal(proto.CorrelationId, Encoding.UTF8.GetString(view.CorrelationIdUtf8));

        Assert.Equal(proto.HasDeadline, view.HasDeadline);
        if (proto.HasDeadline)
            Assert.Equal(proto.Deadline, Encoding.UTF8.GetString(view.DeadlineUtf8));

        Assert.Equal(proto.HasErrorCode, view.HasErrorCode);
        if (proto.HasErrorCode)
            Assert.Equal(proto.ErrorCode, Encoding.UTF8.GetString(view.ErrorCodeUtf8));

        Assert.Equal(proto.HasErrorMessage, view.HasErrorMessage);
        if (proto.HasErrorMessage)
            Assert.Equal(proto.ErrorMessage, Encoding.UTF8.GetString(view.ErrorMessageUtf8));

        Assert.Equal(proto.HasFlowId, view.HasFlowId);
        if (proto.HasFlowId)
            Assert.Equal(proto.FlowId, Encoding.UTF8.GetString(view.FlowIdUtf8));

        Assert.Equal(proto.HasFlowOrigin, view.HasFlowOrigin);
        if (proto.HasFlowOrigin)
            Assert.Equal((int)proto.FlowOrigin, (int)view.FlowOrigin);

        Assert.Equal(proto.HasSource, view.HasSource);
        if (proto.HasSource)
            Assert.Equal(proto.Source, Encoding.UTF8.GetString(view.SourceUtf8));

        Assert.Equal(proto.HasTopic, view.HasTopic);
        if (proto.HasTopic)
            Assert.Equal(proto.Topic, Encoding.UTF8.GetString(view.TopicUtf8));

        if (proto.Metadata.Count == 0)
        {
            Assert.Null(view.Metadata);
            Assert.False(view.MetadataHasDuplicate);
        }
        else
        {
            var expectedMeta = new Dictionary<string, string>(StringComparer.Ordinal);
            var expectedDup = false;
            foreach (var entry in proto.Metadata)
            {
                if (!expectedMeta.TryAdd(entry.Key, entry.Value))
                    expectedDup = true;
            }
            Assert.Equal(expectedDup, view.MetadataHasDuplicate);
            Assert.NotNull(view.Metadata);
            Assert.Equal(expectedMeta.Count, view.Metadata!.Count);
            foreach (var (k, v) in expectedMeta)
                Assert.Equal(v, view.Metadata[k]);
        }

        return (true, null);
    }
}
