using System.Buffers.Binary;
using System.Text;
using Zlink.Framework.Codecs;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using StringValue = Google.Protobuf.WellKnownTypes.StringValue;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class MessagingHotPathWireTests
{
    // Vectors emitted by protoc --encode=zlink.framework.service.v1.ServiceRecord
    // from the pinned service-wire schema.
    private const string MultipartDescriptorHex =
        "0A175A4C696E6B4672616D65776F726B4D756C746970617274121D6170706C69636174696F6E2F782D7A6C696E6B2D6D756C746970617274";

    public static IEnumerable<object?[]> ServiceApplicationHeadVectors()
    {
        yield return
        [
            (int)Pb.ServiceRecord.CommandOneofCase.NodeSend,
            false,
            null,
            "82013A1238" + MultipartDescriptorHex,
        ];
        yield return
        [
            (int)Pb.ServiceRecord.CommandOneofCase.NodeSend,
            true,
            null,
            "82014D0A110A0F0A0674656E616E741205616C7068611238" + MultipartDescriptorHex,
        ];
        yield return
        [
            (int)Pb.ServiceRecord.CommandOneofCase.NodeRequest,
            false,
            null,
            "8A014408FFFFFFFFFFFFFFFF7F1A38" + MultipartDescriptorHex,
        ];
        yield return
        [
            (int)Pb.ServiceRecord.CommandOneofCase.NodeRequest,
            true,
            null,
            "8A015708FFFFFFFFFFFFFFFF7F12110A0F0A0674656E616E741205616C7068611A38"
                + MultipartDescriptorHex,
        ];

        (string Channel, string TextHex, string SendPrefix, string RequestPrefix)[] channels =
        [
            ("a", "61", "92013D0A01", "9A014708FFFFFFFFFFFFFFFF7F1201"),
            ("bench", "62656E6368", "9201410A05", "9A014B08FFFFFFFFFFFFFFFF7F1205"),
            ("한글", "ED959CEAB880", "9201420A06", "9A014C08FFFFFFFFFFFFFFFF7F1206"),
            (
                new string('a', 255),
                string.Concat(Enumerable.Repeat("61", 255)),
                "9201BC020AFF01",
                "9A01C60208FFFFFFFFFFFFFFFF7F12FF01"
            ),
            (
                new string('한', 85),
                string.Concat(Enumerable.Repeat("ED959C", 85)),
                "9201BC020AFF01",
                "9A01C60208FFFFFFFFFFFFFFFF7F12FF01"
            ),
            (
                string.Concat(Enumerable.Repeat("😀", 63)) + "한",
                string.Concat(Enumerable.Repeat("F09F9880", 63)) + "ED959C",
                "9201BC020AFF01",
                "9A01C60208FFFFFFFFFFFFFFFF7F12FF01"
            ),
        ];
        foreach (var (channel, text, sendPrefix, requestPrefix) in channels)
        foreach (var metadata in new[] { false, true })
        {
            yield return
            [
                (int)Pb.ServiceRecord.CommandOneofCase.ChannelSend,
                metadata,
                channel,
                sendPrefix + text + "1238" + MultipartDescriptorHex,
            ];
            yield return
            [
                (int)Pb.ServiceRecord.CommandOneofCase.ChannelRequest,
                metadata,
                channel,
                requestPrefix + text + "1A38" + MultipartDescriptorHex,
            ];
        }
    }

    [Theory]
    [InlineData("empty", "0000000100000000")]
    [InlineData("binary", "00000003000000030102030000000000000003FF0080")]
    public void Framework_multipart_matches_literal_golden_bytes(string name, string goldenHex)
    {
        byte[][] parts =
            name == "empty"
                ?
                [
                    [],
                ]
                :
                [
                    [1, 2, 3],
                    [],
                    [255, 0, 128],
                ];
        var expected = Convert.FromHexString(goldenHex);
        var malformed = (byte[])expected.Clone();
        malformed[3] = 0; // A multipart payload requires at least one part.
        Assert.False(ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipart(malformed, out _));
        using var malformedNative = Message.From(malformed);
        Assert.False(
            ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(malformedNative, out _)
        );
        var memories = parts.Select(static part => (ReadOnlyMemory<byte>)part).ToArray();
        Assert.Equal(
            expected,
            ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(memories)
        );
        var messages = parts.Select(static part => Message.From(part)).ToArray();
        try
        {
            Assert.Equal(
                expected,
                ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(messages)
            );
            using var native = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayloadMessage(
                messages
            );
            Assert.Equal(expected, native.ToArray());
            Assert.True(
                ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(native, out var view)
            );
            Assert.Equal(parts.Length, view.Count);
            for (var index = 0; index < parts.Length; index++)
                Assert.Equal(parts[index], view.GetSpan(index).ToArray());
            for (var length = 0; length < expected.Length; length++)
                Assert.False(
                    ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipart(
                        expected.AsSpan(0, length),
                        out _
                    )
                );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(messages);
        }
    }

    [Theory]
    [MemberData(nameof(ServiceApplicationHeadVectors))]
    public void Service_application_heads_match_independent_golden_bytes(
        int commandId,
        bool metadata,
        string? channel,
        string goldenHex
    )
    {
        var command = (Pb.ServiceRecord.CommandOneofCase)commandId;
        var correlation = command
            is Pb.ServiceRecord.CommandOneofCase.NodeRequest
                or Pb.ServiceRecord.CommandOneofCase.ChannelRequest
            ? (ulong)long.MaxValue
            : 0;
        var expected = Convert.FromHexString(goldenHex);
        Pb.MetadataFrame? frame = metadata
            ? new()
            {
                Items =
                {
                    new Pb.MetadataEntry { Key = "tenant", Value = "alpha" },
                },
            }
            : null;
        using var part = ZLinkEnvelopeCodec.EncodeHeader(
            Header(ZLinkMessageKind.Request, "correlation")
        );
        var native = ZLinkManagedMeshNode.CreateApplicationWire(
            (WireCommand)command,
            correlation,
            channel,
            [part],
            frame
        );
        try
        {
            Assert.Single(native);
            Assert.True(ZLinkRecordCodec.TryRead(native, ZLinkRecordKind.Service, out var record));
            var payloadBytes = record.PayloadLength;
            Assert.Equal(
                expected,
                ZLinkServiceWireCodec.EncodeApplicationRecord(
                    (WireCommand)command,
                    correlation,
                    channel,
                    frame,
                    payloadBytes
                )
            );
            Assert.Equal(expected, record.Head.ToArray());
            Assert.True(
                ZLinkServiceWireCodec.TryDecodeServiceRecord(
                    expected,
                    out var decoded,
                    out _,
                    payloadBytes
                )
            );
            Assert.Equal(command, decoded.CommandCase);
            Assert.Equal(
                channel,
                decoded.ChannelSend?.ChannelName ?? decoded.ChannelRequest?.ChannelName
            );
            Assert.Equal(
                correlation,
                decoded.NodeRequest?.Correlation ?? decoded.ChannelRequest?.Correlation ?? 0
            );
            Assert.Equal(
                channel is null ? frame : null,
                decoded.NodeSend?.Metadata ?? decoded.NodeRequest?.Metadata
            );
            if (channel is not null)
            {
                Assert.True(
                    ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(
                        record,
                        out var view
                    )
                );
                using var receivedHeader = Message.From(view.GetSpan(0));
                var decodedHeader = ZLinkEnvelopeCodec.DecodeHeader(receivedHeader);
                if (metadata)
                    Assert.Equal("alpha", decodedHeader.Metadata!["tenant"]);
                else
                    Assert.Null(decodedHeader.Metadata);
            }
            for (var length = 0; length < expected.Length; length++)
                Assert.False(
                    ZLinkServiceWireCodec.TryDecodeServiceRecord(
                        expected.AsSpan(0, length),
                        out _,
                        out _,
                        payloadBytes
                    )
                );
            Assert.False(
                ZLinkServiceWireCodec.TryDecodeServiceRecord(
                    [.. expected, 0],
                    out _,
                    out _,
                    payloadBytes
                )
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(native);
        }
    }

    [Theory]
    [InlineData(RequestResult.Ok, 0u, false, "A2011008FFFFFFFFFFFFFFFF7F100122024200")]
    [InlineData(
        RequestResult.Ok,
        0u,
        true,
        "A2014A08FFFFFFFFFFFFFFFF7F1001220242002A38" + MultipartDescriptorHex
    )]
    [InlineData(RequestResult.TimedOut, 0u, false, "A2011008FFFFFFFFFFFFFFFF7F106622024200")]
    [InlineData(
        RequestResult.NotFound,
        (uint)Pb.FrameworkErrorCode.ActorRouteNotFound,
        false,
        "A2011208FFFFFFFFFFFFFFFF7F1067180222024200"
    )]
    [InlineData(
        RequestResult.InternalError,
        (uint)Pb.FrameworkErrorCode.RequestFailed,
        false,
        "A2011208FFFFFFFFFFFFFFFF7F106A181222024200"
    )]
    [InlineData(
        RequestResult.ProtocolError,
        (uint)Pb.FrameworkErrorCode.RequestProtocolError,
        false,
        "A2011208FFFFFFFFFFFFFFFF7F1069181122024200"
    )]
    public void Service_reply_heads_match_independent_golden_bytes(
        RequestResult terminal,
        uint failure,
        bool hasPayload,
        string goldenHex
    )
    {
        const ulong correlation = long.MaxValue;
        var expected = Convert.FromHexString(goldenHex);
        using var payload = hasPayload ? Message.From(new byte[] { 0, 1, 255 }) : null;
        var encoded = ZLinkServiceWireCodec.EncodeInstanceSpotReply(
            correlation,
            terminal,
            failure,
            payload?.Size,
            Pb.MeshOperationKind.NodeRequest
        );
        Assert.Equal(expected, encoded);
        using var native = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            encoded,
            payload is null ? default : payload.AsReadOnlySpan()
        );
        Assert.True(RawMeshPeerAdmission.ServiceHead([native]).SequenceEqual(expected));
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeInstanceSpotReply(
                [native],
                out var decoded,
                Pb.MeshOperationKind.NodeRequest
            )
        );
        Assert.Equal(correlation, decoded.Correlation);
        Assert.Equal((int)terminal, decoded.TerminalResult);
        Assert.Equal(failure, decoded.FailureCode);
        if (payload is not null)
            Assert.Equal(new byte[] { 0, 1, 255 }, payload.ToArray());
        for (var length = 0; length < expected.Length; length++)
            Assert.False(
                ZLinkServiceWireCodec.TryDecodeServiceRecord(
                    expected.AsSpan(0, length),
                    out _,
                    out _,
                    payload?.Size,
                    Pb.MeshOperationKind.NodeRequest
                )
            );
    }

    public static IEnumerable<object?[]> InvalidServiceText()
    {
        foreach (
            var text in new[]
            {
                null,
                "",
                "\0",
                "a\0b",
                new string('a', 256),
                new string('한', 86),
                new string('a', 254) + "한",
            }
        )
            yield return [text];
    }

    [Theory]
    [MemberData(nameof(InvalidServiceText))]
    public void Service_text_rejection_is_shared_by_array_and_native_encoders(string? text)
    {
        using var payload = Message.From("body");
        foreach (var command in new[] { WireCommand.ChannelSend, WireCommand.ChannelRequest })
        {
            var correlation = command == WireCommand.ChannelRequest ? 1UL : 0;
            Assert.ThrowsAny<ArgumentException>(() =>
                ZLinkServiceWireCodec.EncodeApplicationRecord(command, correlation, text, null, 1)
            );
            Assert.ThrowsAny<ArgumentException>(() =>
                ZLinkMessageParts.DisposeAll(
                    ZLinkManagedMeshNode.CreateApplicationWire(
                        command,
                        correlation,
                        text,
                        [payload],
                        null
                    )
                )
            );
        }
    }

    [Theory]
    [InlineData((int)WireCommand.NodeRequest, 0UL)]
    [InlineData((int)WireCommand.NodeRequest, ulong.MaxValue)]
    [InlineData((int)WireCommand.ChannelRequest, 0UL)]
    [InlineData((int)WireCommand.ChannelRequest, ulong.MaxValue)]
    [InlineData((int)WireCommand.Reply, 0UL)]
    public void Service_application_rejects_invalid_command_or_correlation(
        int commandId,
        ulong correlation
    )
    {
        using var payload = Message.From("body");
        var command = (WireCommand)commandId;
        Assert.ThrowsAny<ArgumentException>(() =>
            ZLinkServiceWireCodec.EncodeApplicationRecord(command, correlation, "bench", null, 1)
        );
        Assert.ThrowsAny<ArgumentException>(() =>
            ZLinkMessageParts.DisposeAll(
                ZLinkManagedMeshNode.CreateApplicationWire(
                    command,
                    correlation,
                    "bench",
                    [payload],
                    null
                )
            )
        );
    }

    [Theory]
    [InlineData(0UL, RequestResult.Ok, 0u, "A20106100122024200")]
    [InlineData(1UL, (RequestResult)(-1), 0u, "A20106080122024200")]
    [InlineData(
        1UL,
        RequestResult.Ok,
        (uint)Pb.FrameworkErrorCode.ActorRouteNotFound,
        "A2010A08011001180222024200"
    )]
    [InlineData(1UL, RequestResult.NotFound, 0u, "A201080801106722024200")]
    [InlineData(
        1UL,
        RequestResult.InternalError,
        (uint)Pb.FrameworkErrorCode.ActorRouteNotFound,
        "A2010A0801106A180222024200"
    )]
    [InlineData(1UL, RequestResult.ProtocolError, 999u, "A2010B0801106918E80722024200")]
    public void Service_reply_rejection_is_shared_by_encoder_and_ingress(
        ulong correlation,
        RequestResult terminal,
        uint failure,
        string goldenHex
    )
    {
        Assert.ThrowsAny<ArgumentException>(() =>
            ZLinkServiceWireCodec.EncodeInstanceSpotReply(
                correlation,
                terminal,
                failure,
                null,
                Pb.MeshOperationKind.NodeRequest
            )
        );
        using var invalid = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            Convert.FromHexString(goldenHex)
        );
        Assert.False(
            ZLinkServiceWireCodec.TryDecodeInstanceSpotReply(
                [invalid],
                out _,
                Pb.MeshOperationKind.NodeRequest
            )
        );
    }

    [Theory]
    [InlineData(null)]
    [InlineData("한글 and \t control characters")]
    public void Direct_reply_matches_the_header_and_body_multipart_wire(string? body)
    {
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Response,
            "채널",
            "",
            ZLinkEnvelopeCodec.DefaultContentType,
            "req-1",
            null,
            null,
            null,
            null
        )
        {
            Metadata = new Dictionary<string, string> { ["b"] = "2", ["a"] = "1" },
        };
        var parts = ZLinkEnvelopeCodec.EncodeParts(header, body, typeof(string), null);
        try
        {
            using var direct = ZLinkEnvelopeCodec.EncodeMultipart(
                header,
                body,
                typeof(string),
                null
            );
            Assert.Equal(
                ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(parts),
                direct.ToArray()
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(17)]
    public void BorrowedPayloadPreservesAllPartRangesAndOwnedMemory(int count)
    {
        var parts = Enumerable
            .Range(0, count)
            .Select(index => Message.From(new byte[index]))
            .ToArray();
        try
        {
            using var frame = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayloadMessage(
                parts
            );
            Assert.True(
                ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(frame, out var view)
            );
            Assert.Equal(count, view.Count);
            for (var index = 0; index < count; index++)
            {
                Assert.Equal(index, view.GetSpan(index).Length);
                Assert.True(view.GetSpan(index).Overlaps(frame.AsReadOnlySpan()) || index == 0);
            }
            Assert.Throws<ArgumentOutOfRangeException>(() => view.GetSpan(count));
            var retained = view.GetMemory(count - 1);
            frame.Dispose();
            Assert.Equal(new byte[count - 1], retained.ToArray());
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    [Fact]
    public void BorrowedTwoPartPayloadDecodingDoesNotAllocate()
    {
        using var header = Message.From("header"u8);
        using var body = Message.From(new byte[1024]);
        using var frame = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayloadMessage([
            header,
            body,
        ]);
        for (var index = 0; index < 32; index++)
            ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(frame, out _);

        var allocated = PerCallAllocation.MinWindow(
            () =>
            {
                if (
                    !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(
                        frame,
                        out var view
                    )
                    || view.Count != 2
                    || view.GetSpan(1).Length != 1024
                )
                    throw new InvalidOperationException(
                        "The borrowed payload must preserve both parts."
                    );
            },
            1024
        );
        Assert.Equal(0L, allocated);
    }

    private const string CommandHeader =
        "08031204776972651a077061796c6f616422106170706c69636174696f6e2f6a736f6e";
    private const string RequestHeader =
        "08011204776972651a077061796c6f616422106170706c69636174696f6e2f6a736f6e2a0a636f72722d6669786564";
    private const string ResponseHeader =
        "08021204776972651a077061796c6f616422106170706c69636174696f6e2f6a736f6e2a0a636f72722d6669786564";
    private const string ErrorHeader =
        "08051204776972651a077061796c6f616422106170706c69636174696f6e2f6a736f6e2a0a636f72722d66697865643a064661696c6564420d6669786564206661696c757265";
    private const string ProtobufHeader =
        "08011204776972651a077061796c6f616422166170706c69636174696f6e2f782d70726f746f6275662a0a636f72722d6669786564";
    private const string PartSerializerHeader =
        "08011204776972651a077061796c6f616422176170706c69636174696f6e2f782d776972652d706172742a0a636f72722d6669786564";

    public static IEnumerable<object[]> HeaderVectors()
    {
        yield return [(int)ZLinkMessageKind.Command, null!, null!, null!, CommandHeader];
        yield return [(int)ZLinkMessageKind.Request, "corr-fixed", null!, null!, RequestHeader];
        yield return [(int)ZLinkMessageKind.Response, "corr-fixed", null!, null!, ResponseHeader];
        yield return
        [
            (int)ZLinkMessageKind.Error,
            "corr-fixed",
            "Failed",
            "fixed failure",
            ErrorHeader,
        ];
    }

    [Theory]
    [MemberData(nameof(HeaderVectors))]
    public void Envelope_header_matches_fixed_wire_vector(
        int kind,
        string? correlationId,
        string? errorCode,
        string? errorMessage,
        string expectedHex
    )
    {
        var header = Header((ZLinkMessageKind)kind, correlationId, errorCode, errorMessage);
        using var encoded = ZLinkEnvelopeCodec.EncodeHeader(header);

        Assert.Equal(Convert.FromHexString(expectedHex), encoded.ToArray());
    }

    [Theory]
    [InlineData(1024)]
    [InlineData(4096)]
    public void Framework_multipart_matches_reference_frame_for_large_payload(int payloadSize)
    {
        var payload = Enumerable
            .Range(0, payloadSize)
            .Select(static index => (byte)(index % 251))
            .ToArray();
        var headerBytes = Convert.FromHexString(RequestHeader);
        using var header = Message.From(headerBytes);
        using var body = Message.From(payload);

        var encoded = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload([header, body]);

        Assert.Equal(ReferenceMultipartPayload(headerBytes, payload), encoded);
        Assert.Equal(
            ReferenceMultipartPayload(headerBytes, payload),
            ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(
                new ReadOnlyMemory<byte>[] { headerBytes, payload }
            )
        );
        using var native = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayloadMessage([
            header,
            body,
        ]);
        Assert.Equal(encoded, native.ToArray());
        Assert.True(
            ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(native, out var view)
        );
        Assert.Equal(headerBytes, view.GetSpan(0).ToArray());
        Assert.Equal(payload, view.GetSpan(1).ToArray());
        Assert.True(
            ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipart(encoded, out var decoded)
        );
        try
        {
            Assert.Equal(headerBytes, decoded[0].ToArray());
            Assert.Equal(payload, decoded[1].ToArray());
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(decoded);
        }
    }

    [Fact]
    public void Protobuf_serializer_keeps_fixed_content_type_header_and_body_bytes()
    {
        var codecs = new ZLinkCodecRegistryBuilder();

        var parts = ZLinkEnvelopeCodec.EncodeParts(
            Header(ZLinkMessageKind.Request, "corr-fixed"),
            new StringValue { Value = "wire" },
            typeof(StringValue),
            codecs
        );
        try
        {
            Assert.Equal(Convert.FromHexString(ProtobufHeader), parts[0].ToArray());
            Assert.Equal(
                new byte[] { 0x0A, 0x04, (byte)'w', (byte)'i', (byte)'r', (byte)'e' },
                parts[1].ToArray()
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    [Fact]
    public void Correlated_header_with_deadline_flow_and_metadata_roundtrips()
    {
        var header = Header(ZLinkMessageKind.Request, "0000000000000048") with
        {
            Deadline = new DateTimeOffset(2026, 9, 10, 12, 34, 56, TimeSpan.FromHours(9)).AddTicks(
                1234567
            ),
            Topic = "topic/one",
            Source = "node-a",
            FlowId = "0196f7c2-4cb4-7cc8-89d4-2d6aee6fca2d",
            FlowOrigin = ZLinkFlowOrigin.Application,
            Metadata = new Dictionary<string, string> { ["first"] = "a\"b", ["second"] = "한글<&" },
        };
        using var encoded = ZLinkEnvelopeCodec.EncodeHeader(header);
        var decoded = ZLinkEnvelopeCodec.DecodeHeader(encoded);
        // Decode keeps the wire text; deadline format is not a decode rule (#4352).
        Assert.Equal("2026-09-10T12:34:56.1234567+09:00", decoded.DeadlineText);
        Assert.Equal(header.CorrelationId, decoded.CorrelationId);
        Assert.Equal(header.FlowId, decoded.FlowId);
        Assert.Equal(header.Metadata, decoded.Metadata);
        using var reencoded = ZLinkEnvelopeCodec.EncodeHeader(decoded);
        Assert.Equal(encoded.ToArray(), reencoded.ToArray());
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1024)]
    [InlineData(4096)]
    public void Typed_json_envelope_and_final_multipart_match_fixed_wire_bytes(int length)
    {
        var value = new JsonWireValue(new string('x', length), long.MinValue, ulong.MaxValue);
        var expectedBody = Encoding.UTF8.GetBytes(
            "{\"text\":\""
                + new string('x', length)
                + "\",\"signed\":\"-9223372036854775808\",\"unsigned\":\"18446744073709551615\"}"
        );
        var parts = ZLinkEnvelopeCodec.EncodeParts(
            Header(ZLinkMessageKind.Request, "corr-fixed"),
            value,
            typeof(JsonWireValue),
            null
        );
        try
        {
            Assert.Equal(Convert.FromHexString(RequestHeader), parts[0].ToArray());
            Assert.Equal(expectedBody, parts[1].ToArray());
            using var wire = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayloadMessage(
                parts
            );
            Assert.Equal(
                ReferenceMultipartPayload(Convert.FromHexString(RequestHeader), expectedBody),
                wire.ToArray()
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    private sealed record JsonWireValue(string Text, long Signed, ulong Unsigned);

    [Fact]
    public void Part_serializer_keeps_fixed_content_type_header_and_body_bytes()
    {
        var codecs = new ZLinkCodecRegistryBuilder();
        codecs.AddSerializer(
            "application/x-wire-part",
            new FixedPartSerializer(),
            static type => type == typeof(WireValue)
        );

        var parts = ZLinkEnvelopeCodec.EncodeParts(
            Header(ZLinkMessageKind.Request, "corr-fixed"),
            new WireValue(),
            typeof(WireValue),
            codecs
        );
        try
        {
            Assert.Equal(Convert.FromHexString(PartSerializerHeader), parts[0].ToArray());
            Assert.Equal(new byte[] { 0xC0, 0xDE, 0x48, 0x4F, 0x54 }, parts[1].ToArray());
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    private static ZLinkEnvelopeHeader Header(
        ZLinkMessageKind kind,
        string? correlationId = null,
        string? errorCode = null,
        string? errorMessage = null
    ) =>
        new(
            kind,
            "wire",
            "payload",
            ZLinkEnvelopeCodec.DefaultContentType,
            correlationId,
            null,
            null,
            errorCode,
            errorMessage
        );

    internal static byte[] ReferenceMultipartPayload(params byte[][] parts)
    {
        var result = new byte[sizeof(uint) + parts.Sum(static part => sizeof(uint) + part.Length)];
        var offset = 0;
        BinaryPrimitives.WriteUInt32BigEndian(result.AsSpan(offset), checked((uint)parts.Length));
        offset += sizeof(uint);
        foreach (var part in parts)
        {
            BinaryPrimitives.WriteUInt32BigEndian(
                result.AsSpan(offset),
                checked((uint)part.Length)
            );
            offset += sizeof(uint);
            part.CopyTo(result, offset);
            offset += part.Length;
        }

        return result;
    }

    private sealed class WireValue { }

    [Fact]
    public void Wrapped_typed_message_uses_the_same_owned_part_serializer_as_direct_envelopes()
    {
        var codecs = new ZLinkCodecRegistryBuilder();
        codecs.AddSerializer(
            "application/x-wire-part",
            new FixedPartSerializer(),
            static type => type == typeof(WireValue)
        );
        var value = ZLinkMessage.From(new WireValue());
        using var raw = value.ToRawMessage(codecs);
        var parts = ZLinkEnvelopeCodec.EncodeParts(
            Header(ZLinkMessageKind.Request, "corr-fixed"),
            value,
            typeof(ZLinkMessage),
            codecs
        );
        try
        {
            Assert.Equal(new byte[] { 0xC0, 0xDE, 0x48, 0x4F, 0x54 }, raw.ToArray());
            Assert.Equal(raw.ToArray(), parts[1].ToArray());
            Assert.Equal(Convert.FromHexString(PartSerializerHeader), parts[0].ToArray());
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    private sealed class FixedPartSerializer : IZLinkMessageSerializer, IZLinkMessagePartSerializer
    {
        public ZLinkEncodedPayload Serialize(object value, Type type) =>
            throw new Xunit.Sdk.XunitException("The part serializer path must not use Serialize.");

        public object? Deserialize(ZLinkEncodedPayload payload, Type type) =>
            throw new NotSupportedException();

        public Message SerializePart(object value, Type type) =>
            Message.From(new byte[] { 0xC0, 0xDE, 0x48, 0x4F, 0x54 });
    }
}
