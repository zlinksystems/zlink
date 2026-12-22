using System.Buffers.Binary;
using Google.Protobuf;
using Google.Protobuf.Reflection;
using Google.Protobuf.WellKnownTypes;
using Zlink.Framework.Codecs;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ProtobufNativePayloadTests
{
    [Fact]
    public void Reply_header_rejects_invalid_utf8_in_string_fields()
    {
        var codecs = Codecs();
        var bytes = Convert.FromHexString("08011201ff1a016d220178");
        using var header = Message.From(bytes);
        using var body = Message.From(new byte[] { 10, 1, 1 });
        IReadOnlyList<Message> parts = new[] { header, body };
        var failure = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkEnvelopeReplyDecoder.Decode<BytesValue>(parts, "empty", "error", codecs)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, failure.Kind);
        using var packed = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayloadMessage(
            parts
        );
        Assert.True(
            ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(packed, out var view)
        );
        var borrowed = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkEnvelopeReplyDecoder.Decode<BytesValue>(
                parts,
                "empty",
                "error",
                codecs,
                applicationPayloadView: view
            )
        );
        Assert.Equal(failure.Kind, borrowed.Kind);
        Assert.Equal(failure.Message, borrowed.Message);
    }

    [Theory]
    [InlineData(1024)]
    [InlineData(4096)]
    public void Reply_decode_is_equivalent_for_identical_parts_and_borrowed_view(int size)
    {
        var codecs = Codecs();
        var value = new BytesValue { Value = ByteString.CopyFrom(new byte[size]) };
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Response,
            "bench",
            "BenchPayload",
            "application/x-protobuf",
            "reply-1",
            null,
            null,
            null,
            null
        );
        var parts = ZLinkEnvelopeCodec.EncodeParts(header, value, typeof(BytesValue), codecs);
        try
        {
            using var packed = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayloadMessage(
                parts
            );
            Assert.True(
                ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(packed, out var view)
            );
            for (var i = 0; i < parts.Count; i++)
                Assert.True(parts[i].AsReadOnlySpan().SequenceEqual(view.GetSpan(i)));
            var direct = ZLinkEnvelopeReplyDecoder.Decode<BytesValue>(
                parts,
                "empty",
                "error",
                codecs
            );
            var borrowed = ZLinkEnvelopeReplyDecoder.Decode<BytesValue>(
                parts,
                "empty",
                "error",
                codecs,
                applicationPayloadView: view
            );
            Assert.Equal(value, direct);
            Assert.Equal(direct, borrowed);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    [Theory]
    [InlineData("ff", new byte[] { 10, 1, 1 })]
    [InlineData("0809", new byte[] { 10, 1, 1 })]
    [InlineData("0802", new byte[] { 10, 1, 1 })]
    [InlineData("0803", new byte[] { 10, 1, 1 })]
    [InlineData(
        "080212017222166170706c69636174696f6e2f782d70726f746f627566",
        new byte[] { 10, 5, 1 }
    )]
    public void Malformed_reply_rejection_is_equivalent_for_parts_and_borrowed_view(
        string headerHex,
        byte[] bytes
    )
    {
        var codecs = Codecs();
        using var header = Message.From(Convert.FromHexString(headerHex));
        using var body = Message.From(bytes);
        IReadOnlyList<Message> parts = new[] { header, body };
        using var packed = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayloadMessage(
            parts
        );
        Assert.True(
            ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(packed, out var view)
        );
        var direct = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkEnvelopeReplyDecoder.Decode<BytesValue>(parts, "empty", "error", codecs)
        );
        var borrowed = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkEnvelopeReplyDecoder.Decode<BytesValue>(
                parts,
                "empty",
                "error",
                codecs,
                applicationPayloadView: view
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, direct.Kind);
        Assert.Equal(direct.Kind, borrowed.Kind);
        Assert.Equal(direct.Message, borrowed.Message);
        Assert.Equal(direct.InnerException?.GetType(), borrowed.InnerException?.GetType());
    }

#if DEBUG
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Node_request_writes_one_native_payload_and_one_wire_list(bool metadata)
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new Zlink.Framework.Runtime.Service.ZLinkManagedMeshNode(
            context,
            "native-wire-count"
        );
        using var payload = Message.From("payload");
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        var counts = new Dictionary<string, int>();
        var disposed = 0;
        ZLinkMessageParts.DisposingObserver.Value = _ => Interlocked.Increment(ref disposed);
        ZLinkApplicationPayloadEnvelopeCodec.EncodingObserver.Value = name =>
            counts[name] = counts.GetValueOrDefault(name) + 1;
        try
        {
            await Record.ExceptionAsync(async () =>
                await node.RequestToNodeDirectAsync(
                    RoutingId.From("missing"),
                    [payload],
                    SendFlags.None,
                    metadata
                        ? ZLinkMeshMetadataCodec.CreateWireMetadata(
                            new Dictionary<string, string> { ["trace"] = "value" }
                        )
                        : default,
                    TimeSpan.FromSeconds(5),
                    cancelled.Token
                )
            );
            Assert.Equal(0, counts.GetValueOrDefault("packed-array"));
            Assert.Equal(1, counts.GetValueOrDefault("packed-write"));
            Assert.Equal(1, counts.GetValueOrDefault("wire-list"));
            Assert.Equal(1, disposed);
        }
        finally
        {
            ZLinkApplicationPayloadEnvelopeCodec.EncodingObserver.Value = null;
            ZLinkMessageParts.DisposingObserver.Value = null;
        }
    }
#endif

    public static IEnumerable<object[]> RequestWireCases() =>
        from metadata in new[] { false, true }
        from count in new[] { 1, 2, 3 }
        from size in new[] { 0, 4096, 262144 }
        select new object[] { metadata, count, size };

    [Theory]
    [MemberData(nameof(RequestWireCases))]
    public void Native_request_matches_packed_wire(bool metadata, int count, int size)
    {
        var inputs = Enumerable.Range(0, count).Select(i => new byte[size + i]).ToArray();
        var parts = inputs.Select(static bytes => Message.From(bytes)).ToArray();
        var meta = metadata
            ? ZLinkMeshMetadataCodec.CreateWireMetadata(
                new Dictionary<string, string> { ["trace"] = "value" }
            )
            : null;
        try
        {
            // Independent protoc ServiceRecord bytes. The payload size is validation context only.
            var head = Convert.FromHexString(
                metadata
                    ? "8a015608ffffffffffffffff7f12100a0e0a057472616365120576616c75651a380a175a4c696e6b4672616d65776f726b4d756c746970617274121d6170706c69636174696f6e2f782d7a6c696e6b2d6d756c746970617274"
                    : "8a014408ffffffffffffffff7f1a380a175a4c696e6b4672616d65776f726b4d756c746970617274121d6170706c69636174696f6e2f782d7a6c696e6b2d6d756c746970617274"
            );
            byte[][] expected = [head, MessagingHotPathWireTests.ReferenceMultipartPayload(inputs)];
            var actual = ZLinkManagedMeshNode.CreateApplicationWire(
                WireCommand.NodeRequest,
                long.MaxValue,
                null,
                parts,
                meta
            );
            try
            {
                Assert.Single(actual);
                Assert.True(
                    ZLinkRecordCodec.TryRead(actual, ZLinkRecordKind.Service, out var record)
                );
                Assert.Equal(expected[0], record.Head.ToArray());
                Assert.Equal(expected[1], record.Payload.ToArray());
                Assert.True(
                    ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(
                        record,
                        out var view
                    )
                );
                Assert.Equal(count, view.Count);
                for (var i = 0; i < count; i++)
                    Assert.True(parts[i].AsReadOnlySpan().SequenceEqual(view.GetSpan(i)));
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(actual);
            }
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public void Native_multipart_rejects_invalid_count_and_lengths(int field)
    {
        using var part = Message.From("body");
        using var packed = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayloadMessage([
            part,
        ]);
        var bytes = packed.ToArray();
        var at = field switch
        {
            0 => 0,
            1 => 4,
            2 => 0,
            _ => 4,
        };
        BinaryPrimitives.WriteUInt32BigEndian(bytes.AsSpan(at), field < 2 ? uint.MaxValue : 0);
        using var invalid = Message.From(bytes);
        Assert.False(ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(invalid, out _));
        Assert.False(ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipart(bytes, out _));
        Assert.False(ZLinkApplicationPayloadEnvelopeCodec.TrySliceMultipartPayload(bytes, out _));
    }

    [Theory]
    [InlineData(
        (byte)Pb.ServiceRecord.CommandOneofCase.NodeSend,
        0UL,
        null,
        "82013A1238",
        "82014D0A110A0F0A0674656E616E741205616C7068611238"
    )]
    [InlineData(
        (byte)Pb.ServiceRecord.CommandOneofCase.NodeRequest,
        (ulong)long.MaxValue,
        null,
        "8A014408FFFFFFFFFFFFFFFF7F1A38",
        "8A015708FFFFFFFFFFFFFFFF7F12110A0F0A0674656E616E741205616C7068611A38"
    )]
    [InlineData(
        (byte)Pb.ServiceRecord.CommandOneofCase.ChannelSend,
        0UL,
        "채널",
        "9201420A06ECB184EB84901238",
        "9201420A06ECB184EB84901238"
    )]
    [InlineData(
        (byte)Pb.ServiceRecord.CommandOneofCase.ChannelRequest,
        1UL,
        "channel",
        "9A0145080112076368616E6E656C1A38",
        "9A0145080112076368616E6E656C1A38"
    )]
    public void Native_application_header_matches_protoc_bytes(
        byte commandValue,
        ulong correlation,
        string? channel,
        string plainPrefix,
        string metadataPrefix
    )
    {
        const string descriptor =
            "0A175A4C696E6B4672616D65776F726B4D756C746970617274121D6170706C69636174696F6E2F782D7A6C696E6B2D6D756C746970617274";
        var command = (WireCommand)commandValue;
        using var part = ZLinkEnvelopeCodec.EncodeHeader(
            new(
                ZLinkMessageKind.Request,
                channel ?? "route",
                "packet",
                "application/json",
                "corr",
                null,
                null,
                null,
                null
            )
        );
        var metadata = new Pb.MetadataFrame
        {
            Items =
            {
                new Pb.MetadataEntry { Key = "tenant", Value = "alpha" },
            },
        };
        foreach (
            var (frame, goldenPrefix) in new[]
            {
                ((Pb.MetadataFrame?)null, plainPrefix),
                (metadata, metadataPrefix),
            }
        )
        {
            var expected = Convert.FromHexString(goldenPrefix + descriptor);
            var native = ZLinkManagedMeshNode.CreateApplicationWire(
                command,
                correlation,
                channel,
                [part],
                frame
            );
            try
            {
                Assert.Single(native);
                Assert.True(
                    ZLinkRecordCodec.TryRead(native, ZLinkRecordKind.Service, out var record)
                );
                Assert.Equal(expected, record.Head.ToArray());
                Assert.Equal(
                    expected,
                    ZLinkServiceWireCodec.EncodeApplicationRecord(
                        command,
                        correlation,
                        channel,
                        frame,
                        record.PayloadLength
                    )
                );
                Assert.True(
                    ZLinkServiceWireCodec.TryDecodeServiceRecord(
                        record.Head,
                        out var decoded,
                        out _,
                        record.PayloadLength
                    )
                );
                Assert.Equal(
                    correlation,
                    decoded.NodeRequest?.Correlation ?? decoded.ChannelRequest?.Correlation ?? 0
                );
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(native);
            }
        }

        if (correlation == 0)
        {
            // The schema has no correlation field on one-way records.
            Assert.DoesNotContain(
                Pb.ServiceRecord.Descriptor.FindFieldByNumber(commandValue)
                    .MessageType.Fields.InFieldNumberOrder(),
                field => field.Name == "correlation"
            );
        }
        else
        {
            Assert.Throws<ArgumentException>(() =>
                ZLinkMessageParts.DisposeAll(
                    ZLinkManagedMeshNode.CreateApplicationWire(command, 0, channel, [part], null)
                )
            );
            Assert.Throws<ArgumentException>(() =>
                ZLinkServiceWireCodec.EncodeApplicationRecord(command, 0, channel, null, 1)
            );
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Durable_wire_is_disposed_once_before_submission(bool waitForReadiness)
    {
        using var cancellation = new CancellationTokenSource();
        var wire = new[] { Message.From("owned-wire") };
#if DEBUG
        var disposed = 0;
#endif
        var attempts = 0;
#if DEBUG
        ZLinkMessageParts.DisposingObserver.Value = _ => Interlocked.Increment(ref disposed);
#endif
        try
        {
            if (!waitForReadiness)
                cancellation.Cancel();
            var clock = new ControllableTimeProvider();
            var pending = ZLinkDurableRequest
                .RequestAsync<string>(
                    wire,
                    clock.GetTimestamp(),
                    TimeSpan.FromSeconds(5),
                    (_, _, _) =>
                    {
                        attempts++;
                        throw new InvalidOperationException();
                    },
                    cancellation.Token,
                    () => new(1, 0, new TaskCompletionSource().Task),
                    clock
                )
                .AsTask();
            if (waitForReadiness)
            {
                Assert.False(pending.IsCompleted);
#if DEBUG
                Assert.Equal(0, disposed);
#endif
                cancellation.Cancel();
            }
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending);
            Assert.Equal(0, attempts);
#if DEBUG
            Assert.Equal(1, disposed);
#endif
        }
        finally
        {
#if DEBUG
            ZLinkMessageParts.DisposingObserver.Value = null;
#endif
        }
    }

    [Fact]
    public async Task Retired_request_disposes_a_late_native_reply_once()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "late-native-reply");
        using var cancellation = new CancellationTokenSource();
        var physical = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task observation = Task.CompletedTask;
#if DEBUG
        var disposed = 0;
        ZLinkMessageParts.DisposingObserver.Value = _ => Interlocked.Increment(ref disposed);
#endif
        try
        {
            var caller = node.RunDeadlineRequestAsync<IReadOnlyList<Message>>(
                TimeSpan.FromSeconds(5),
                cancellation.Token,
                completion => completion.Parts,
                (operation, _) =>
                {
                    observation = node.ObserveNativeDeadlineReplyAsync(
                        operation,
                        physical.Task,
                        completion => completion.Parts
                    );
                    started.SetResult();
                    return observation;
                }
            );
            await started.Task;
            cancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => caller);
#if DEBUG
            Assert.Equal(0, disposed);
#endif
            physical.SetResult([Message.From("late")]);
            await observation;
#if DEBUG
            Assert.Equal(1, disposed);
#endif
        }
        finally
        {
#if DEBUG
            ZLinkMessageParts.DisposingObserver.Value = null;
#endif
        }
    }

    private const int AllocationPayloadSize = 1024;
    private const int AllocationIterations = 1024;
    private const int AllocationWarmupIterations = 256;

    [Fact]
    public void Buffered_message_encoding_allocates_only_the_final_native_owner()
    {
        var codecs = Codecs();
        var value = new BytesValue { Value = ByteString.CopyFrom(new byte[AllocationPayloadSize]) };
        var size = value.CalculateSize();
        var directBytes = SteadyBytes(() =>
        {
            using var direct = Message.Allocate(size);
            value.WriteTo(direct.AsSpan());
        });
        var encodedBytes = SteadyBytes(() =>
        {
            using var encoded = ZLinkEnvelopeCodec.EncodeBody(value, typeof(BytesValue), codecs);
        });
        Assert.Equal(directBytes, encodedBytes);
    }

    [Fact]
    public void Public_serialization_transfers_the_protobuf_buffer_without_a_second_copy()
    {
        var codecs = Codecs();
        Assert.True(codecs.TryGetSerializer("application/x-protobuf", out var serializer));
        var value = new BytesValue { Value = ByteString.CopyFrom(new byte[AllocationPayloadSize]) };
        var directBytes = SteadyBytes(() => ZLinkEncodedPayload.FromOwned(value.ToByteArray()));
        var encodedBytes = SteadyBytes(() => serializer.Serialize(value, typeof(BytesValue)));
        Assert.True(
            encodedBytes <= directBytes,
            $"Public serialization allocated {encodedBytes} bytes; owned buffer control allocated {directBytes} bytes."
        );
    }

    [Fact]
    public void Envelope_encode_does_not_allocate_a_managed_payload_sized_buffer()
    {
        const int size = 262144;
        const int iterations = 16;
        var codecs = Codecs();
        var value = new BytesValue { Value = ByteString.CopyFrom(new byte[size]) };
        var expected = value.ToByteArray();
        for (var index = 0; index < iterations; index++)
        {
            using var warmup = ZLinkEnvelopeCodec.EncodeBody(value, typeof(BytesValue), codecs);
            Assert.Equal(expected, warmup.ToArray());
        }
        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var index = 0; index < iterations; index++)
        {
            using var part = ZLinkEnvelopeCodec.EncodeBody(value, typeof(BytesValue), codecs);
            Assert.Equal(expected.Length, part.Size);
        }
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        Assert.True(allocated < (long)size * iterations / 4, $"managed bytes: {allocated}");
    }

    [Fact]
    public void Envelope_and_public_serializers_preserve_fixed_protobuf_bytes()
    {
        var codecs = Codecs();
        Assert.True(codecs.TryGetSerializer("application/x-protobuf", out var serializer));
        var spanDeserializer = Assert.IsAssignableFrom<IZLinkMessageSpanDeserializer>(serializer);
        var value = new StringValue { Value = "wire" };
        byte[] expected = [0x0a, 0x04, 0x77, 0x69, 0x72, 0x65];

        using var part = ZLinkEnvelopeCodec.EncodeBody(value, typeof(StringValue), codecs);
        var publicPayload = serializer.Serialize(value, typeof(StringValue));

        Assert.Equal(expected, part.ToArray());
        Assert.Equal(expected, publicPayload.Bytes.ToArray());
        Assert.Equal(
            value,
            spanDeserializer.Deserialize(part.AsReadOnlySpan(), typeof(StringValue))
        );
        Assert.Equal(value, serializer.Deserialize(publicPayload, typeof(StringValue)));
        value.Value = "changed";
        Assert.Equal(expected, publicPayload.Bytes.ToArray());
    }

    [Theory]
    [InlineData(0)]
    [InlineData(4096)]
    [InlineData(262144)]
    public void Span_decode_retains_an_owned_value_after_message_disposal(int size)
    {
        var codecs = Codecs();
        var value = new BytesValue { Value = ByteString.CopyFrom(new byte[size]) };
        Assert.True(codecs.TryGetSerializer("application/x-protobuf", out var serializer));
        var spanDeserializer = Assert.IsAssignableFrom<IZLinkMessageSpanDeserializer>(serializer);
        BytesValue decoded;
        using (
            var part = ZLinkEnvelopeCodec.EncodeBody(
                value,
                typeof(BytesValue),
                codecs,
                out var contentType
            )
        )
        {
            Assert.Equal("application/x-protobuf", contentType);
            Assert.Equal(value.ToByteArray(), part.ToArray());
            decoded = Assert.IsType<BytesValue>(
                spanDeserializer.Deserialize(part.AsReadOnlySpan(), typeof(BytesValue))
            );
        }

        Assert.Equal(value, decoded);
    }

    [Fact]
    public void Multipart_view_decode_allocates_only_the_owned_protobuf_body()
    {
        const int payloadSize = 262144;
        const int iterations = 16;
        var codecs = Codecs();
        var value = new BytesValue { Value = ByteString.CopyFrom(new byte[payloadSize]) };
        using var header = Message.From("header");
        using var body = ZLinkEnvelopeCodec.EncodeBody(value, typeof(BytesValue), codecs);
        using var frame = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayloadMessage([
            header,
            body,
        ]);
        for (var index = 0; index < iterations; index++)
        {
            Assert.True(
                ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(frame, out var warmup)
            );
            _ = ZLinkEnvelopeCodec.DecodeBody(
                warmup,
                typeof(BytesValue),
                "application/x-protobuf",
                codecs
            );
        }

        var before = GC.GetAllocatedBytesForCurrentThread();
        BytesValue? decoded = null;
        for (var index = 0; index < iterations; index++)
        {
            if (!ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(frame, out var view))
                throw new InvalidOperationException("The fixed multipart frame must decode.");
            decoded = (BytesValue)
                ZLinkEnvelopeCodec.DecodeBody(
                    view,
                    typeof(BytesValue),
                    "application/x-protobuf",
                    codecs
                )!;
        }
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        Assert.Equal(value, decoded);
        // ByteString owns one decoded payload array. A native-to-managed frame
        // copy before parsing would add a second payload-sized allocation.
        Assert.True(
            allocated < (long)payloadSize * iterations * 5 / 4,
            $"managed bytes: {allocated}"
        );
    }

    [Fact]
    public void Envelope_serializer_preserves_support_for_legacy_IMessage_implementations()
    {
        var codecs = Codecs();
        var value = new LegacyMessage();
        using var part = ZLinkEnvelopeCodec.EncodeBody(value, typeof(LegacyMessage), codecs);

        Assert.Equal(new byte[] { 0x0a, 0x02, 0x6f, 0x6b }, part.ToArray());
    }

    // Smallest window of AllocationIterations calls after the same call path has been warmed.
    private static long SteadyBytes(Action call) =>
        PerCallAllocation.MinWindow(call, AllocationIterations, warmup: AllocationWarmupIterations);

    private static ZLinkCodecRegistryBuilder Codecs()
    {
        var codecs = new ZLinkCodecRegistryBuilder();
        return codecs;
    }

    private sealed class LegacyMessage : IMessage
    {
        public MessageDescriptor Descriptor => StringValue.Descriptor;

        public int CalculateSize() => 4;

        public void WriteTo(CodedOutputStream output)
        {
            output.WriteRawTag(0x0a);
            output.WriteString("ok");
        }

        public void MergeFrom(CodedInputStream input) => throw new NotSupportedException();
    }
}
