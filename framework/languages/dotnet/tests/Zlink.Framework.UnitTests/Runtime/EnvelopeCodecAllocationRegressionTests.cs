using System.Text;
using Google.Protobuf;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime;
using Xunit.Abstractions;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class EnvelopeCodecAllocationRegressionTests(ITestOutputHelper output)
{
    private const int Iterations = 128;
    private const int WindowCalls = 1024;

    [Fact]
    public void WarmChannelHeaderEncodeAndDecodeStayWithinMeasuredAllocationBudgets()
    {
        var source = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Request,
            "route",
            "request",
            "application/json",
            "request-correlation",
            new DateTimeOffset(2030, 1, 2, 3, 4, 5, TimeSpan.FromHours(2)).AddTicks(1234567),
            null,
            null,
            null
        )
        {
            FlowId = "0192f3a0-7b1c-7def-8123-456789abcdef",
            FlowOrigin = ZLinkFlowOrigin.Inbound,
            Metadata = new Dictionary<string, string> { ["tenant"] = "alpha" },
        };
        using var wire = ZLinkEnvelopeCodec.EncodeHeader(source);
        ZLinkEnvelopeHeader? decoded = null;

        var encodeBytes =
            PerCallAllocation.MinWindow(
                () =>
                {
                    using var encoded = ZLinkEnvelopeCodec.EncodeHeader(source);
                },
                WindowCalls,
                warmup: Iterations
            ) / WindowCalls;
        var decodeBytes =
            PerCallAllocation.MinWindow(
                () => decoded = ZLinkEnvelopeCodec.DecodeHeader(wire),
                WindowCalls,
                warmup: Iterations
            ) / WindowCalls;

        output.WriteLine($"channel header: encode={encodeBytes}, decode={decodeBytes} B/call");
        Assert.True(encodeBytes <= 872, $"Encode allocated {encodeBytes} B; limit=872 B.");
        Assert.True(decodeBytes <= 880, $"Decode allocated {decodeBytes} B; limit=880 B.");
        Assert.Equal("request-correlation", decoded!.CorrelationId);
        Assert.Equal(source.Metadata, decoded.Metadata);
    }

    [Fact]
    public void WarmChannelHeaderDecodeVariantsStayWithinAllocationBudgets()
    {
        var sendSource = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Command,
            "orders",
            "CreateOrder",
            "application/json",
            null,
            null,
            null,
            null,
            null
        );
        var requestSource = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Request,
            "orders",
            "GetOrder",
            "application/json",
            "corr-0123456789abcdef",
            null,
            null,
            null,
            null
        );
        using var sendWire = ZLinkEnvelopeCodec.EncodeHeader(sendSource);
        using var requestWire = ZLinkEnvelopeCodec.EncodeHeader(requestSource);
        ZLinkEnvelopeHeader? decoded = null;

        var sendBytes =
            PerCallAllocation.MinWindow(
                () => decoded = ZLinkEnvelopeCodec.DecodeHeader(sendWire, validateFlow: false),
                WindowCalls,
                warmup: Iterations
            ) / WindowCalls;
        var requestBytes =
            PerCallAllocation.MinWindow(
                () => decoded = ZLinkEnvelopeCodec.DecodeHeader(requestWire, validateFlow: false),
                WindowCalls,
                warmup: Iterations
            ) / WindowCalls;

        const int benchIters = 200_000;
        var sw = System.Diagnostics.Stopwatch.StartNew();
        for (var i = 0; i < benchIters; i++)
            decoded = ZLinkEnvelopeCodec.DecodeHeader(sendWire, validateFlow: false);
        sw.Stop();
        var sendNs = sw.Elapsed.TotalNanoseconds / benchIters;

        sw.Restart();
        for (var i = 0; i < benchIters; i++)
            decoded = ZLinkEnvelopeCodec.DecodeHeader(requestWire, validateFlow: false);
        sw.Stop();
        var requestNs = sw.Elapsed.TotalNanoseconds / benchIters;

        output.WriteLine(
            $"decode variants: send={sendBytes} B/call ({sendNs:F1} ns/op), request={requestBytes} B/call ({requestNs:F1} ns/op)"
        );
        Assert.NotNull(decoded);
        Assert.True(sendBytes <= 184, $"Send decode allocated {sendBytes} B; limit=184 B.");
        Assert.True(
            requestBytes <= 248,
            $"Request decode allocated {requestBytes} B; limit=248 B."
        );
    }

    [Fact]
    public void WarmHeaderWriteAndViewDecodeEliminateHeaderAndDeadlineAllocations()
    {
        var deadline = new DateTimeOffset(2030, 1, 2, 3, 4, 5, TimeSpan.FromHours(2)).AddTicks(
            1234567
        );
        var sendPrepared = new ZLinkEnvelopeCodec.PreparedEncoding();
        var requestPrepared = new ZLinkEnvelopeCodec.PreparedEncoding();
        var replyPrepared = new ZLinkEnvelopeCodec.PreparedEncoding();

        var sendWrite = new ZLinkEnvelopeHeaderWrite
        {
            Kind = ZLinkMessageKind.Command,
            ChannelName = "orders",
            MessageName = "CreateOrder",
            ContentType = "application/json",
            Encoding = sendPrepared,
        };
        var requestWrite = new ZLinkEnvelopeHeaderWrite
        {
            Kind = ZLinkMessageKind.Request,
            ChannelName = "orders",
            MessageName = "GetOrder",
            ContentType = "application/json",
            CorrelationId = "corr-0123456789abcdef",
            Deadline = deadline,
            Encoding = requestPrepared,
        };
        var replyWrite = new ZLinkEnvelopeHeaderWrite
        {
            Kind = ZLinkMessageKind.Response,
            ChannelName = "orders",
            MessageName = string.Empty,
            ContentType = "application/json",
            CorrelationId = "corr-0123456789abcdef",
            Encoding = replyPrepared,
        };

        using var sendWire = ZLinkEnvelopeCodec.EncodeHeader(in sendWrite);
        using var requestWire = ZLinkEnvelopeCodec.EncodeHeader(in requestWrite);
        using var replyWire = ZLinkEnvelopeCodec.EncodeHeader(in replyWrite);
        var sendSpanBytes = sendWire.AsReadOnlySpan().ToArray();
        var requestSpanBytes = requestWire.AsReadOnlySpan().ToArray();
        var replySpanBytes = replyWire.AsReadOnlySpan().ToArray();

        // Write path: only the native Message wrapper (32 B) is allocated; 0 B for header/deadline!
        var sendWriteBytes =
            PerCallAllocation.MinWindow(
                () =>
                {
                    using var m = ZLinkEnvelopeCodec.EncodeHeader(in sendWrite);
                },
                WindowCalls,
                warmup: Iterations
            ) / WindowCalls;
        var reqTick = 0;
        var requestWriteBytes =
            PerCallAllocation.MinWindow(
                () =>
                {
                    var req = requestWrite with { Deadline = deadline.AddTicks(++reqTick) };
                    using var m = ZLinkEnvelopeCodec.EncodeHeader(in req);
                },
                WindowCalls,
                warmup: Iterations
            ) / WindowCalls;
        var replyWriteBytes =
            PerCallAllocation.MinWindow(
                () =>
                {
                    using var m = ZLinkEnvelopeCodec.EncodeHeader(in replyWrite);
                },
                WindowCalls,
                warmup: Iterations
            ) / WindowCalls;

        // Read path: DecodeHeaderView + ToDispatchHeader
        ZLinkDispatchHeader sendDispatched = default;
        var sendViewBytes =
            PerCallAllocation.MinWindow(
                () =>
                {
                    sendDispatched = ZLinkEnvelopeCodec.DecodeDispatchHeader(
                        sendSpanBytes,
                        validateFlow: false
                    );
                },
                WindowCalls,
                warmup: Iterations
            ) / WindowCalls;

        ZLinkDispatchHeader reqDispatched = default;
        var reqViewBytes =
            PerCallAllocation.MinWindow(
                () =>
                {
                    var v = ZLinkEnvelopeCodec.DecodeHeaderView(
                        requestSpanBytes,
                        validateFlow: false
                    );
                    reqDispatched = v.ToDispatchHeader(validateFlow: false);
                },
                WindowCalls,
                warmup: Iterations
            ) / WindowCalls;

        string replyContentType = string.Empty;
        var replyViewBytes =
            PerCallAllocation.MinWindow(
                () =>
                {
                    var v = ZLinkEnvelopeCodec.DecodeHeaderView(
                        replySpanBytes,
                        validateFlow: false
                    );
                    replyContentType = v.GetContentType();
                },
                WindowCalls,
                warmup: Iterations
            ) / WindowCalls;

        const int benchIters = 200_000;
        var sw = System.Diagnostics.Stopwatch.StartNew();
        for (var i = 0; i < benchIters; i++)
        {
            using var m = ZLinkEnvelopeCodec.EncodeHeader(in sendWrite);
        }
        sw.Stop();
        var sendWriteNs = sw.Elapsed.TotalNanoseconds / benchIters;

        sw.Restart();
        for (var i = 0; i < benchIters; i++)
        {
            var req = requestWrite with { Deadline = deadline.AddTicks(i & 0xFFFF) };
            using var m = ZLinkEnvelopeCodec.EncodeHeader(in req);
        }
        sw.Stop();
        var reqWriteNs = sw.Elapsed.TotalNanoseconds / benchIters;

        sw.Restart();
        for (var i = 0; i < benchIters; i++)
        {
            using var m = ZLinkEnvelopeCodec.EncodeHeader(in replyWrite);
        }
        sw.Stop();
        var replyWriteNs = sw.Elapsed.TotalNanoseconds / benchIters;

        sw.Restart();
        for (var i = 0; i < benchIters; i++)
        {
            sendDispatched = ZLinkEnvelopeCodec.DecodeDispatchHeader(
                sendSpanBytes,
                validateFlow: false
            );
        }
        sw.Stop();
        var sendViewNs = sw.Elapsed.TotalNanoseconds / benchIters;

        sw.Restart();
        for (var i = 0; i < benchIters; i++)
        {
            var v = ZLinkEnvelopeCodec.DecodeHeaderView(requestSpanBytes, validateFlow: false);
            reqDispatched = v.ToDispatchHeader(validateFlow: false);
        }
        sw.Stop();
        var reqViewNs = sw.Elapsed.TotalNanoseconds / benchIters;

        sw.Restart();
        for (var i = 0; i < benchIters; i++)
        {
            var v = ZLinkEnvelopeCodec.DecodeHeaderView(replySpanBytes, validateFlow: false);
            replyContentType = v.GetContentType();
        }
        sw.Stop();
        var replyViewNs = sw.Elapsed.TotalNanoseconds / benchIters;

        output.WriteLine(
            $"write(struct): send={sendWriteBytes} B ({sendWriteNs:F1} ns), request+deadline={requestWriteBytes} B ({reqWriteNs:F1} ns), reply={replyWriteBytes} B ({replyWriteNs:F1} ns)"
        );
        output.WriteLine(
            $"read(view): send={sendViewBytes} B ({sendViewNs:F1} ns), request+deadline={reqViewBytes} B ({reqViewNs:F1} ns), reply={replyViewBytes} B ({replyViewNs:F1} ns)"
        );

        Assert.Equal("CreateOrder", sendDispatched.MessageName);
        Assert.Equal("corr-0123456789abcdef", reqDispatched.CorrelationId);
        Assert.Equal(deadline, reqDispatched.Deadline);
        Assert.Equal("application/json", replyContentType);

        // Write allocates only Message wrapper (32 B); 0 B for header/deadline!
        Assert.True(sendWriteBytes <= 32, $"sendWrite allocated {sendWriteBytes} B; limit=32 B.");
        Assert.True(
            requestWriteBytes <= 32,
            $"requestWrite allocated {requestWriteBytes} B; limit=32 B."
        );
        Assert.True(
            replyWriteBytes <= 32,
            $"replyWrite allocated {replyWriteBytes} B; limit=32 B."
        );
        // Send & reply view decodes allocate 0 B; request view decode copies only CorrelationId (~64 B)!
        Assert.Equal(0, sendViewBytes);
        Assert.Equal(0, replyViewBytes);
        Assert.True(reqViewBytes <= 72, $"reqView allocated {reqViewBytes} B; limit=72 B.");
    }

    [Theory]
    [InlineData((int)Pb.ServiceRecord.CommandOneofCase.NodeSend)]
    [InlineData((int)Pb.ServiceRecord.CommandOneofCase.NodeRequest)]
    [InlineData((int)Pb.ServiceRecord.CommandOneofCase.ChannelSend)]
    [InlineData((int)Pb.ServiceRecord.CommandOneofCase.ChannelRequest)]
    public void NativeServiceApplicationHeadAllocatesOnlyOneMessage(int commandId)
    {
        var command = (WireCommand)commandId;
        var correlation = command is WireCommand.NodeRequest or WireCommand.ChannelRequest
            ? 1UL
            : 0;
        var channel = command is WireCommand.ChannelSend or WireCommand.ChannelRequest
            ? "bench"
            : null;
        var bytes =
            PerCallAllocation.MinWindow(
                () =>
                {
                    using var head = ZLinkServiceWireCodec.EncodeNativeApplicationHead(
                        command,
                        correlation,
                        channel,
                        null,
                        1
                    );
                },
                WindowCalls,
                warmup: Iterations
            ) / WindowCalls;
        output.WriteLine($"application command={commandId}: {bytes} B/head; budget=32 B/head");
        Assert.True(bytes <= 32, $"Application command {commandId}: {bytes}/32 B/head.");
    }

    [Fact]
    public void NativeServiceReplyHeadAllocatesOnlyOneMessage()
    {
        var bytes =
            PerCallAllocation.MinWindow(
                () =>
                {
                    using var head = ZLinkServiceWireCodec.EncodeNativeApplicationReply(1, null);
                },
                WindowCalls,
                warmup: Iterations
            ) / WindowCalls;
        output.WriteLine($"reply: {bytes} B/head; budget=32 B/head");
        Assert.True(bytes <= 32, $"Reply: {bytes}/32 B/head.");
    }

    [Fact]
    public void TypedActorReplyCopiesOnlyTheHeaderOverOneThousandDecodes()
    {
        const int decodeCount = 1000;
        const int allocationLimit = 1024 * 1024;
        // JSON whitespace enlarges the native frame without enlarging the decoded value.
        using var reply = ActorReply(
            Encoding.UTF8.GetBytes("{\"text\":\"reply\"}" + new string(' ', 65536))
        );
        Message[] parts = [reply];
        for (var i = 0; i < Iterations; i++)
            _ = ZLinkActorReplyDecoder.Decode<Probe>(parts);

        Probe? decoded = null;
        var start = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < decodeCount; i++)
            decoded = ZLinkActorReplyDecoder.Decode<Probe>(parts);
        var bytes = GC.GetAllocatedBytesForCurrentThread() - start;

        Assert.Equal("reply", decoded!.Text);
        output.WriteLine($"typed Actor reply: {bytes} B/{decodeCount} decodes");
        // Budget covers decoded headers and values; a full frame copy costs over 65 MB.
        Assert.True(bytes <= allocationLimit, $"Actor reply decode allocated {bytes} bytes.");
    }

    [Fact]
    public void MetadataEncodePreservesUtf8WireBytes()
    {
        var metadata = new ZLinkMessageMetadata(
            new Dictionary<string, string> { ["키"] = "한글", ["empty"] = "" }
        );
        // Encoded independently with protoc from the pinned wire schema.
        var expected = Convert.FromHexString(
            "8201560a1a0a090a05656d70747912000a0d0a03ed82a41206ed959ceab880"
                + "12380a175a4c696e6b4672616d65776f726b4d756c746970617274121d6170706c69636174696f6e2f782d7a6c696e6b2d6d756c746970617274"
        );
        var encoded = ZLinkServiceWireCodec.EncodeApplicationRecord(
            WireCommand.NodeSend,
            0,
            null,
            ZLinkMeshMetadataCodec.CreateWireMetadata(metadata),
            payloadBytes: 0
        );
        Assert.Equal(expected, encoded);
        Assert.True(ZLinkServiceWireCodec.TryDecodeServiceRecord(expected, out var wire, out _, 0));
        var decoded = ZLinkMeshMetadataCodec.ProjectWireMetadata(wire.NodeSend.Metadata);
        Assert.Equal("한글", decoded.Find("키"));
        Assert.Equal("", decoded.Find("empty"));
    }

    [Fact]
    public void TerminalActorReplyDoesNotCopyThePayload()
    {
        using var small = ActorReply(1024);
        using var large = ActorReply(65536);
        Message[] smallParts = [small];
        Message[] largeParts = [large];
        var smallBytes = PerCallAllocation.MinWindow(
            () => ZLinkActorReplyDecoder.DecodeTerminal(smallParts),
            WindowCalls
        );
        var largeBytes = PerCallAllocation.MinWindow(
            () => ZLinkActorReplyDecoder.DecodeTerminal(largeParts),
            WindowCalls
        );
        output.WriteLine($"terminal small={smallBytes}, large={largeBytes} B/window");
        Assert.True(
            largeBytes <= smallBytes,
            $"Payload growth added {largeBytes - smallBytes} managed B/window."
        );
    }

    [Fact]
    public void MetadataDecodeDoesNotAllocateUtf8EncodersPerEntry()
    {
        // This fixture is a MetadataFrame independently encoded with protoc.
        var frame = Pb.MetadataFrame.Parser.ParseFrom(
            Convert.FromHexString(
                "0a100a0674656e616e741206ed959ceab8800a0c0a0574726163651203616263"
            )
        );
        ZLinkMessageMetadata? decoded = null;
        var bytes = PerCallAllocation.MinWindow(
            () => decoded = ZLinkMeshMetadataCodec.ProjectWireMetadata(frame),
            WindowCalls
        );
        Assert.Equal("한글", decoded!.Find("tenant"));
        Assert.Equal("abc", decoded.Find("trace"));
        output.WriteLine($"metadata decode={bytes} B/window");
        // The parsed entries are reused when creating the immutable handler snapshot.
        Assert.True(
            bytes <= 700L * WindowCalls,
            $"Metadata decode allocated {bytes} B/{WindowCalls} calls."
        );
    }

    [Fact]
    public void DefaultWrappedEncodeAllocatesNoRegistry()
    {
        var value = new Probe("wrapped");
        var wrapped = ZLinkMessage.From(value);
        var directBytes = PerCallAllocation.MinWindow(
            () =>
            {
                using var encoded = ZLinkEnvelopeCodec.EncodeBody(value, typeof(Probe), null);
            },
            WindowCalls
        );
        var wrappedBytes = PerCallAllocation.MinWindow(
            () =>
            {
                using var encoded = ZLinkEnvelopeCodec.EncodeBody(
                    wrapped,
                    typeof(ZLinkMessage),
                    null
                );
            },
            WindowCalls
        );
        output.WriteLine($"encode direct={directBytes}, wrapped={wrappedBytes} B/window");
        Assert.Equal(directBytes, wrappedBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void DefaultWrappedDecodeAllocatesNoRegistry(bool borrowed)
    {
        var codecs = new ZLinkCodecRegistryBuilder();
        using var body = Message.From("{\"text\":\"wrapped\"}");
        using var header = ZLinkEnvelopeCodec.EncodeHeader(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Command,
                "codec",
                "probe",
                "application/json",
                null,
                null,
                null,
                null,
                null
            )
        );
        using var frame = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayloadMessage([
            header,
            body,
        ]);
        Assert.True(
            ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(frame, out var view)
        );
        ZLinkMessage? result = null;
        void Decode(ZLinkCodecRegistryBuilder? registry)
        {
            result = borrowed
                ? (ZLinkMessage)
                    ZLinkEnvelopeCodec.DecodeBody(
                        view,
                        typeof(ZLinkMessage),
                        "application/json",
                        registry
                    )!
                : (ZLinkMessage)
                    ZLinkEnvelopeCodec.DecodeBody(
                        body,
                        typeof(ZLinkMessage),
                        "application/json",
                        registry
                    )!;
        }
        var explicitBytes = PerCallAllocation.MinWindow(() => Decode(codecs), WindowCalls);
        var defaultBytes = PerCallAllocation.MinWindow(() => Decode(null), WindowCalls);
        Assert.Equal("wrapped", result!.Decode<Probe>().Text);
        output.WriteLine(
            $"borrowed={borrowed}: explicit={explicitBytes}, default={defaultBytes} B/window"
        );
        Assert.Equal(explicitBytes, defaultBytes);
    }

    [Fact]
    public void SnapshotTransfersTheSerializerOwnedBuffer()
    {
        var serializer = new OwnedSerializer();
        var codecs = new ZLinkCodecRegistryBuilder();
        codecs.AddSerializer("application/x-owned", serializer);
        var source = new MutableProbe { Text = "before" };
        var snapshot = ZLinkMessage.From(source).Snapshot(codecs);
        var owned = serializer.LastPayload.Bytes;
        source.Text = "after";
        // ReadOnlyMemory equality checks the backing owner, offset and length.
        Assert.True(
            owned.Equals(snapshot.Decode<ReadOnlyMemory<byte>>()),
            "Snapshot copied the serializer-owned buffer."
        );
        Assert.Equal("before", snapshot.Decode<MutableProbe>().Text);
        using var raw = snapshot.ToRawMessage(codecs);
        Assert.Equal("before", raw.GetString());
    }

    private static Message ActorReply(int size) => ActorReply(new byte[size]);

    private static Message ActorReply(byte[] payload)
    {
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Response,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(1),
            string.Empty,
            ZlinkStreamMetadata.Empty
        );
        return Message.From(
            ZLinkStreamFrameCodec.Encode(
                ZLinkStreamProtocolDefaults.EncodeHeader(header).Span,
                payload
            )
        );
    }

    private sealed record Probe(string Text);

    private sealed class MutableProbe
    {
        public string Text { get; set; } = "";
    }

    private sealed class OwnedSerializer : IZLinkMessageSerializer
    {
        public ZLinkEncodedPayload LastPayload { get; private set; }

        public ZLinkEncodedPayload Serialize(object value, Type type)
        {
            LastPayload = ZLinkEncodedPayload.From(
                Encoding.UTF8.GetBytes(((MutableProbe)value).Text)
            );
            return LastPayload;
        }

        public object Deserialize(ZLinkEncodedPayload payload, Type type) =>
            new MutableProbe { Text = Encoding.UTF8.GetString(payload.Bytes.Span) };
    }
}
