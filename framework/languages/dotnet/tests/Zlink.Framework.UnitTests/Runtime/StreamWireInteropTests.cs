using System.Collections.Concurrent;
using System.Reflection;
using System.Text;
using Microsoft.Extensions.Logging;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Streams;
using ConnectorClosingCodec = Systems.Zlink.Stream.Connector.Runtime.Protocol.ZlinkStreamSessionClosingCodec;
using ConnectorFrameCodec = Systems.Zlink.Stream.Connector.Runtime.Protocol.Framing.ZlinkStreamFrameCodec;
using ConnectorHeaderCodec = Systems.Zlink.Stream.Connector.Runtime.Protocol.ZlinkStreamHeaderCodec;
using CoreFrameCodec = Zlink.Framework.Runtime.Streams.ZLinkStreamFrameCodec;
using CoreHeaderCodec = Zlink.Framework.Runtime.Streams.ZLinkStreamHeaderCodec;

namespace Zlink.Framework.UnitTests;

public sealed class StreamWireInteropTests
{
    [Fact]
    public void Server_inbound_ping_responds_with_pong_without_a_liveness_sweep()
    {
        var socket = DispatchProxy.Create<IZLinkBackendStreamSocket, CapturingStreamSocketProxy>();
        var capture = (CapturingStreamSocketProxy)(object)socket;
        var stream = new ZLinkManagedStream(
            socket,
            RoutingId.From("heartbeat-session"),
            new ZLinkCodecRegistryBuilder()
        );
        var ping = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Control,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.None,
            null,
            ZlinkStreamControlProtocol.HeartbeatPingName,
            ZlinkStreamMetadata.Empty
        );

        ZLinkStreamControlFrames.Dispatch(
            stream,
            ping,
            ReadOnlyMemory<byte>.Empty,
            new ZLinkMessageFlowTracer(new ZLinkDispatchOptionsModel())
        );

        Assert.True(
            CoreFrameCodec.TryDecode(
                Assert.Single(capture.Frames),
                out var headerBytes,
                out var payload
            )
        );
        var pong = new ConnectorHeaderCodec().Decode(headerBytes.ToArray());
        Assert.Equal(ZlinkStreamMessageKind.Control, pong.Kind);
        Assert.Equal(ZlinkStreamControlProtocol.HeartbeatPongName, pong.Name);
        Assert.Empty(payload.ToArray());
    }

    [Fact]
    public async Task Server_ignored_controls_use_debug_logs_without_message_flow_drops()
    {
        var socket = DispatchProxy.Create<IZLinkBackendStreamSocket, CapturingStreamSocketProxy>();
        var capture = (CapturingStreamSocketProxy)(object)socket;
        var stream = new ZLinkManagedStream(
            socket,
            RoutingId.From("control-session"),
            new ZLinkCodecRegistryBuilder()
        );
        var options = new ZLinkDispatchOptionsModel();
        options.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Errors);
        var flowLogger = new CapturingLogger(LogLevel.Trace);
        var flow = new ZLinkMessageFlowTracer(options, flowLogger);
        var runtimeLogger = new CapturingLogger(LogLevel.Information);
        var runtimeFlow = new ZLinkMessageFlowTracer(options, runtimeLogger);
        Assert.True(flow.Enabled(ZLinkMessageFlowOutcome.Dropped));

        for (var index = 0; index < 1000; index++)
            ZLinkStreamControlFrames.Dispatch(
                stream,
                Control("$zlink.future.control"),
                new byte[] { 1, 2, 3 },
                runtimeFlow
            );

        Assert.Empty(flowLogger.Entries);
        await CapturingLogger.ObservePendingAsync(runtimeFlow);
        Assert.Empty(runtimeLogger.Entries);

        runtimeLogger.MinimumLevel = LogLevel.Debug;
        ZLinkStreamControlFrames.Dispatch(
            stream,
            Control(ZlinkStreamControlProtocol.HeartbeatPingName),
            new byte[] { 2, 3 },
            runtimeFlow
        );
        ZLinkStreamControlFrames.Dispatch(
            stream,
            Control(ZlinkStreamControlProtocol.HeartbeatPongName),
            new byte[] { 2 },
            runtimeFlow
        );
        ZLinkStreamControlFrames.Dispatch(
            stream,
            Control("$zlink.future.control"),
            new byte[] { 1, 2, 3 },
            runtimeFlow
        );

        Assert.Empty(flowLogger.Entries);
        await CapturingLogger.ObservePendingAsync(runtimeFlow);
        var messages = runtimeLogger.Entries.Select(entry => entry.Message).ToArray();
        Assert.Equal(3, messages.Length);
        Assert.Contains(
            messages,
            message =>
                message.Contains("$zlink.future.control", StringComparison.Ordinal)
                && message.Contains("payloadBytes=3", StringComparison.Ordinal)
                && message.Contains("control-session", StringComparison.Ordinal)
        );
        Assert.Contains(
            messages,
            message =>
                message.Contains(
                    ZlinkStreamControlProtocol.HeartbeatPingName,
                    StringComparison.Ordinal
                ) && message.Contains("payloadBytes=2", StringComparison.Ordinal)
        );
        Assert.Contains(
            messages,
            message =>
                message.Contains(
                    ZlinkStreamControlProtocol.HeartbeatPongName,
                    StringComparison.Ordinal
                ) && message.Contains("payloadBytes=1", StringComparison.Ordinal)
        );
        Assert.Single(capture.Frames);
        AssertEmptyPayload(capture.Frames[0]);

        static void AssertEmptyPayload(byte[] frame)
        {
            Assert.True(CoreFrameCodec.TryDecode(frame, out _, out var payload));
            Assert.Empty(payload.ToArray());
        }
    }

    [Fact]
    public void Server_rejects_known_actor_control_instead_of_treating_it_as_an_extension()
    {
        var socket = DispatchProxy.Create<IZLinkBackendStreamSocket, CapturingStreamSocketProxy>();
        var stream = new ZLinkManagedStream(
            socket,
            RoutingId.From("control-session"),
            new ZLinkCodecRegistryBuilder()
        );

        Assert.Throws<InvalidOperationException>(() =>
            ZLinkStreamControlFrames.Dispatch(
                stream,
                Control(ZlinkStreamControlProtocol.BoundControlName),
                ReadOnlyMemory<byte>.Empty,
                new ZLinkMessageFlowTracer(new ZLinkDispatchOptionsModel())
            )
        );
    }

    [Theory]
    [InlineData(true, "$zlink.actor.bound")]
    [InlineData(false, "$zlink.actor.unbound")]
    public async Task ActorControlFrame_IsSentAsRawWireFrame(bool bound, string name)
    {
        var socket = DispatchProxy.Create<IZLinkBackendStreamSocket, CapturingStreamSocketProxy>();
        var capture = (CapturingStreamSocketProxy)(object)socket;
        var stream = new ZLinkManagedStream(
            socket,
            RoutingId.From("actor-control-session"),
            new ZLinkCodecRegistryBuilder()
        );

        if (bound)
        {
            var firstWrite = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            capture.FirstWriteCompletion = firstWrite.Task;
            var sending = ZLinkStreamControlFrames.SendActorBoundAsync(
                stream,
                0x1234,
                "actor-한",
                0xabcd
            );
            try
            {
                Assert.Equal(2, capture.Frames.Count);
                Assert.False(sending.IsCompleted);
            }
            finally
            {
                firstWrite.TrySetResult();
                await sending;
            }
        }
        else
            await ZLinkStreamControlFrames.SendActorUnboundAsync(
                stream,
                0x1234,
                CancellationToken.None
            );

        var expected = bound
            ? new byte[] { 1, 0x12, 0x34, 9, 97, 99, 116, 111, 114, 45, 237, 149, 156 }
            : new byte[] { 1, 0x12, 0x34 };
        Assert.Equal(bound ? 2 : 1, capture.Frames.Count);
        VerifyFrame(capture.Frames[0], name, expected);
        if (bound)
            VerifyFrame(capture.Frames[1], "$zlink.actor.generation", [1, 0x12, 0x34, 0xab, 0xcd]);

        static void VerifyFrame(byte[] frame, string name, byte[] expected)
        {
            Assert.True(CoreFrameCodec.TryDecode(frame, out var headerBytes, out var payload));
            var header = new ConnectorHeaderCodec().Decode(headerBytes.ToArray());
            Assert.Equal(ZlinkStreamMessageKind.Control, header.Kind);
            Assert.Equal(ZlinkStreamCodec.Raw, header.Codec);
            Assert.Equal(ZlinkStreamHeaderFlags.None, header.Flags);
            Assert.Equal(name, header.Name);
            Assert.Null(header.ActorSlot);
            Assert.Equal(expected, payload.ToArray());
        }
    }

    private class CapturingStreamSocketProxy : DispatchProxy
    {
        public List<byte[]> Frames { get; } = [];
        public Task FirstWriteCompletion { get; set; } = Task.CompletedTask;

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod?.Name == "SendAsync")
            {
                Frames.Add(((Message)args![1]!).ToArray());
                return Frames.Count == 1 ? FirstWriteCompletion : Task.CompletedTask;
            }

            throw new NotSupportedException(targetMethod?.Name);
        }
    }

    private static ZlinkStreamHeader Control(string name) =>
        new(
            ZlinkStreamMessageKind.Control,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.None,
            null,
            name,
            ZlinkStreamMetadata.Empty
        );

    private sealed class CapturingLogger(LogLevel minimumLevel) : ILogger
    {
        internal ConcurrentQueue<(LogLevel Level, string Message)> Entries { get; } = new();
        internal LogLevel MinimumLevel { get; set; } = minimumLevel;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= MinimumLevel;

        internal static Task ObservePendingAsync(ZLinkMessageFlowTracer flow)
        {
            var receipt = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            flow.LogDiagnostic(LogLevel.Information, null, "{DeliveryReceipt}", receipt);
            return receipt.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        )
        {
            if (
                state is IReadOnlyList<KeyValuePair<string, object?>> fields
                && fields.Count > 0
                && fields[0] is { Key: "DeliveryReceipt", Value: TaskCompletionSource receipt }
            )
            {
                receipt.TrySetResult();
                return;
            }
            if (IsEnabled(logLevel))
                Entries.Enqueue((logLevel, formatter(state, exception)));
        }
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(1L)]
    [InlineData(15L)]
    [InlineData(16L)]
    [InlineData(long.MaxValue)]
    [InlineData(long.MinValue)]
    [InlineData(-1L)]
    public void CorrelationCounterSpan_PreservesLegacyHexWireIncludingWraparound(long counter)
    {
        var legacyCorrelation = Convert.ToString(counter, 16);
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(7),
            "packet",
            ZlinkStreamMetadata.Empty.With("key", "value"),
            legacyCorrelation
        );
        var codec = new ConnectorHeaderCodec();
        var expected = CoreHeaderCodec.Encode(header);
        Span<char> correlation = stackalloc char[16];
        Assert.True(counter.TryFormat(correlation, out var written, "x"));

        var actual = codec.Encode(header with { CorrelationId = null }, correlation[..written]);

        Assert.Equal(expected.ToArray(), actual.ToArray());
        Assert.Equal(legacyCorrelation, CoreHeaderCodec.Decode(actual).CorrelationId);
    }

    [Fact]
    public void CorrelationText_IsWrittenIntoTheFinalHeaderWithIdenticalUtf8Bytes()
    {
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.None,
            null,
            "packet",
            ZlinkStreamMetadata.Empty,
            "a한é"
        );
        byte[] expected =
        [
            0xf2,
            1,
            1,
            8,
            6,
            0x70,
            0x61,
            0x63,
            0x6b,
            0x65,
            0x74,
            6,
            0x61,
            0xed,
            0x95,
            0x9c,
            0xc3,
            0xa9,
        ];
        var codec = new ConnectorHeaderCodec();
        Assert.Equal(expected, codec.Encode(header).ToArray());
        Assert.Equal("a한é", codec.Decode(expected).CorrelationId);
    }

    [Fact]
    public void Framework_error_wire_code_uses_the_snake_case_error_kind()
    {
        var error = ZLinkStreamWireError.FromException(
            new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "session binding is changing."
            )
        );

        Assert.Equal("unavailable", error.Code);
        Assert.Equal("session binding is changing.", error.Message);
    }

    [Fact]
    public void Reply_header_echoes_request_correlation_and_keeps_the_root_flow_only_from_context()
    {
        // Spec 27 §7: a reply preserves the request's correlation id, and its
        // flow fields only when tracing captured a request flow context. The
        // reply header itself carries no flow; the encode step fills it from
        // the ambient context (which an Off host never installs).
        const string requestFlowId = "0196f7c2-4cb4-7cc8-89d4-2d6aee6fca2d";
        var request = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(7),
            "order.place",
            ZlinkStreamMetadata.Empty,
            "corr-request",
            requestFlowId,
            ZlinkStreamFlowOrigin.Application
        );

        var reply = ZLinkStreamReplyHeaders.CreateForRequest(
            request,
            ZlinkStreamMessageKind.Response,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.None,
            request.RequestSeq!.Value,
            ZlinkStreamMetadata.Empty
        );

        Assert.Equal(request.CorrelationId, reply.CorrelationId);
        Assert.Null(reply.FlowId);
        Assert.Null(reply.FlowOrigin);
        Assert.Equal(string.Empty, reply.Name);

        ZlinkStreamHeader encodedWithContext;
        using (
            ZLinkFlowContext.EnterExisting(
                requestFlowId,
                Zlink.Framework.Runtime.Diagnostics.ZLinkFlowOrigin.Application
            )
        )
            encodedWithContext = CoreHeaderCodec.Decode(CoreHeaderCodec.Encode(reply));
        Assert.Equal(requestFlowId, encodedWithContext.FlowId);
        Assert.Equal(ZlinkStreamFlowOrigin.Application, encodedWithContext.FlowOrigin);

        var encodedWithoutContext = CoreHeaderCodec.Decode(CoreHeaderCodec.Encode(reply));
        Assert.Null(encodedWithoutContext.FlowId);
        Assert.Null(encodedWithoutContext.FlowOrigin);
    }

    [Fact]
    public void CoreAndConnectorHeaderCodecs_EncodeSameBytes()
    {
        var header = CreateHeader();

        var core = CoreHeaderCodec.Encode(header);
        var connector = new ConnectorHeaderCodec().Encode(header);

        Assert.Equal(core.ToArray(), connector.ToArray());
    }

    [Fact]
    public void CoreAndConnectorHeaderCodecs_RoundTripActorSlot()
    {
        var header = CreateHeader() with { ActorSlot = 41 };

        var core = CoreHeaderCodec.Decode(CoreHeaderCodec.Encode(header));
        var connector = new ConnectorHeaderCodec().Decode(
            new ConnectorHeaderCodec().Encode(header)
        );

        Assert.Equal((ushort)41, core.ActorSlot);
        Assert.Equal((ushort)41, connector.ActorSlot);
        Assert.True(core.Flags.HasFlag(ZlinkStreamHeaderFlags.HasActorSlot));
    }

    [Fact]
    public void CoreHeaderCodec_RoundTripsEmptyMetadataValue()
    {
        var header = CreateHeader();

        var decoded = CoreHeaderCodec.Decode(CoreHeaderCodec.Encode(header));

        Assert.Equal(string.Empty, decoded.Metadata.Values["optional"]);
    }

    [Fact]
    public void ConnectorHeaderEncoding_DecodesWithCoreHeaderCodec()
    {
        var encoded = new ConnectorHeaderCodec().Encode(CreateHeader());

        var decoded = CoreHeaderCodec.Decode(encoded);

        Assert.Equal(string.Empty, decoded.Metadata.Values["optional"]);
    }

    [Fact]
    public void ConnectorFrameEncoding_DecodesWithCoreFrameCodec()
    {
        var header = new ConnectorHeaderCodec().Encode(CreateHeader());
        var payload = Encoding.UTF8.GetBytes("payload");
        var frame = new byte[ConnectorFrameCodec.GetFrameSize(header.Length, payload.Length)];

        ConnectorFrameCodec.WriteFrame(frame, header, payload);

        Assert.True(CoreFrameCodec.TryDecode(frame, out var decodedHeader, out var decodedPayload));
        Assert.Equal(header.ToArray(), decodedHeader.ToArray());
        Assert.Equal(payload, decodedPayload.ToArray());
    }

    [Fact]
    public void CoreAndConnectorFrameCodecs_EncodeSameBytes()
    {
        var header = new ConnectorHeaderCodec().Encode(CreateHeader());
        var payload = Encoding.UTF8.GetBytes("payload");
        var connector = new byte[ConnectorFrameCodec.GetFrameSize(header.Length, payload.Length)];

        ConnectorFrameCodec.WriteFrame(connector, header, payload);
        var core = CoreFrameCodec.Encode(header.Span, payload);

        Assert.Equal(core, connector);
    }

    [Fact]
    public void SessionClosingServerDrainPayload_DecodesInConnector()
    {
        var header = ZLinkStreamProtocolDefaults.EncodeHeader(ConnectorClosingCodec.CreateHeader());
        var decodedHeader = new ConnectorHeaderCodec().Decode(header);
        var closing = ConnectorClosingCodec.Decode(
            ConnectorClosingCodec.EncodeServerDrain("rolling drain")
        );

        Assert.Equal(ConnectorClosingCodec.ControlName, decodedHeader.Name);
        Assert.Equal(ZlinkStreamMessageKind.Control, decodedHeader.Kind);
        Assert.Equal(ZlinkStreamCloseReason.ServerDrain, closing.Reason);
        Assert.Equal("rolling drain", closing.Diagnostic);
    }

    [Theory]
    [InlineData("idle", ZlinkStreamCloseReason.IdleTimeout)]
    [InlineData("heartbeat", ZlinkStreamCloseReason.HeartbeatTimeout)]
    [InlineData("drain", ZlinkStreamCloseReason.ServerDrain)]
    [InlineData("protocol", ZlinkStreamCloseReason.ProtocolError)]
    public void SessionClosingServerReasons_DecodeInConnector(
        string producer,
        ZlinkStreamCloseReason expected
    )
    {
        var payload = producer switch
        {
            "idle" => ConnectorClosingCodec.EncodeIdleTimeout(),
            "heartbeat" => ConnectorClosingCodec.EncodeHeartbeatTimeout(),
            "drain" => ConnectorClosingCodec.EncodeServerDrain(),
            "protocol" => ConnectorClosingCodec.EncodeProtocolError(),
            _ => throw new ArgumentOutOfRangeException(nameof(producer)),
        };

        Assert.Equal(expected, ConnectorClosingCodec.Decode(payload).Reason);
    }

    private static ZlinkStreamHeader CreateHeader()
    {
        return new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.HasRequestSeq | ZlinkStreamHeaderFlags.PayloadCompressed,
            new ZlinkStreamRequestSeq(42),
            "profile.get",
            ZlinkStreamMetadata.Empty.With("traceId", "abc").With("optional", ""),
            "corr-1",
            "0196f7c2-4cb4-7cc8-89d4-2d6aee6fca2d",
            ZlinkStreamFlowOrigin.Application
        );
    }

    [Fact]
    public void Off_decode_skips_stream_flow_materialization_and_validation()
    {
        var encoded = ZLinkStreamProtocolDefaults.EncodeHeader(CreateHeader()).ToArray();
        encoded[^2] = (byte)'x';

        Assert.ThrowsAny<Exception>(() => ZLinkStreamProtocolDefaults.DecodeHeader(encoded));

        var decoded = ZLinkStreamProtocolDefaults.DecodeHeader(encoded, captureFlow: false);
        Assert.Null(decoded.FlowId);
        Assert.Null(decoded.FlowOrigin);
        Assert.Equal("corr-1", decoded.CorrelationId);
    }
}
