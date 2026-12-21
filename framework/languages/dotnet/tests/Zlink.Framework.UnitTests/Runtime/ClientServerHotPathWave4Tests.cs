// SPDX-License-Identifier: Elastic-2.0

using System.Buffers.Binary;
using Microsoft.Extensions.Logging.Abstractions;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ClientServerHotPathWave4Tests
{
    private sealed record EchoPayload(int Value, string Text);

    [Fact]
    public void RecordView_PayloadLength_is_cached_and_does_not_access_disposed_message()
    {
        var head = new byte[] { 1, 2, 3, 4 };
        var payload = new byte[] { 10, 20, 30, 40, 50 };
        using var message = ZLinkRecordCodec.Encode(ZLinkRecordKind.Channel, head, payload);

        Assert.True(ZLinkRecordCodec.TryRead(message, ZLinkRecordKind.Channel, out var view));
        Assert.Equal(head.Length, view.HeadLength);
        Assert.Equal(payload.Length, view.PayloadLength);

        message.Dispose();

        // Wave 4 requires PayloadLength to be stored on ZLinkRecordView instead of calling
        // Message.Size P/Invoke each time AsChannelPayload() is constructed.
        Assert.Equal(payload.Length, view.PayloadLength);
    }

    [Theory]
    [InlineData(new byte[0])]
    [InlineData(new byte[] { 2, 0, 0, 0 })] // shorter than PrefixSize (5)
    [InlineData(new byte[] { 1, 0, 0, 0, 0 })] // wrong kind (Service instead of Channel)
    [InlineData(new byte[] { 99, 0, 0, 0, 0 })] // invalid kind
    [InlineData(new byte[] { 2, 0, 0, 0, 5, 1, 2 })] // headLength exceeds remaining bytes
    public void RecordCodec_TryRead_rejects_malformed_frames(byte[] raw)
    {
        using var message = Message.From(raw);
        Assert.False(ZLinkRecordCodec.TryRead(message, ZLinkRecordKind.Channel, out var view));
        Assert.Equal(default, view);
    }

    [Fact]
    public void RecordCodec_Encode_and_TryRead_roundtrip_empty_and_non_empty_payload()
    {
        var head = new byte[] { 0x08, 0x03, 0x12, 0x01, (byte)'c' };

        using (var emptyRecord = ZLinkRecordCodec.Encode(ZLinkRecordKind.Channel, head))
        {
            var raw = emptyRecord.AsReadOnlySpan();
            Assert.Equal((byte)ZLinkRecordKind.Channel, raw[0]);
            Assert.Equal((uint)head.Length, BinaryPrimitives.ReadUInt32BigEndian(raw[1..]));
            Assert.True(
                ZLinkRecordCodec.TryRead(emptyRecord, ZLinkRecordKind.Channel, out var view)
            );
            Assert.Equal(head.Length, view.HeadLength);
            Assert.Equal(0, view.PayloadLength);
            Assert.True(view.Head.SequenceEqual(head));
            Assert.True(view.Payload.IsEmpty);
        }

        var payload = new byte[] { 0xCA, 0xFE, 0xBA, 0xBE };
        using (var fullRecord = ZLinkRecordCodec.Encode(ZLinkRecordKind.Channel, head, payload))
        {
            Assert.True(
                ZLinkRecordCodec.TryRead(
                    fullRecord,
                    ZLinkRecordKind.Channel,
                    out var view,
                    out var headSpan,
                    out var payloadSpan
                )
            );
            Assert.Equal(head.Length, view.HeadLength);
            Assert.Equal(payload.Length, view.PayloadLength);
            Assert.True(headSpan.SequenceEqual(head));
            Assert.True(payloadSpan.SequenceEqual(payload));
            Assert.True(view.Head.SequenceEqual(head));
            Assert.True(view.Payload.SequenceEqual(payload));
        }
    }

    [Fact]
    public void DecodeChannelRecordReplyAndDispose_decodes_response_and_disposes_reply_message()
    {
        var replyHeader = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Response,
            "orders",
            "echo",
            ZLinkEnvelopeCodec.DefaultContentType,
            "corr-1",
            null,
            null,
            null,
            null
        );
        var parts = ZLinkEnvelopeCodec.EncodeChannelRecord(
            replyHeader,
            new EchoPayload(42, "ok"),
            typeof(EchoPayload),
            null
        );

        var decoded = ZLinkClientCallCodec.DecodeChannelRecordReplyAndDispose<EchoPayload>(
            parts,
            "empty reply",
            "error reply",
            null
        );

        Assert.Equal(new EchoPayload(42, "ok"), decoded);
        Assert.Equal(0, parts[0].Size);
    }

    [Fact]
    public void DecodeChannelRecordReplyAndDispose_maps_error_reply_and_disposes_message()
    {
        var errorHeader = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Error,
            "orders",
            "echo",
            ZLinkEnvelopeCodec.DefaultContentType,
            "corr-err",
            null,
            null,
            "rejected",
            "boom"
        );
        var parts = ZLinkEnvelopeCodec.EncodeChannelRecord(errorHeader, null, null, null);

        var ex = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkClientCallCodec.DecodeChannelRecordReplyAndDispose<EchoPayload>(
                parts,
                "empty reply",
                "error reply",
                null
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Rejected, ex.Kind);
        Assert.Equal("boom", ex.Message);
        Assert.Equal(0, parts[0].Size);
    }

    [Fact]
    public void DecodeChannelRecordReplyAndDispose_rejects_empty_and_malformed_records_and_disposes()
    {
        var emptyEx = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkClientCallCodec.DecodeChannelRecordReplyAndDispose<EchoPayload>(
                [],
                "empty reply",
                "error reply",
                null
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, emptyEx.Kind);

        var malformed = new Message[] { Message.From(new byte[] { 2, 0, 0, 0, 10, 1 }) };
        var malformedEx = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkClientCallCodec.DecodeChannelRecordReplyAndDispose<EchoPayload>(
                malformed,
                "empty reply",
                "error reply",
                null
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, malformedEx.Kind);
        Assert.Equal(0, malformed[0].Size);
    }

    [Fact]
    public void DecodeChannelRecordReplyAndDispose_rejects_non_response_kind_and_corrupt_body()
    {
        var commandHeader = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Command,
            "orders",
            "echo",
            ZLinkEnvelopeCodec.DefaultContentType,
            null,
            null,
            null,
            null,
            null
        );
        var wrongKindParts = ZLinkEnvelopeCodec.EncodeChannelRecord(
            commandHeader,
            new EchoPayload(1, "x"),
            typeof(EchoPayload),
            null
        );
        var wrongKindEx = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkClientCallCodec.DecodeChannelRecordReplyAndDispose<EchoPayload>(
                wrongKindParts,
                "empty reply",
                "error reply",
                null
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, wrongKindEx.Kind);
        Assert.Equal(0, wrongKindParts[0].Size);

        var responseHeader = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Response,
            "orders",
            "echo",
            ZLinkEnvelopeCodec.DefaultContentType,
            "corr-bad-json",
            null,
            null,
            null,
            null
        );
        using var badBody = Message.From("{not-json"u8);
        var badBodyParts = ZLinkEnvelopeCodec.EncodeChannelRecord(
            responseHeader,
            badBody,
            typeof(Message),
            null
        );
        var badBodyEx = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkClientCallCodec.DecodeChannelRecordReplyAndDispose<EchoPayload>(
                badBodyParts,
                "empty reply",
                "error reply",
                null
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, badBodyEx.Kind);
        Assert.Equal(0, badBodyParts[0].Size);
    }

    [Fact]
    public async Task ClientServerDispatcher_ReadHeader_and_DispatchAsync_sync_and_flow_cleanup()
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Off);
        var errors = new ZLinkDispatchErrorReporter(
            registration.DispatchOptions,
            NullLogger.Instance
        );
        var groups = new HashSet<string>(StringComparer.Ordinal);
        var commandPipeline = new ZLinkChannelCommandDispatchPipeline(
            null,
            new ZLinkHandlerRegistry([]),
            null!,
            _ => groups,
            errors,
            registration.Codecs
        );
        var requestPipeline = new ZLinkChannelRequestDispatchPipeline(
            null,
            new ZLinkHandlerRegistry([]),
            null!,
            _ => groups,
            registration.Codecs,
            errors
        );
        var dispatcher = new ZLinkClientServerDispatcher(
            commandPipeline,
            requestPipeline,
            registration.Codecs,
            () => false,
            errors,
            NullLogger.Instance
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
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = context.CreateRouterSocket();
        using var dealer = context.CreateDealerSocket();
        var endpoint = $"inproc://wave4-dispatch-{Guid.NewGuid():N}";
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        using (
            var outbound = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(header, null, null, null)
        )
            dealer.Send().Message(outbound).Submit();
        using var received = Received.Create();
        Assert.True(router.Recv(received));

        var parsed = dispatcher.ReadHeader(received);
        Assert.Null(parsed.Error);
        Assert.NotNull(parsed.Header);
        Assert.Equal("orders", parsed.Header!.ChannelName);
        Assert.Equal("missing", parsed.Header.MessageName);

        var identity = new ZLinkClientServerServerIdentity(
            "orders",
            RoutingId.From("wave4-server"),
            1,
            "plaintext",
            100,
            endpoint
        );
        var pending = dispatcher.DispatchAsync(
            "orders",
            router,
            received,
            new ZLinkChannelReplyGate(),
            CancellationToken.None,
            decodedEnvelope: parsed,
            identity: identity,
            acceptedAtReceive: null
        );
        Assert.True(pending.IsCompletedSuccessfully);
        await pending;
        Assert.Null(ZLinkFlowContext.Current);
    }
}
