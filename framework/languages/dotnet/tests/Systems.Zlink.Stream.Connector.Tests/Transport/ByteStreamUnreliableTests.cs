using System.Threading.Channels;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime;
using Systems.Zlink.Stream.Connector.Runtime.Protocol.Framing;
using Systems.Zlink.Stream.Connector.Runtime.Transport;
using Xunit;

// #6860: unreliable sends on TCP, TLS and WS connections (stream-connector spec §4.7, §5.1, §5.6).
public sealed partial class StreamConnectorTests
{
    private static readonly TimeSpan UnreliableTestTimeout = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task ByteStreamUnreliableSendKeepsOnlyTheLatestPerChannelBehindABlockedWrite()
    {
        var connection = new UnreliableTestConnection { BlockFirstWrite = true };
        await using var connector = CreateUnreliableConnector(connection);
        await connector.Connect.Async();

        var blocked = connector
            .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, new byte[] { 0 }))
            .PacketName("reliable")
            .Async()
            .AsTask();
        await connection.FirstWriteStarted.Task.WaitAsync(UnreliableTestTimeout);

        for (byte value = 1; value <= 3; value++)
            await Unreliable(connector, channel: 1, value);
        await Unreliable(connector, channel: 200, 9);
        await Unreliable(connector, channel: 1, 4);
        Assert.False(blocked.IsCompleted);

        connection.ReleaseFirstWrite.TrySetResult();
        await blocked.WaitAsync(UnreliableTestTimeout);

        var first = await connection.NextWriteAsync();
        Assert.Equal(ZlinkStreamMessageKind.Send, first.Header.Kind);
        var written = new[]
        {
            await connection.NextWriteAsync(),
            await connection.NextWriteAsync(),
        };
        Assert.All(
            written,
            write =>
            {
                Assert.Equal(ZlinkStreamMessageKind.Unreliable, write.Header.Kind);
                Assert.Equal("tick", write.Header.Name);
                Assert.Equal((ushort)0, write.Header.BindingGeneration);
                Assert.Null(write.Header.ActorSlot);
            }
        );
        Assert.Equal(
            new[] { ((byte)1, (byte)4), ((byte)200, (byte)9) },
            written.Select(write => (write.Header.Channel, write.Payload.Single()))
        );

        // Nothing else was left: a reliable marker is the next write.
        await connector
            .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, new byte[] { 5 }))
            .PacketName("marker")
            .Async();
        Assert.Equal("marker", (await connection.NextWriteAsync()).Header.Name);
    }

    [Fact]
    public async Task ByteStreamUnreliableOversizeFailsAsValidationFailedAndKeepsTheConnection()
    {
        var connection = new UnreliableTestConnection();
        await using var connector = CreateUnreliableConnector(connection);
        await connector.Connect.Async();
        var headerSize = new ZlinkStreamHeaderCodec()
            .Encode(
                new ZlinkStreamHeader(
                    ZlinkStreamMessageKind.Unreliable,
                    ZlinkStreamCodec.Raw,
                    ZlinkStreamHeaderFlags.None,
                    null,
                    "tick",
                    ZlinkStreamMetadata.Empty
                )
            )
            .Length;
        var fits = ZlinkStreamOneWaySubmitQueue.MaxUnreliableBody - headerSize;

        var oversize = await Assert.ThrowsAsync<ZlinkStreamException>(async () =>
            await connector
                .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, new byte[fits + 1]))
                .PacketName("tick")
                .Unreliable(3)
                .Async()
        );
        Assert.Equal(ZlinkStreamErrorCode.ValidationFailed, oversize.Error.Code);

        await connector
            .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, new byte[fits]))
            .PacketName("tick")
            .Unreliable(3)
            .Async();
        var write = await connection.NextWriteAsync();
        Assert.Equal(ZlinkStreamMessageKind.Unreliable, write.Header.Kind);
        Assert.Equal(fits, write.Payload.Length);
        Assert.Equal(ZlinkStreamConnectionState.Connected, connector.State);
    }

    [Fact]
    public async Task ByteStreamUnreliableSendRejectsCompression()
    {
        var connection = new UnreliableTestConnection();
        var compressionCodec = new RecordingCompressionCodec();
        await using var connector = CreateUnreliableConnector(connection, compressionCodec);
        await connector.Connect.Async();

        var compressed = await Assert.ThrowsAsync<ZlinkStreamException>(async () =>
            await connector
                .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, new byte[] { 1 }))
                .PacketName("tick")
                .Compress()
                .Unreliable(3)
                .Async()
        );
        Assert.Equal(ZlinkStreamErrorCode.ValidationFailed, compressed.Error.Code);
        Assert.Equal(0, compressionCodec.CompressCalls);
        Assert.False(connection.HasWrite);
    }

    [Fact]
    public async Task ByteStreamActorUnreliableSendCarriesTheAnnouncedGeneration()
    {
        var connection = new UnreliableTestConnection();
        await using var connector = CreateUnreliableConnector(connection);
        await connector.Connect.Async();
        var bound = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var boundRegistration = connector.OnActorBound(
            (_, _) =>
            {
                bound.TrySetResult();
                return ValueTask.CompletedTask;
            }
        );
        connection.DeliverControl(ZlinkStreamActors.BoundControlName, BoundPayload(7, "actor"));
        connection.DeliverControl("$zlink.actor.generation", [1, 0, 7, 0x12, 0x34]);
        await bound.Task.WaitAsync(UnreliableTestTimeout);
        var actor = Assert.IsType<ZlinkStreamActor>(Assert.Single(connector.Actors));
        await WaitUntilAsync(() => actor.BindingGeneration is not null, UnreliableTestTimeout);

        await actor
            .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, new byte[] { 1 }))
            .PacketName("tick")
            .Unreliable(250)
            .Async();

        var write = await connection.NextWriteAsync();
        Assert.Equal(ZlinkStreamMessageKind.Unreliable, write.Header.Kind);
        Assert.Equal((byte)250, write.Header.Channel);
        Assert.Equal((ushort)0x1234, write.Header.BindingGeneration);
        Assert.Equal((ushort?)7, write.Header.ActorSlot);
    }

    [Fact]
    public async Task ByteStreamUnreliableReceiveUsesTheSendHandlerAndDropsStaleGenerations()
    {
        var connection = new UnreliableTestConnection();
        await using var connector = CreateUnreliableConnector(connection);
        var received = Channel.CreateUnbounded<string>();
        using var subscription = connector.On(
            "tick",
            (message, _) =>
            {
                received.Writer.TryWrite($"{message.ActorId}:{message.Payload.Payload.Span[0]}");
                return ValueTask.CompletedTask;
            }
        );
        await connector.Connect.Async();

        connection.DeliverUnreliable(slot: null, generation: 0, value: 1);
        Assert.Equal(
            ":1",
            await received.Reader.ReadAsync().AsTask().WaitAsync(UnreliableTestTimeout)
        );

        // Unknown slot, slot without an announced generation, and a mismatched generation are
        // dropped and counted; the connection stays open.
        connection.DeliverUnreliable(slot: 7, generation: 3, value: 2);
        connection.DeliverControl(ZlinkStreamActors.BoundControlName, BoundPayload(7, "actor"));
        connection.DeliverUnreliable(slot: 7, generation: 3, value: 3);
        connection.DeliverControl("$zlink.actor.generation", [1, 0, 7, 0, 3]);
        connection.DeliverUnreliable(slot: 7, generation: 2, value: 4);
        connection.DeliverUnreliable(slot: 7, generation: 3, value: 5);
        Assert.Equal(
            "actor:5",
            await received.Reader.ReadAsync().AsTask().WaitAsync(UnreliableTestTimeout)
        );
        Assert.False(received.Reader.TryRead(out _));

        var drops = connector.GetUnreliableDropCounts();
        Assert.Equal(1, drops.UnknownActorSlot);
        Assert.Equal(1, drops.ActorGenerationUnavailable);
        Assert.Equal(1, drops.BindingGenerationMismatch);
        Assert.Equal(0, drops.InvalidKind);
        Assert.Equal(ZlinkStreamConnectionState.Connected, connector.State);
    }

    [Fact]
    public async Task ByteStreamUnreliableDecodeErrorClosesTheConnection()
    {
        var connection = new UnreliableTestConnection();
        await using var connector = CreateUnreliableConnector(connection);
        var decodeError = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var disconnected = new TaskCompletionSource<ZlinkStreamCloseReason>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var errors = connector.OnErrorReceived(
            (error, _) =>
            {
                if (error.Code == ZlinkStreamErrorCode.FrameDecodeFailed)
                    decodeError.TrySetResult();
                return ValueTask.CompletedTask;
            }
        );
        using var closed = connector.OnDisconnected(
            (reason, _) =>
            {
                disconnected.TrySetResult(reason.CloseReason);
                return ValueTask.CompletedTask;
            }
        );
        await connector.Connect.Async();

        // has actor slot with binding_generation 0 is a decode error (§4.5), not a drop.
        connection.DeliverUnreliable(slot: 7, generation: 0, value: 1);

        await decodeError.Task.WaitAsync(UnreliableTestTimeout);
        Assert.Equal(
            ZlinkStreamCloseReason.ProtocolError,
            await disconnected.Task.WaitAsync(UnreliableTestTimeout)
        );
    }

    private static ZlinkStreamConnector CreateUnreliableConnector(
        UnreliableTestConnection connection,
        IZlinkStreamCompressionCodec? compressionCodec = null,
        IZlinkStreamPayloadCodec? payloadCodec = null
    ) =>
        new(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri("tcp://127.0.0.1:1"),
                DispatchMode = ZlinkStreamDispatchMode.Immediate,
                Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
                Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                CompressionCodec = compressionCodec,
                PayloadCodec = payloadCodec,
            },
            _ => ValueTask.FromResult<IZlinkStreamConnection>(connection)
        );

    private sealed class RecordingCompressionCodec : IZlinkStreamCompressionCodec
    {
        public int CompressCalls { get; private set; }

        public ReadOnlyMemory<byte> Compress(ReadOnlyMemory<byte> payload)
        {
            CompressCalls++;
            return payload;
        }

        public ReadOnlyMemory<byte> Decompress(ReadOnlyMemory<byte> payload) => payload;
    }

    private static ValueTask Unreliable(ZlinkStreamConnector connector, byte channel, byte value) =>
        connector
            .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, new[] { value }))
            .PacketName("tick")
            .Unreliable(channel)
            .Async();

    private sealed record UnreliableTestWrite(ZlinkStreamHeader Header, byte[] Payload);

    private sealed class UnreliableTestConnection : ZlinkByteStreamConnection
    {
        private readonly ZlinkStreamHeaderCodec _codec = new();
        private readonly Channel<byte[]> _reads = Channel.CreateUnbounded<byte[]>();
        private readonly Channel<UnreliableTestWrite> _writes =
            Channel.CreateUnbounded<UnreliableTestWrite>();
        private ReadOnlyMemory<byte> _remaining;
        private int _writeCount;

        public bool BlockFirstWrite { get; init; }

        public TaskCompletionSource FirstWriteStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource ReleaseFirstWrite { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool HasWrite => _writes.Reader.TryPeek(out _);

        public Task<UnreliableTestWrite> NextWriteAsync() =>
            _writes.Reader.ReadAsync().AsTask().WaitAsync(UnreliableTestTimeout);

        public void DeliverControl(string name, byte[] payload) =>
            Deliver(ControlHeader(_codec, name), payload);

        public void DeliverUnreliable(ushort? slot, ushort generation, byte value)
        {
            var name = new byte[] { 4, (byte)'t', (byte)'i', (byte)'c', (byte)'k' };
            var header = new List<byte>
            {
                ZlinkStreamFlowId.FormatMarker,
                (byte)ZlinkStreamMessageKind.Unreliable,
                (byte)ZlinkStreamCodec.Raw,
                (byte)(slot is null ? 0 : (byte)ZlinkStreamHeaderFlags.HasActorSlot),
                5,
                (byte)(generation >> 8),
                (byte)generation,
            };
            header.AddRange(name);
            if (slot is { } actorSlot)
            {
                header.Add((byte)(actorSlot >> 8));
                header.Add((byte)actorSlot);
            }
            Deliver([.. header], [value]);
        }

        private void Deliver(byte[] header, byte[] payload) =>
            Assert.True(_reads.Writer.TryWrite(ZlinkStreamFrameCodec.Encode(header, payload)));

        public override async ValueTask<int> ReadAsync(
            Memory<byte> buffer,
            CancellationToken cancellationToken
        )
        {
            if (_remaining.IsEmpty)
            {
                if (!await _reads.Reader.WaitToReadAsync(cancellationToken))
                    return 0;
                _remaining = await _reads.Reader.ReadAsync(cancellationToken);
            }
            var count = Math.Min(buffer.Length, _remaining.Length);
            _remaining[..count].CopyTo(buffer);
            _remaining = _remaining[count..];
            return count;
        }

        public override async ValueTask WriteAsync(
            ReadOnlyMemory<byte> buffer,
            CancellationToken cancellationToken
        )
        {
            var write = Capture(buffer);
            if (BlockFirstWrite && Interlocked.Increment(ref _writeCount) == 1)
            {
                FirstWriteStarted.TrySetResult();
                await ReleaseFirstWrite.Task.WaitAsync(cancellationToken);
            }
            Assert.True(_writes.Writer.TryWrite(write));
        }

        private UnreliableTestWrite Capture(ReadOnlyMemory<byte> buffer)
        {
            Assert.True(
                ZlinkStreamFrameCodec.TryDecode(buffer.Span, out var header, out var payload)
            );
            return new UnreliableTestWrite(_codec.Decode(header.ToArray()), payload.ToArray());
        }

        public override ValueTask CloseAsync(CancellationToken cancellationToken)
        {
            _reads.Writer.TryComplete();
            return ValueTask.CompletedTask;
        }
    }
}
