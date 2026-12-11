using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Runtime.InteropServices;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime;
using Systems.Zlink.Stream.Connector.Runtime.Protocol.Framing;
using Systems.Zlink.Stream.Connector.Runtime.Transport;
using Xunit;

public sealed partial class StreamConnectorTests
{
    private static readonly TimeSpan UdpTestTimeout = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task UdpActorSendUsesAnnouncedGenerationAndDispatchesOnlyMatchingPackets()
    {
        var native = new FakeUdpClient { ConnectImmediately = true };
        await using var connector = CreateUdpConnector(
            UdpOptions(new Uri("tls://127.0.0.1:1"), new byte[2048]),
            native
        );
        var received = new System.Collections.Concurrent.ConcurrentQueue<string>();
        var firstBarrier = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var lastBarrier = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var subscription = connector.On(
            "udp-actor",
            (message, _) =>
            {
                received.Enqueue(
                    message.ActorId
                        + ":"
                        + System.Text.Encoding.UTF8.GetString(message.Payload.Payload.Span)
                );
                return ValueTask.CompletedTask;
            }
        );
        using var barrier = connector.On(
            "barrier",
            (_, _) =>
            {
                if (!firstBarrier.TrySetResult(true))
                    lastBarrier.TrySetResult(true);
                return ValueTask.CompletedTask;
            }
        );

        await connector.Connect.Async();
        Enqueue("udp-actor", [1], slot: 7, generation: 42);
        Control(ZlinkStreamActors.BoundControlName, BoundPayload(7, "first"));
        Enqueue("udp-actor", [2], slot: 7, generation: 42);
        Enqueue("barrier", []);
        await firstBarrier.Task.WaitAsync(UdpTestTimeout);

        var actor = Assert.Single(connector.Actors);
        var missingGeneration = await Assert.ThrowsAsync<ZlinkStreamException>(async () =>
            await actor
                .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, "early"u8.ToArray()))
                .PacketName("udp-actor")
                .Unreliable(7)
                .Async()
        );
        Assert.Equal(ZlinkStreamErrorCode.ValidationFailed, missingGeneration.Error.Code);

        Control("$zlink.actor.generation", [1, 0, 7, 0xff, 0xff]);
        Enqueue("udp-actor", "first"u8.ToArray(), slot: 7, generation: ushort.MaxValue);
        Control(ZlinkStreamActors.UnboundControlName, [1, 0, 7]);
        Control(ZlinkStreamActors.BoundControlName, BoundPayload(7, "second"));
        Enqueue("udp-actor", [3], slot: 7, generation: 99);
        Control("$zlink.actor.generation", [1, 0, 7, 0x80, 0]);
        Control(ZlinkStreamActors.UnboundControlName, [1, 0, 7], new ZlinkUdpPacketInfo(7, 0, 0));
        Enqueue(ZlinkStreamAdmissionQueue.PositionName, [], generation: 0);
        Enqueue("udp-actor", [4], slot: 7, generation: ushort.MaxValue);
        Enqueue("barrier", []);
        await lastBarrier.Task.WaitAsync(UdpTestTimeout);

        var second = Assert.Single(connector.Actors);
        var outbound = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var secondHandler = second.On(
            "udp-actor",
            (message, _) =>
            {
                outbound.TrySetResult(true);
                return ValueTask.CompletedTask;
            }
        );
        await second
            .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, "sent"u8.ToArray()))
            .PacketName("udp-actor")
            .Unreliable(7)
            .Async();
        await outbound.Task.WaitAsync(UdpTestTimeout);
        Assert.Equal(new[] { "first:first", "second:sent" }, received);
        Assert.False(actor.IsBound);
        var unbound = await Assert.ThrowsAsync<ZlinkStreamException>(async () =>
            await actor
                .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, "closed"u8.ToArray()))
                .PacketName("udp-actor")
                .Unreliable(7)
                .Async()
        );
        Assert.Equal(unbound.Error, missingGeneration.Error);
        var drops = connector.GetUnreliableDropCounts();
        Assert.Equal(1, drops.InvalidKind);
        Assert.Equal(1, drops.AdmissionPush);
        Assert.Equal(1, drops.UnknownActorSlot);
        Assert.Equal(2, drops.ActorGenerationUnavailable);
        Assert.Equal(1, drops.BindingGenerationMismatch);
        Assert.Equal((ulong)3, drops.StaleSequence);
        Assert.Equal((ulong)4, drops.InvalidFrame);
        Assert.Equal((ulong)5, drops.OversizedFrame);
        Assert.Equal((ulong)6, drops.DiscardedByLegacyPoll);

        void Control(string name, byte[] body, ZlinkUdpPacketInfo? info = null) =>
            native.Events.Enqueue(
                new(
                    ZlinkUdpEventType.Message,
                    Data: ZlinkStreamFrameCodec.Encode(
                        ControlHeader(new ZlinkStreamHeaderCodec(), name),
                        body
                    ),
                    PacketInfo: info
                )
            );

        void Enqueue(string name, byte[] body, ushort? slot = null, ushort? generation = null)
        {
            var header = new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Send,
                ZlinkStreamCodec.Raw,
                slot.HasValue ? ZlinkStreamHeaderFlags.HasActorSlot : ZlinkStreamHeaderFlags.None,
                null,
                name,
                ZlinkStreamMetadata.Empty,
                null,
                null,
                null,
                slot
            );
            native.Events.Enqueue(
                new(
                    ZlinkUdpEventType.Message,
                    Data: ZlinkStreamFrameCodec.Encode(
                        new ZlinkStreamHeaderCodec().Encode(header).Span,
                        body
                    ),
                    PacketInfo: generation is { } value ? new ZlinkUdpPacketInfo(7, 0, value) : null
                )
            );
        }
    }

    [Fact]
    public async Task UdpUnreliableSendUsesNativeChannelAndSharesTheReliableHandler()
    {
        var native = new FakeUdpClient { ConnectImmediately = true };
        await using var connector = CreateUdpConnector(
            UdpOptions(new Uri("tls://127.0.0.1:1"), new byte[2048]),
            native
        );
        var received = new System.Collections.Concurrent.ConcurrentQueue<byte[]>();
        var completed = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var subscription = connector.On(
            "udp-echo",
            (message, _) =>
            {
                received.Enqueue(message.Payload.Payload.ToArray());
                if (received.Count == 2)
                    completed.TrySetResult(true);
                return ValueTask.CompletedTask;
            }
        );

        await connector.Connect.Async();
        var header = new ZlinkStreamHeaderCodec().Encode(
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Send,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.None,
                null,
                "udp-echo",
                ZlinkStreamMetadata.Empty,
                null,
                null,
                null,
                null
            )
        );
        native.Events.Enqueue(
            new(
                ZlinkUdpEventType.Message,
                Data: ZlinkStreamFrameCodec.Encode(header.Span, "stale-binding"u8),
                PacketInfo: new ZlinkUdpPacketInfo(255, 15, 1)
            )
        );
        await connector
            .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, "latest"u8.ToArray()))
            .PacketName("udp-echo")
            .Unreliable(255)
            .Async();
        await SendUdpEchoAsync(connector);

        await completed.Task.WaitAsync(UdpTestTimeout);
        Assert.Equal(255, Assert.Single(native.UnreliableChannels));
        Assert.Single(native.Frames);
        Assert.Equal(
            new[] { "latest", "payload" },
            received.Select(bytes => System.Text.Encoding.UTF8.GetString(bytes))
        );
    }

    [Fact]
    public async Task UdpReliableStreamFrameRoundTripSurvivesBusyAndReportsPeerDisconnect()
    {
        var token = new byte[2048];
        token[0] = 23;
        var native = new FakeUdpClient { ConnectImmediately = true, BusySends = 1 };
        var options = UdpOptions(new Uri("tls://127.0.0.1:1"), token);
        await using var connector = CreateUdpConnector(options, native);
        var received = ObserveUdpEcho(connector);
        var disconnected = new TaskCompletionSource<ZlinkStreamDisconnected>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var subscription = connector.OnDisconnected(
            (reason, _) =>
            {
                disconnected.TrySetResult(reason);
                return ValueTask.CompletedTask;
            }
        );

        await connector.Connect.Async();
        Assert.Equal(token, native.Token);
        await SendUdpEchoAsync(connector);
        Assert.Equal("payload"u8.ToArray(), await received.WaitAsync(UdpTestTimeout));

        var packet = DecodePacket(Assert.Single(native.Frames));
        Assert.Equal("udp-echo", new ZlinkStreamHeaderCodec().Decode(packet.Header).Name);
        Assert.Equal("payload"u8.ToArray(), packet.Payload);
        Assert.Equal(2, native.SendAttempts);

        native.Events.Enqueue(new(ZlinkUdpEventType.Disconnected));
        Assert.Equal(
            ZlinkStreamCloseReason.TransportError,
            (await disconnected.Task.WaitAsync(UdpTestTimeout)).CloseReason
        );
        await native.Disposed.Task.WaitAsync(UdpTestTimeout);
        Assert.Equal(1, native.Disposals);
    }

    [Fact]
    public async Task UdpWriteEndsWhenTheConnectionDisconnectsWhileSendsStayBusy()
    {
        var native = new FakeUdpClient { ConnectImmediately = true, BusySends = int.MaxValue };
        var connection = await UdpStreamConnection.ConnectAsync(
            native,
            new byte[2048],
            CancellationToken.None
        );
        try
        {
            var write = connection.WriteAsync(new byte[] { 1 }, CancellationToken.None).AsTask();
            native.Events.Enqueue(new(ZlinkUdpEventType.Disconnected));
            var udp = Assert.IsType<UdpStreamConnection>(connection);
            var disconnected = await Assert.ThrowsAsync<ZlinkStreamException>(() =>
                udp.ReadFrameAsync(CancellationToken.None).AsTask().WaitAsync(UdpTestTimeout)
            );
            Assert.Equal(ZlinkStreamErrorCode.Disconnected, disconnected.Error.Code);
            var rejected = Assert.Throws<ZlinkStreamException>(() =>
                udp.SubmitDatagramUnreliable(default, 0, null, CancellationToken.None)
            );
            Assert.Equal(ZlinkStreamErrorCode.Disconnected, rejected.Error.Code);
            await Assert.ThrowsAsync<IOException>(() => write.WaitAsync(UdpTestTimeout));
        }
        finally
        {
            await connection.CloseAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(new byte[] { 2, 0, 7, 0, 1 })] // unknown version
    [InlineData(new byte[] { 1, 0, 0, 0, 1 })] // slot 0
    [InlineData(new byte[] { 1, 0, 7, 0, 0 })] // generation 0
    [InlineData(new byte[] { 1, 0, 8, 0, 1 })] // slot missing from the table
    [InlineData(new byte[] { 1, 0, 7, 0 })] // length mismatch
    public async Task InvalidActorGenerationControlIsADecodeError(byte[] payload)
    {
        // Stream Connector §4.6: these .actor.generation payloads are decode errors.
        var native = new FakeUdpClient { ConnectImmediately = true };
        await using var connector = CreateUdpConnector(
            UdpOptions(new Uri("tls://127.0.0.1:1"), new byte[2048]),
            native
        );
        var error = new TaskCompletionSource<ZlinkStreamError>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var subscription = connector.OnErrorReceived(
            (failure, _) =>
            {
                error.TrySetResult(failure);
                return ValueTask.CompletedTask;
            }
        );

        await connector.Connect.Async();
        native.Events.Enqueue(
            new(
                ZlinkUdpEventType.Message,
                Data: ZlinkStreamFrameCodec.Encode(
                    ControlHeader(new ZlinkStreamHeaderCodec(), ZlinkStreamActors.BoundControlName),
                    BoundPayload(7, "actor")
                )
            )
        );
        native.Events.Enqueue(
            new(
                ZlinkUdpEventType.Message,
                Data: ZlinkStreamFrameCodec.Encode(
                    ControlHeader(new ZlinkStreamHeaderCodec(), "$zlink.actor.generation"),
                    payload
                )
            )
        );
        Assert.Equal(
            ZlinkStreamErrorCode.FrameDecodeFailed,
            (await error.Task.WaitAsync(UdpTestTimeout)).Code
        );
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task UdpUnreliableKindIsADecodeErrorThatClosesTheConnection(bool withPacketInfo)
    {
        // Stream Connector §5.1: UDP carries only Send plus the Core prefix, so an Unreliable
        // (kind 6) packet on a UDP connection is a decode error on either lane.
        var native = new FakeUdpClient { ConnectImmediately = true };
        await using var connector = CreateUdpConnector(
            UdpOptions(new Uri("tls://127.0.0.1:1"), new byte[2048]),
            native
        );
        var received = ObserveUdpEcho(connector);
        var error = new TaskCompletionSource<ZlinkStreamError>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var disconnected = new TaskCompletionSource<ZlinkStreamDisconnected>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var errorSubscription = connector.OnErrorReceived(
            (failure, _) =>
            {
                error.TrySetResult(failure);
                return ValueTask.CompletedTask;
            }
        );
        using var disconnectSubscription = connector.OnDisconnected(
            (reason, _) =>
            {
                disconnected.TrySetResult(reason);
                return ValueTask.CompletedTask;
            }
        );
        var header = new ZlinkStreamHeaderCodec().Encode(
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Unreliable,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.None,
                null,
                "udp-echo",
                ZlinkStreamMetadata.Empty,
                Channel: 4
            )
        );

        await connector.Connect.Async();
        native.Events.Enqueue(
            new(
                ZlinkUdpEventType.Message,
                Data: ZlinkStreamFrameCodec.Encode(header.Span, "payload"u8),
                PacketInfo: withPacketInfo ? new ZlinkUdpPacketInfo(4, 1, 0) : null
            )
        );

        Assert.Same(error.Task, await Task.WhenAny(error.Task, received).WaitAsync(UdpTestTimeout));
        Assert.Equal(ZlinkStreamErrorCode.FrameDecodeFailed, (await error.Task).Code);
        Assert.Equal(
            ZlinkStreamCloseReason.ProtocolError,
            (await disconnected.Task.WaitAsync(UdpTestTimeout)).CloseReason
        );
        Assert.False(received.IsCompleted, "The Unreliable packet reached the packet handler.");
    }

    [Fact]
    public async Task UdpRejectsTruncatedReliableMessageWithoutJoiningTheNextMessage()
    {
        var native = new FakeUdpClient { ConnectImmediately = true };
        await using var connector = CreateUdpConnector(
            UdpOptions(new Uri("tls://127.0.0.1:1"), new byte[2048]),
            native
        );
        var received = ObserveUdpEcho(connector);
        var error = new TaskCompletionSource<ZlinkStreamError>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var disconnected = new TaskCompletionSource<ZlinkStreamDisconnected>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var errorSubscription = connector.OnErrorReceived(
            (failure, _) =>
            {
                error.TrySetResult(failure);
                return ValueTask.CompletedTask;
            }
        );
        using var disconnectSubscription = connector.OnDisconnected(
            (reason, _) =>
            {
                disconnected.TrySetResult(reason);
                return ValueTask.CompletedTask;
            }
        );

        var frame = PushFrame("udp-echo", "payload"u8.ToArray(), compressed: false);
        var split = frame.Length / 2;
        await connector.Connect.Async();
        native.Events.Enqueue(new(ZlinkUdpEventType.Message, Data: frame[..split]));
        native.Events.Enqueue(new(ZlinkUdpEventType.Message, Data: frame[split..]));

        Assert.Same(error.Task, await Task.WhenAny(error.Task, received).WaitAsync(UdpTestTimeout));
        Assert.Equal(ZlinkStreamErrorCode.FrameDecodeFailed, (await error.Task).Code);
        Assert.Equal(
            ZlinkStreamCloseReason.ProtocolError,
            (await disconnected.Task.WaitAsync(UdpTestTimeout)).CloseReason
        );
        await native.Disposed.Task.WaitAsync(UdpTestTimeout);
        Assert.False(received.IsCompleted, "The split STREAM frame reached the packet handler.");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task UdpWithoutHandshakeFallsBackToTlsWithinTheConnectAttempt(bool unreliable)
    {
        using var certificate = CreateSelfSignedCertificate();
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var server = Task.Run(async () =>
        {
            using var client = await listener.AcceptTcpClientAsync().WaitAsync(UdpTestTimeout);
            await using var stream = new SslStream(client.GetStream());
            await stream.AuthenticateAsServerAsync(certificate).WaitAsync(UdpTestTimeout);
            var (header, payload) = await ReadPacketAsync(stream).WaitAsync(UdpTestTimeout);
            await WritePacketAsync(stream, header, payload);
        });

        var native = new FakeUdpClient();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        var options = UdpOptions(new Uri($"tls://127.0.0.1:{port}"), new byte[2048]);
        await using var connector = CreateUdpConnector(options, native);
        var received = ObserveUdpEcho(connector);

        await connector.Connect.Async();
        Assert.Equal(1, native.Disposals);
        await SendUdpEchoAsync(connector, unreliable);
        Assert.Equal("payload"u8.ToArray(), await received.WaitAsync(UdpTestTimeout));
        Assert.Empty(native.Frames);
        await server;
    }

    [Fact]
    public async Task UdpHandshakeWinsOverPendingTlsAndClosesItsSocket()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var native = new FakeUdpClient();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        await using var connector = CreateUdpConnector(
            UdpOptions(new Uri($"tls://127.0.0.1:{port}"), new byte[2048]),
            native
        );
        var echo = ObserveUdpEcho(connector);

        var connecting = connector.Connect.Async().AsTask();
        using var secure = await listener.AcceptTcpClientAsync().WaitAsync(UdpTestTimeout);
        native.Events.Enqueue(new(ZlinkUdpEventType.Connected));
        await connecting;
        Assert.Equal(0, native.Disposals);

        await SendUdpEchoAsync(connector);
        Assert.Equal("payload"u8.ToArray(), await echo.WaitAsync(UdpTestTimeout));
        using var stream = secure.GetStream();
        var buffer = new byte[4096];
        while (await stream.ReadAsync(buffer).AsTask().WaitAsync(UdpTestTimeout) != 0) { }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task UdpTransportErrorFallsBackToWss(bool unreliable)
    {
        using var certificate = CreateSelfSignedCertificate();
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.ConfigureKestrel(options =>
            options.Listen(IPAddress.Loopback, 0, listen => listen.UseHttps(certificate))
        );
        await using var app = builder.Build();
        app.UseWebSockets();
        app.Map(
            "/echo",
            async (HttpContext context) =>
            {
                using var socket = await context.WebSockets.AcceptWebSocketAsync();
                var frame = await ReceiveWebSocketMessageAsync(socket).WaitAsync(UdpTestTimeout);
                await socket.SendAsync(
                    frame,
                    WebSocketMessageType.Binary,
                    true,
                    context.RequestAborted
                );
            }
        );
        await app.StartAsync();

        var fallback = new UriBuilder(app.Urls.Single()) { Scheme = "wss", Path = "/echo" };
        var native = new FakeUdpClient { FailUpdate = true };
        await using var connector = CreateUdpConnector(
            UdpOptions(fallback.Uri, new byte[2048]),
            native
        );
        var received = ObserveUdpEcho(connector);

        await connector.Connect.Async();
        Assert.Equal(1, native.Disposals);
        await SendUdpEchoAsync(connector, unreliable);
        Assert.Equal("payload"u8.ToArray(), await received.WaitAsync(UdpTestTimeout));
    }

    [Fact]
    public async Task ExplicitUdpDenialDoesNotStartSecureFallback()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var native = new FakeUdpClient();
        native.Events.Enqueue(new(ZlinkUdpEventType.Disconnected, ConnectionDenied: true));
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        await using var connector = CreateUdpConnector(
            UdpOptions(new Uri($"tls://127.0.0.1:{port}"), new byte[2048]),
            native
        );

        var failure = await Assert.ThrowsAsync<ZlinkStreamException>(async () =>
            await connector.Connect.Async()
        );

        Assert.Contains("UDP connection denied", failure.Error.Message);
        Assert.False(listener.Pending());
        Assert.Equal(1, native.Disposals);
    }

    [Fact]
    public async Task UdpDenialAfterFallbackStartsFailsTheAttemptAndClosesTls()
    {
        var native = new FakeUdpClient();
        var tls = new RecordingCloseConnection();
        var connecting = StartUdpFallback(
            native,
            token => CompleteTlsOnCancellationAsync(tls, token)
        );

        native.Events.Enqueue(new(ZlinkUdpEventType.Disconnected, ConnectionDenied: true));

        var failure = await Assert.ThrowsAsync<ZlinkStreamException>(() =>
            connecting.WaitAsync(UdpTestTimeout)
        );
        Assert.Equal(ZlinkStreamErrorCode.Disconnected, failure.Error.Code);
        Assert.Contains("UDP connection denied", failure.Error.Message);
        Assert.Equal(1, native.Disposals);
        Assert.Equal(1, tls.CloseCount);
    }

    [Fact]
    public async Task TlsSuccessBeforeLateUdpDenialKeepsTls()
    {
        var tls = new RecordingCloseConnection();
        // Complete TLS inline before the fake returns the denial to the UDP attempt.
        var tlsConnected = new TaskCompletionSource<IZlinkStreamConnection>();
        var native = new FakeUdpClient
        {
            OnEventPolled = entry =>
            {
                if (entry.ConnectionDenied)
                    tlsConnected.SetResult(tls);
            },
        };
        var connecting = StartUdpFallback(native, _ => new(tlsConnected.Task));

        native.Events.Enqueue(new(ZlinkUdpEventType.Disconnected, ConnectionDenied: true));

        Assert.Same(tls, await connecting.WaitAsync(UdpTestTimeout));
        Assert.Equal(1, native.Disposals);
        Assert.Equal(0, tls.CloseCount);
        await tls.CloseAsync(CancellationToken.None);
    }

    [Fact]
    public async Task UdpSuccessClosesTlsWhenBothConnectionsSucceed()
    {
        var native = new FakeUdpClient();
        var tls = new RecordingCloseConnection();
        var connecting = StartUdpFallback(
            native,
            token => CompleteTlsOnCancellationAsync(tls, token)
        );

        native.Events.Enqueue(new(ZlinkUdpEventType.Connected));

        var winner = await connecting.WaitAsync(UdpTestTimeout);
        try
        {
            Assert.IsType<UdpStreamConnection>(winner);
            Assert.Equal(0, native.Disposals);
            Assert.Equal(1, tls.CloseCount);
        }
        finally
        {
            await winner.CloseAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ExternalCancellationDuringUdpFallbackClosesTheSuccessfulConnection()
    {
        var native = new FakeUdpClient();
        var tls = new RecordingCloseConnection();
        using var cancellation = new CancellationTokenSource();
        var connecting = StartUdpFallback(
            native,
            token => CompleteTlsOnCancellationAsync(tls, token),
            cancellationToken: cancellation.Token
        );

        cancellation.Cancel();

        var failure = await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            connecting.WaitAsync(UdpTestTimeout)
        );
        Assert.Equal(cancellation.Token, failure.CancellationToken);
        Assert.Equal(1, native.Disposals);
        Assert.Equal(1, tls.CloseCount);
    }

    [Fact]
    public async Task TlsStartsOnlyAfterTheUdpFallbackDelay()
    {
        var tlsStarts = 0;
        var tls = new RecordingCloseConnection();
        ValueTask<IZlinkStreamConnection> ConnectTls(CancellationToken _)
        {
            Interlocked.Increment(ref tlsStarts);
            return ValueTask.FromResult<IZlinkStreamConnection>(tls);
        }

        var beforeDelay = new FakeUdpClient();
        var connecting = StartUdpFallback(beforeDelay, ConnectTls, Timeout.InfiniteTimeSpan);
        beforeDelay.Events.Enqueue(new(ZlinkUdpEventType.Connected));
        var winner = await connecting.WaitAsync(UdpTestTimeout);
        try
        {
            Assert.IsType<UdpStreamConnection>(winner);
            Assert.Equal(0, Volatile.Read(ref tlsStarts));
        }
        finally
        {
            await winner.CloseAsync(CancellationToken.None);
        }

        var afterDelay = new FakeUdpClient();
        connecting = StartUdpFallback(afterDelay, ConnectTls, TimeSpan.Zero);
        Assert.Same(tls, await connecting.WaitAsync(UdpTestTimeout));
        Assert.Equal(1, Volatile.Read(ref tlsStarts));
        Assert.Equal(1, afterDelay.Disposals);
        await tls.CloseAsync(CancellationToken.None);
    }

    [Theory]
    [InlineData("tcp")]
    [InlineData("ws")]
    public void UdpRejectsPlaintextFallback(string scheme)
    {
        var options = UdpOptions(new Uri($"{scheme}://127.0.0.1:12345"), new byte[2048]);
        var error = Assert.Throws<ZlinkStreamException>(() =>
            ZlinkStreamConnectorFactory.Create(options)
        );

        Assert.Equal(ZlinkStreamErrorCode.ConfigurationError, error.Error.Code);
        Assert.Contains("must use tls:// or wss://", error.Error.Message);
    }

    [Fact]
    public async Task UdpConnectTimeoutClosesPendingNativeAttemptBeforeSecureDelay()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        var native = new FakeUdpClient();
        var options = UdpOptions(
            new Uri($"tls://127.0.0.1:{port}"),
            new byte[2048],
            connectTimeout: TimeSpan.FromMilliseconds(100)
        );
        await using var connector = new ZlinkStreamConnector(
            options,
            cancellation =>
                ZlinkStreamTransportFactory.ConnectAsync(options, cancellation, (_, _) => native)
        );

        var failure = await Assert.ThrowsAsync<ZlinkStreamException>(async () =>
            await connector.Connect.Async()
        );
        Assert.Equal(ZlinkStreamErrorCode.ConnectTimeout, failure.Error.Code);
        Assert.Equal(1, native.Disposals);
        Assert.False(listener.Pending());
    }

    [NativeUdpClientFact]
    public void NativeUdpOversizeReportsValidationWithNativeCause()
    {
        using var native = ZlinkUdpNativeClient.Create(0, 0);
        var failure = Assert.Throws<ZlinkStreamException>(() =>
            native.SendUnreliable(0, 0, 1, new byte[891])
        );

        Assert.Equal(ZlinkStreamErrorCode.ValidationFailed, failure.Error.Code);
        Assert.Equal(
            ZlinkUdpNativeClient.SubmitResult.MessageTooLarge,
            Assert.IsType<ZlinkUdpNativeClient.SubmitException>(failure.InnerException).Result
        );
    }

    [NativeUdpFact]
    public async Task NativeUdpUpdateUsesTheClockThatCreatedTheClient()
    {
        // Run in a fresh test process with its own token so this call starts the native clock.
        _ = NativeUdpNow();
        await Task.Delay(TimeSpan.FromSeconds(3));
        var token = await File.ReadAllBytesAsync(
            Environment.GetEnvironmentVariable("ZLINK_UDP_TEST_TOKEN_FILE")!
        );
        using var client = ZlinkUdpNativeClient.Create(1234567, 2345678);
        client.Connect(token);

        var deadline = NativeUdpNow() + 1;
        while (NativeUdpNow() < deadline)
        {
            client.Update();
            var entry = client.Poll();
            if (entry.Type == ZlinkUdpEventType.Connected)
                return;
            Assert.Equal(ZlinkUdpEventType.None, entry.Type);
            await Task.Delay(2);
        }
        Assert.Fail("The UDP handshake did not complete on the native clock.");
    }

    [DllImport(
        "zlink_udp_client",
        EntryPoint = "zlink_udp_client_now",
        CallingConvention = CallingConvention.Cdecl
    )]
    private static extern double NativeUdpNow();

    [NativeUdpFact]
    public async Task NativeUdpServerEchoesReliableStreamFrame()
    {
        var endpoint = new Uri(Environment.GetEnvironmentVariable("ZLINK_UDP_TEST_ENDPOINT")!);
        var token = await File.ReadAllBytesAsync(
            Environment.GetEnvironmentVariable("ZLINK_UDP_TEST_TOKEN_FILE")!
        );
        await using var connector = ZlinkStreamConnectorFactory.Create(
            UdpOptions(new Uri("tls://127.0.0.1:1"), token, endpoint)
        );
        var received = ObserveUdpEcho(connector);
        var payload = new byte[12000];
        new Random(6533).NextBytes(payload);

        await connector.Connect.Async();
        await connector
            .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, payload))
            .PacketName("udp-echo")
            .Async();

        Assert.Equal(payload, await received.WaitAsync(UdpTestTimeout));
    }

    [NativeUdpFact]
    public async Task NativeUdpServerEchoesUnreliableStreamFrame()
    {
        var endpoint = new Uri(Environment.GetEnvironmentVariable("ZLINK_UDP_TEST_ENDPOINT")!);
        var token = await File.ReadAllBytesAsync(
            Environment.GetEnvironmentVariable("ZLINK_UDP_TEST_TOKEN_FILE")!
        );
        await using var connector = ZlinkStreamConnectorFactory.Create(
            UdpOptions(new Uri("tls://127.0.0.1:1"), token, endpoint)
        );
        var received = ObserveUdpEcho(connector);
        await connector.Connect.Async();

        var oversized = await Assert.ThrowsAsync<ZlinkStreamException>(async () =>
            await connector
                .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, new byte[891]))
                .PacketName("udp-echo")
                .Unreliable(255)
                .Async()
        );
        Assert.Equal(ZlinkStreamErrorCode.ValidationFailed, oversized.Error.Code);
        Assert.Equal(
            ZlinkUdpNativeClient.SubmitResult.MessageTooLarge,
            Assert.IsType<ZlinkUdpNativeClient.SubmitException>(oversized.InnerException).Result
        );

        var payload = new byte[800];
        var compressed = await Assert.ThrowsAsync<ZlinkStreamException>(async () =>
            await connector
                .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, payload))
                .PacketName("udp-echo")
                .Compress()
                .Unreliable(255)
                .Async()
        );
        Assert.Equal(ZlinkStreamErrorCode.ValidationFailed, compressed.Error.Code);

        await connector
            .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, payload))
            .PacketName("udp-echo")
            .Unreliable(255)
            .Async();
        Assert.Equal(payload, await received.WaitAsync(UdpTestTimeout));
        Assert.Equal(
            default,
            Assert.IsType<ZlinkStreamConnector>(connector).GetUnreliableDropCounts()
        );
    }

    public sealed class NativeUdpClientFactAttribute : FactAttribute
    {
        public NativeUdpClientFactAttribute()
        {
            if (Environment.GetEnvironmentVariable("ZLINK_UDP_TEST_NATIVE_CLIENT") != "1")
                Skip =
                    "Set ZLINK_UDP_TEST_NATIVE_CLIENT when the native client library is available.";
        }
    }

    public sealed class NativeUdpFactAttribute : FactAttribute
    {
        public NativeUdpFactAttribute()
        {
            if (
                Environment.GetEnvironmentVariable("ZLINK_UDP_TEST_ENDPOINT") is null
                || Environment.GetEnvironmentVariable("ZLINK_UDP_TEST_TOKEN_FILE") is null
            )
                Skip =
                    "Set ZLINK_UDP_TEST_ENDPOINT and ZLINK_UDP_TEST_TOKEN_FILE for the native server.";
        }
    }

    private static ZlinkStreamConnectorOptions UdpOptions(
        Uri fallback,
        byte[] token,
        Uri? endpoint = null,
        ulong protocolId = 1234567,
        ulong clientId = 2345678,
        TimeSpan? connectTimeout = null
    ) =>
        new()
        {
            Endpoint = endpoint ?? new Uri("udp://127.0.0.1:12345"),
            Udp = new ZlinkStreamUdpOptions
            {
                ProtocolId = protocolId,
                ClientId = clientId,
                FallbackEndpoint = fallback,
                ConnectTokenProvider = _ => ValueTask.FromResult<ReadOnlyMemory<byte>>(token),
            },
            Heartbeat = DisabledHeartbeat(),
            DispatchMode = ZlinkStreamDispatchMode.Immediate,
            ConnectTimeout = connectTimeout ?? UdpTestTimeout,
            Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
            SkipServerCertificateValidation = true,
        };

    private static ZlinkStreamConnector CreateUdpConnector(
        ZlinkStreamConnectorOptions options,
        FakeUdpClient native
    ) =>
        new ZlinkStreamConnector(
            options,
            cancellation =>
                ZlinkStreamTransportFactory.ConnectAsync(
                    options,
                    cancellation,
                    (protocol, client) =>
                    {
                        Assert.Equal(options.Udp!.ProtocolId, protocol);
                        Assert.Equal(options.Udp.ClientId, client);
                        return native;
                    },
                    TimeSpan.FromMilliseconds(25)
                )
        );

    private static Task<IZlinkStreamConnection> StartUdpFallback(
        FakeUdpClient native,
        Func<CancellationToken, ValueTask<IZlinkStreamConnection>> connectTls,
        TimeSpan udpFallbackDelay = default,
        CancellationToken cancellationToken = default
    )
    {
        var options = UdpOptions(new Uri("tls://127.0.0.1:1"), new byte[2048]);
        return ZlinkStreamUdpFallback
            .ConnectAsync(
                options.Udp!,
                (_, _) => native,
                connectTls,
                udpFallbackDelay,
                cancellationToken
            )
            .AsTask();
    }

    private static async ValueTask<IZlinkStreamConnection> CompleteTlsOnCancellationAsync(
        IZlinkStreamConnection connection,
        CancellationToken cancellationToken
    )
    {
        // The TLS handshake is pending until cancellation, then reports a connection that
        // has completed despite cancellation. The caller must close that connection.
        var connected = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var registration = cancellationToken.Register(() => connected.SetResult());
        await connected.Task;
        return connection;
    }

    private static Task<byte[]> ObserveUdpEcho(IZlinkStreamConnector connector)
    {
        var received = new TaskCompletionSource<byte[]>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        connector.On(
            "udp-echo",
            (message, _) =>
            {
                received.TrySetResult(message.Payload.Payload.ToArray());
                return ValueTask.CompletedTask;
            }
        );
        return received.Task;
    }

    private static ValueTask SendUdpEchoAsync(
        IZlinkStreamConnector connector,
        bool unreliable = false
    )
    {
        var send = connector
            .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, "payload"u8.ToArray()))
            .PacketName("udp-echo");
        return (unreliable ? send.Unreliable(255) : send).Async();
    }

    private sealed class FakeUdpClient : IZlinkUdpClient
    {
        internal System.Collections.Concurrent.ConcurrentQueue<ZlinkUdpEvent> Events { get; } =
            new();
        internal List<byte[]> Frames { get; } = [];
        internal TaskCompletionSource Disposed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal Action<ZlinkUdpEvent>? OnEventPolled { get; init; }
        internal List<byte> UnreliableChannels { get; } = [];
        internal bool ConnectImmediately { get; init; }
        internal bool FailUpdate { get; init; }
        internal int BusySends { get; init; }
        internal int SendAttempts { get; private set; }
        internal byte[]? Token { get; private set; }
        internal int Disposals { get; private set; }

        public void Connect(byte[] token)
        {
            Token = token;
            if (ConnectImmediately)
                Events.Enqueue(new(ZlinkUdpEventType.Connected));
        }

        public void Update()
        {
            if (FailUpdate)
                throw new IOException("Fake UDP update failed.");
        }

        public ZlinkUdpEvent Poll()
        {
            if (!Events.TryDequeue(out var entry))
                return default;

            OnEventPolled?.Invoke(entry);
            return entry;
        }

        public ZlinkUdpReceiveDrops GetReceiveDrops() =>
            new(staleSequence: 3, invalidFrame: 4, oversizedFrame: 5, discardedByLegacyPoll: 6);

        public bool TrySendReliable(ReadOnlyMemory<byte> frame)
        {
            if (++SendAttempts <= BusySends)
                return false;
            var copy = frame.ToArray();
            Frames.Add(copy);
            Events.Enqueue(new(ZlinkUdpEventType.Message, Data: copy));
            return true;
        }

        public void SendUnreliable(
            byte channel,
            ushort bindingGeneration,
            ushort headerLength,
            ReadOnlyMemory<byte> body
        )
        {
            UnreliableChannels.Add(channel);
            var frame = ZlinkStreamFrameCodec.Encode(
                body.Span[..headerLength],
                body.Span[headerLength..]
            );
            Events.Enqueue(
                new(
                    ZlinkUdpEventType.Message,
                    Data: frame,
                    PacketInfo: new ZlinkUdpPacketInfo(channel, 0, bindingGeneration)
                )
            );
        }

        public void Dispose()
        {
            Disposals++;
            Disposed.TrySetResult();
        }
    }
}
