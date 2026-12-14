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

    [QuicAbiFact]
    public async Task QuicIdleReadWaitsOnceWithoutPolling()
    {
        ResetQuicAbi(8);
        var connection = await UdpStreamConnection.ConnectAsync(
            CreateNativeQuicClient(),
            CancellationToken.None
        );
        var read = connection.ReadFrameAsync(CancellationToken.None).AsTask();
        try
        {
            AwaitQuicAbiStatus(5, 2);
            Assert.True(
                QuicAbiStatus(5) == 2 && QuicAbiStatus(6) == 1,
                $"Expected one handshake wait and one idle wait with only the handshake polled. "
                    + $"Observed {QuicAbiStatus(5)} waits and {QuicAbiStatus(6)} polls."
            );
            Assert.False(read.IsCompleted);
        }
        finally
        {
            await connection.CloseAsync(CancellationToken.None);
            await Assert.ThrowsAsync<IOException>(() => read.WaitAsync(UdpTestTimeout));
            AwaitQuicAbiStatus(1, 1);
        }
    }

    [QuicAbiFact]
    public async Task QuicConnectorDisposeWakesPendingNativeRead()
    {
        ResetQuicAbi(8);
        var connector = ZlinkStreamConnectorFactory.Create(
            UdpOptions(new Uri("tls://127.0.0.1:1"), caCertificatePath: "fixture.pem")
        );
        try
        {
            await connector.Connect.Async();
            AwaitQuicAbiStatus(5, 2);
            Assert.Equal(1, QuicAbiStatus(7));
        }
        finally
        {
            await connector.DisposeAsync().AsTask().WaitAsync(UdpTestTimeout);
        }

        AwaitQuicAbiStatus(1, 1);
        Assert.Equal(2, QuicAbiStatus(7));
        Assert.Equal(1, QuicAbiStatus(1));
    }

    [QuicAbiFact]
    public async Task QuicBusyWriteRetainsReceiveCreditUntilReadOrClose()
    {
        ResetQuicAbi(9);
        var header = ControlHeader(new ZlinkStreamHeaderCodec(), "$zlink.pong");
        var frame = ZlinkStreamFrameCodec.Encode(header, "inbound"u8);
        SetQuicAbiReceiveFrame(frame, (UIntPtr)frame.Length);
        var connection = await UdpStreamConnection.ConnectAsync(
            CreateNativeQuicClient(),
            CancellationToken.None
        );
        try
        {
            await connection
                .WriteAsync(frame, CancellationToken.None)
                .AsTask()
                .WaitAsync(UdpTestTimeout);
            Assert.Equal(4, QuicAbiStatus(6)); // Handshake and three reliable frames.
            Assert.Equal(4, QuicAbiStatus(9)); // Initial BUSY and three retries.
            Assert.Equal(0, QuicAbiStatus(8)); // No reliable credit returned by polling.

            var first = await connection
                .ReadFrameAsync(CancellationToken.None)
                .AsTask()
                .WaitAsync(UdpTestTimeout);
            Assert.Equal("inbound"u8.ToArray(), first.Payload.ToArray());
            Assert.Equal(1, QuicAbiStatus(8));
            Assert.Equal(2, QuicAbiStatus(3)); // Handshake and the consumed frame.
        }
        finally
        {
            await connection.CloseAsync(CancellationToken.None);
        }

        await connection.CloseAsync(CancellationToken.None);
        Assert.Equal(7, QuicAbiStatus(8)); // All three release bits.
        Assert.Equal(4, QuicAbiStatus(3)); // Each event was released exactly once.
        Assert.Equal(1, QuicAbiStatus(1));
    }

    [QuicAbiFact]
    public async Task QuicPollErrorReleasesUnreadEventsBeforeCompletingBusyWrite()
    {
        ResetQuicAbi(10);
        SetQuicAbiReceiveFrame([1], (UIntPtr)1);
        var connection = await UdpStreamConnection.ConnectAsync(
            CreateNativeQuicClient(),
            CancellationToken.None
        );
        try
        {
            var failure = await Assert.ThrowsAsync<IOException>(() =>
                connection
                    .WriteAsync(new byte[] { 1 }, CancellationToken.None)
                    .AsTask()
                    .WaitAsync(UdpTestTimeout)
            );
            Assert.Contains("Could not poll", failure.Message);
            Assert.Equal(7, QuicAbiStatus(8));
            Assert.Equal(4, QuicAbiStatus(3));
            Assert.Same(
                failure,
                await Assert.ThrowsAsync<IOException>(() =>
                    connection
                        .ReadFrameAsync(CancellationToken.None)
                        .AsTask()
                        .WaitAsync(UdpTestTimeout)
                )
            );
        }
        finally
        {
            await connection.CloseAsync(CancellationToken.None);
        }
        Assert.Equal(4, QuicAbiStatus(3));
    }

    [Theory]
    [InlineData(typeof(DllNotFoundException))]
    [InlineData(typeof(EntryPointNotFoundException))]
    [InlineData(typeof(BadImageFormatException))]
    public async Task QuicLoaderFailureIsAConfigurationError(Type failureType)
    {
        var loaderFailure = (Exception)Activator.CreateInstance(failureType)!;
        var options = UdpOptions(new Uri("tls://127.0.0.1:1"), caCertificatePath: "fixture.pem");
        await using var connector = new ZlinkStreamConnector(
            options,
            token =>
                ZlinkStreamTransportFactory.ConnectAsync(options, token, _ => throw loaderFailure)
        );

        var failure = await Assert.ThrowsAsync<ZlinkStreamException>(() =>
            connector.Connect.Async().AsTask()
        );
        Assert.Equal(ZlinkStreamErrorCode.ConfigurationError, failure.Error.Code);
        Assert.Same(loaderFailure, failure.Error.Exception);
    }

    [QuicAbiFact]
    public void WindowsQuicWithoutCaFailsDuringOptionValidation()
    {
        ResetQuicAbi(5);
        var failure = Assert.Throws<ZlinkStreamException>(() =>
            ZlinkStreamConnectorFactory.Create(
                UdpOptions(new Uri("tls://127.0.0.1:1"), caCertificatePath: null)
            )
        );

        Assert.Equal(ZlinkStreamErrorCode.ConfigurationError, failure.Error.Code);
        Assert.Contains("PEM CA file", failure.Error.Message);
        Assert.Equal(0, QuicAbiStatus(4));
    }

    [QuicAbiFact]
    public void QuicCreateFailureIsAnIOException()
    {
        ResetQuicAbi(5);
        Assert.Throws<IOException>(() =>
            ZlinkUdpNativeClient.Create(new Uri("udp://127.0.0.1:12345"))
        );
    }

    [QuicAbiFact]
    public async Task QuicPassesCaFileAndServerNameToNativeConfig()
    {
        foreach (var (mode, serverName) in new[] { (6, "quic.example.test"), (7, (string?)null) })
        {
            ResetQuicAbi(mode);
            await using var connector = ZlinkStreamConnectorFactory.Create(
                UdpOptions(
                    new Uri("tls://127.0.0.1:1"),
                    caCertificatePath: "test CA/cert.pem",
                    serverName: serverName
                )
            );

            await connector.Connect.Async();

            Assert.Equal(1, QuicAbiStatus(4));
            await connector.DisposeAsync();
            AwaitQuicAbiStatus(1, 1);
        }
    }

    [QuicAbiFact]
    public async Task QuicDisposeDefersDestroyUntilInFlightPollAndSendReturn()
    {
        foreach (var blockedCall in new[] { 1, 2 })
        {
            ResetQuicAbi(blockedCall);
            using var client = CreateNativeQuicClient();
            var operation = Task.Run(() =>
            {
                if (blockedCall == 1)
                    client.TrySendReliable(new byte[] { 0 });
                else
                    client.Poll().Dispose();
            });
            try
            {
                AwaitQuicAbiStatus(0, 1);
                client.Dispose();
                Assert.Equal(0, QuicAbiStatus(1));
            }
            finally
            {
                ResumeQuicAbi();
                await operation.WaitAsync(UdpTestTimeout);
            }
            Assert.Equal(1, QuicAbiStatus(1));
            Assert.Equal(0, QuicAbiStatus(2));
            Assert.Throws<ObjectDisposedException>(() => client.Poll());
            Assert.Throws<ObjectDisposedException>(() => client.TrySendReliable(new byte[] { 0 }));
            Assert.Equal(0, QuicAbiStatus(2));
        }
    }

    [QuicAbiFact]
    public void QuicFinalizerDestroysAnAbandonedClient()
    {
        ResetQuicAbi(0);
        AbandonQuicClient();
        GC.Collect();
        GC.WaitForPendingFinalizers();
        Assert.Equal(1, QuicAbiStatus(1));
    }

    [QuicAbiFact]
    public void QuicPollFailureReleasesOnlyReturnedEventsAndStatsAreSizeTagged()
    {
        ResetQuicAbi(3);
        using var client = CreateNativeQuicClient();
        Assert.Throws<IOException>(() => client.Poll());
        Assert.Equal(0, QuicAbiStatus(3));

        ResetQuicAbi(4);
        var failure = Assert.Throws<ZlinkStreamException>(() => client.Poll());
        Assert.Equal(ZlinkStreamErrorCode.FrameDecodeFailed, failure.Error.Code);
        Assert.Equal(1, QuicAbiStatus(3));
        var drops = client.GetReceiveDrops();
        Assert.Equal(7UL, drops.ReceiveQueueFull);
    }

    [System.Runtime.CompilerServices.MethodImpl(
        System.Runtime.CompilerServices.MethodImplOptions.NoInlining
    )]
    private static void AbandonQuicClient() => _ = CreateNativeQuicClient();

    [DllImport(
        "zlink_quic_client",
        EntryPoint = "test_reset",
        CallingConvention = CallingConvention.Cdecl
    )]
    private static extern void ResetQuicAbi(int mode);

    [DllImport(
        "zlink_quic_client",
        EntryPoint = "test_status",
        CallingConvention = CallingConvention.Cdecl
    )]
    private static extern int QuicAbiStatus(int field);

    private static void AwaitQuicAbiStatus(int field, int expected) =>
        Assert.True(
            WaitQuicAbiStatus(field, expected, (uint)UdpTestTimeout.TotalMilliseconds) == 1,
            $"QUIC fixture field {field} did not reach {expected}."
        );

    [DllImport(
        "zlink_quic_client",
        EntryPoint = "test_wait_status",
        CallingConvention = CallingConvention.Cdecl
    )]
    private static extern int WaitQuicAbiStatus(int field, int expected, uint timeoutMilliseconds);

    [DllImport(
        "zlink_quic_client",
        EntryPoint = "test_resume",
        CallingConvention = CallingConvention.Cdecl
    )]
    private static extern void ResumeQuicAbi();

    [DllImport(
        "zlink_quic_client",
        EntryPoint = "test_receive_frame",
        CallingConvention = CallingConvention.Cdecl
    )]
    private static extern void SetQuicAbiReceiveFrame(byte[] data, UIntPtr length);

    public sealed class QuicAbiFactAttribute : FactAttribute
    {
        public QuicAbiFactAttribute()
        {
            if (Environment.GetEnvironmentVariable("ZLINK_QUIC_TEST_SHIM") is not { } path)
                Skip = "Requires the instrumented QUIC ABI fixture.";
            else
                _ = QuicAbiFixture.Value;
        }
    }

    private static readonly Lazy<IntPtr> QuicAbiFixture = new(() =>
    {
        var fixture = NativeLibrary.Load(
            Environment.GetEnvironmentVariable("ZLINK_QUIC_TEST_SHIM")!
        );
        NativeLibrary.SetDllImportResolver(typeof(StreamConnectorTests).Assembly, Resolve);
        return fixture;

        IntPtr Resolve(string name, System.Reflection.Assembly _, DllImportSearchPath? __) =>
            name == "zlink_quic_client" ? fixture : IntPtr.Zero;
    });

    [Fact]
    public async Task UdpConnectCancellationCompletesBeforeNativeWaitReturns()
    {
        using var cancellation = new CancellationTokenSource();
        var native = new FakeUdpClient { CloseWakesWait = false };
        var connecting = UdpStreamConnection.ConnectAsync(native, cancellation.Token).AsTask();
        try
        {
            await native.WaitUntilNativeWaitAsync(1);
            cancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                connecting.WaitAsync(UdpTestTimeout)
            );
            Assert.Equal(1, native.Disposals);
        }
        finally
        {
            native.RestoreSendBudget();
        }
    }

    [Fact]
    public async Task UdpFallbackReturnsBeforeLosingNativeWaitReturns()
    {
        var native = new FakeUdpClient { CloseWakesWait = false };
        var secure = new RecordingCloseConnection();
        var connecting = StartUdpFallback(
            native,
            async _ =>
            {
                await native.WaitUntilNativeWaitAsync(1);
                return secure;
            }
        );
        try
        {
            Assert.Same(secure, await connecting.WaitAsync(UdpTestTimeout));
            Assert.Equal(1, native.Disposals);
        }
        finally
        {
            native.RestoreSendBudget();
            await secure.CloseAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task UdpConnectorDisposeCompletesBeforeNativeWaitReturns()
    {
        var native = new FakeUdpClient { ConnectImmediately = true, CloseWakesWait = false };
        var connector = CreateUdpConnector(UdpOptions(new Uri("tls://127.0.0.1:1")), native);
        try
        {
            await connector.Connect.Async();
            await native.WaitUntilNativeWaitAsync(2);
            await connector.DisposeAsync().AsTask().WaitAsync(UdpTestTimeout);
            Assert.Equal(1, native.Disposals);
        }
        finally
        {
            native.RestoreSendBudget();
            await connector.DisposeAsync();
        }
    }

    [Fact]
    public async Task UdpCloseCompletesPendingBusyWriteBeforeNativeWaitReturns()
    {
        var native = new FakeUdpClient
        {
            ConnectImmediately = true,
            BusySends = 1,
            CloseWakesWait = false,
        };
        var connection = await UdpStreamConnection.ConnectAsync(native, CancellationToken.None);
        try
        {
            var write = connection.WriteAsync(new byte[] { 1 }, CancellationToken.None).AsTask();
            await native.WaitUntilNativeWaitAsync(2);
            await connection.CloseAsync(CancellationToken.None);
            await Assert.ThrowsAsync<IOException>(() => write.WaitAsync(UdpTestTimeout));
            Assert.Equal(1, native.SendAttempts);
        }
        finally
        {
            native.RestoreSendBudget();
            await connection.CloseAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task UdpBusyWriteKeepsOnlyLatestDatagramPerChannel()
    {
        var native = new FakeUdpClient { ConnectImmediately = true, BusySends = 5 };
        var connection = Assert.IsType<UdpStreamConnection>(
            await UdpStreamConnection.ConnectAsync(native, CancellationToken.None)
        );
        try
        {
            var header = ControlHeader(new ZlinkStreamHeaderCodec(), "$zlink.pong");
            var frame = ZlinkStreamFrameCodec.Encode(header, new byte[] { 99 });
            var write = connection.WriteAsync(frame, CancellationToken.None).AsTask();
            await native.WaitUntilNativeWaitAsync(2);
            var releases = new int[5];
            byte?[] channels = [1, 2, null, 1, 2];
            for (var index = 0; index < channels.Length; index++)
            {
                var captured = index;
                var value = (byte)(index + 1);
                native.EnqueueEvent(
                    UdpMessage(
                        ZlinkStreamFrameCodec.Encode(header, new[] { value }),
                        channels[index] is { } id ? new ZlinkUdpPacketInfo(id, value, 0) : null,
                        () => releases[captured]++
                    )
                );
            }
            await write.WaitAsync(UdpTestTimeout);
            Assert.Equal(new[] { 1, 1, 0, 0, 0 }, releases);

            foreach (byte expected in new byte[] { 3, 4, 5, 99 })
            {
                var received = await connection
                    .ReadFrameAsync(CancellationToken.None)
                    .AsTask()
                    .WaitAsync(UdpTestTimeout);
                Assert.Equal(new[] { expected }, received.Payload.ToArray());
            }
            Assert.Equal(2UL, connection.GetReceiveDrops().ReceiveQueueFull);
            Assert.All(releases, count => Assert.Equal(1, count));
        }
        finally
        {
            await connection.CloseAsync(CancellationToken.None);
        }
    }

    [Fact]
    public void QuicModulePinFailureIsAConfigurationError()
    {
        var error = Assert.Throws<ZlinkStreamException>(() =>
            ZlinkUdpNativeClient.Create(
                new Uri("udp://127.0.0.1:12345"),
                "fixture.pem",
                pinModule: static () => false
            )
        );
        Assert.Equal(ZlinkStreamErrorCode.ConfigurationError, error.Error.Code);
    }

    [Fact]
    public async Task UdpActorSendUsesAnnouncedGenerationAndDispatchesOnlyMatchingPackets()
    {
        var native = new FakeUdpClient { ConnectImmediately = true };
        await using var connector = CreateUdpConnector(
            UdpOptions(new Uri("tls://127.0.0.1:1")),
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
            native.EnqueueEvent(
                UdpMessage(
                    ZlinkStreamFrameCodec.Encode(
                        ControlHeader(new ZlinkStreamHeaderCodec(), name),
                        body
                    ),
                    packetInfo: info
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
            native.EnqueueEvent(
                UdpMessage(
                    ZlinkStreamFrameCodec.Encode(
                        new ZlinkStreamHeaderCodec().Encode(header).Span,
                        body
                    ),
                    packetInfo: generation is { } value ? new ZlinkUdpPacketInfo(7, 0, value) : null
                )
            );
        }
    }

    [Fact]
    public async Task UdpUnreliableSendUsesNativeChannelAndSharesTheReliableHandler()
    {
        var native = new FakeUdpClient { ConnectImmediately = true };
        await using var connector = CreateUdpConnector(
            UdpOptions(new Uri("tls://127.0.0.1:1")),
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
        native.EnqueueEvent(
            UdpMessage(
                ZlinkStreamFrameCodec.Encode(header.Span, "stale-binding"u8),
                packetInfo: new ZlinkUdpPacketInfo(255, 15, 1)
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
        var native = new FakeUdpClient { ConnectImmediately = true, BusySends = 1 };
        var options = UdpOptions(new Uri("tls://127.0.0.1:1"));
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
        Assert.Equal(1, native.ConnectCalls);
        var send = SendUdpEchoAsync(connector).AsTask();
        await native.FirstBusySend.Task.WaitAsync(UdpTestTimeout);
        native.RestoreSendBudget();
        await send.WaitAsync(UdpTestTimeout);
        Assert.Equal("payload"u8.ToArray(), await received.WaitAsync(UdpTestTimeout));

        var packet = DecodePacket(Assert.Single(native.Frames));
        Assert.Equal("udp-echo", new ZlinkStreamHeaderCodec().Decode(packet.Header).Name);
        Assert.Equal("payload"u8.ToArray(), packet.Payload);
        Assert.Equal(2, native.SendAttempts);

        native.EnqueueEvent(new(ZlinkUdpEventType.Disconnected));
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
        var connection = await UdpStreamConnection.ConnectAsync(native, CancellationToken.None);
        try
        {
            var write = connection.WriteAsync(new byte[] { 1 }, CancellationToken.None).AsTask();
            native.EnqueueEvent(new(ZlinkUdpEventType.Disconnected));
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
    [InlineData(false)]
    [InlineData(true)]
    public async Task UdpBusySendRetriesOnlyAfterWaitReturns(bool withEvent)
    {
        var native = new FakeUdpClient { ConnectImmediately = true, BusySends = 1 };
        var connection = await UdpStreamConnection.ConnectAsync(native, CancellationToken.None);
        var waitThread = native.WaitThread!;
        try
        {
            // Dispatch can send a frame (for example a pong) before it asks for another read.
            var header = ControlHeader(new ZlinkStreamHeaderCodec(), "$zlink.pong");
            var frame = ZlinkStreamFrameCodec.Encode(header, "outbound"u8);
            var write = connection.WriteAsync(frame, CancellationToken.None).AsTask();
            await native.WaitUntilNativeWaitAsync(2);
            Assert.False(waitThread.IsThreadPoolThread);
            Assert.Same(waitThread, native.WaitThread);
            Assert.Equal(1, native.SendAttempts);
            Assert.Equal(1, native.PollCalls);
            Assert.False(write.IsCompleted);

            if (withEvent)
                native.EnqueueEvent(UdpMessage(ZlinkStreamFrameCodec.Encode(header, "inbound"u8)));
            else
                native.RestoreSendBudget();
            await write.WaitAsync(UdpTestTimeout);
            Assert.Equal(2, native.WaitCalls);
            Assert.Equal(2, native.SendAttempts);
            Assert.Equal(withEvent ? 2 : 1, native.PollCalls);
            Assert.Equal(frame, Assert.Single(native.Frames));

            var first = await connection
                .ReadFrameAsync(CancellationToken.None)
                .AsTask()
                .WaitAsync(UdpTestTimeout);
            Assert.Equal(
                withEvent ? "inbound"u8.ToArray() : "outbound"u8.ToArray(),
                first.Payload.ToArray()
            );
            if (withEvent)
            {
                var echo = await connection
                    .ReadFrameAsync(CancellationToken.None)
                    .AsTask()
                    .WaitAsync(UdpTestTimeout);
                Assert.Equal("outbound"u8.ToArray(), echo.Payload.ToArray());
            }
        }
        finally
        {
            await connection.CloseAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task UdpCancelledBusySendIsNotRetriedWhenBudgetReturns()
    {
        var native = new FakeUdpClient { ConnectImmediately = true, BusySends = 1 };
        var connection = await UdpStreamConnection.ConnectAsync(native, CancellationToken.None);
        try
        {
            using var cancellation = new CancellationTokenSource();
            var write = connection.WriteAsync(new byte[] { 1 }, cancellation.Token).AsTask();
            await native.FirstBusySend.Task.WaitAsync(UdpTestTimeout);
            cancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                write.WaitAsync(UdpTestTimeout)
            );

            var read = connection.ReadFrameAsync(CancellationToken.None).AsTask();
            native.RestoreSendBudget();
            await native.WaitUntilNativeWaitAsync(3);
            Assert.Equal(1, native.SendAttempts);
            Assert.Empty(native.Frames);

            await connection.CloseAsync(CancellationToken.None);
            await Assert.ThrowsAsync<IOException>(() => read.WaitAsync(UdpTestTimeout));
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
            UdpOptions(new Uri("tls://127.0.0.1:1")),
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
        native.EnqueueEvent(
            UdpMessage(
                ZlinkStreamFrameCodec.Encode(
                    ControlHeader(new ZlinkStreamHeaderCodec(), ZlinkStreamActors.BoundControlName),
                    BoundPayload(7, "actor")
                )
            )
        );
        native.EnqueueEvent(
            UdpMessage(
                ZlinkStreamFrameCodec.Encode(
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
            UdpOptions(new Uri("tls://127.0.0.1:1")),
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
        native.EnqueueEvent(
            UdpMessage(
                ZlinkStreamFrameCodec.Encode(header.Span, "payload"u8),
                packetInfo: withPacketInfo ? new ZlinkUdpPacketInfo(4, 1, 0) : null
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
            UdpOptions(new Uri("tls://127.0.0.1:1")),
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
        native.EnqueueEvent(UdpMessage(frame[..split]));
        native.EnqueueEvent(UdpMessage(frame[split..]));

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
        var options = UdpOptions(new Uri($"tls://127.0.0.1:{port}"));
        await using var connector = CreateUdpConnectorWithTestSecureFallback(options, native);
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
            UdpOptions(new Uri($"tls://127.0.0.1:{port}")),
            native
        );
        var echo = ObserveUdpEcho(connector);

        var connecting = connector.Connect.Async().AsTask();
        using var secure = await listener.AcceptTcpClientAsync().WaitAsync(UdpTestTimeout);
        native.EnqueueEvent(new(ZlinkUdpEventType.Connected));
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
        var native = new FakeUdpClient();
        native.EnqueueEvent(QuicDisconnected(6));
        await using var connector = CreateUdpConnectorWithTestSecureFallback(
            UdpOptions(fallback.Uri),
            native
        );
        var received = ObserveUdpEcho(connector);

        await connector.Connect.Async();
        Assert.Equal(1, native.Disposals);
        await SendUdpEchoAsync(connector, unreliable);
        Assert.Equal("payload"u8.ToArray(), await received.WaitAsync(UdpTestTimeout));
    }

    [Theory]
    [InlineData(1, ZlinkStreamErrorCode.TlsValidationFailed)]
    [InlineData(2, ZlinkStreamErrorCode.Disconnected)]
    [InlineData(3, ZlinkStreamErrorCode.Disconnected)]
    [InlineData(4, ZlinkStreamErrorCode.Disconnected)]
    [InlineData(5, null)]
    [InlineData(6, null)]
    [InlineData(7, null)]
    [InlineData(8, null)]
    [InlineData(9, null)]
    [InlineData(10, null)]
    [InlineData(42, null)]
    public async Task QuicPreConnectedReasonControlsFallback(
        int reason,
        ZlinkStreamErrorCode? error
    )
    {
        var native = new FakeUdpClient();
        native.EnqueueEvent(QuicDisconnected(reason));
        var secure = new RecordingCloseConnection();
        var secureStarts = 0;
        var connecting = StartUdpFallback(
            native,
            _ =>
            {
                ++secureStarts;
                return ValueTask.FromResult<IZlinkStreamConnection>(secure);
            },
            UdpTestTimeout
        );
        if (error is { } expected)
        {
            var failure = await Assert.ThrowsAsync<ZlinkStreamException>(() => connecting);
            Assert.Equal(expected, failure.Error.Code);
            Assert.Equal(0, secureStarts);
        }
        else
        {
            Assert.Same(secure, await connecting.WaitAsync(UdpTestTimeout));
            Assert.Equal(1, secureStarts);
            await secure.CloseAsync(CancellationToken.None);
        }
        Assert.Equal(1, native.Disposals);
    }

    [Theory]
    [InlineData(6, ZlinkStreamCloseReason.TransportError)]
    [InlineData(7, ZlinkStreamCloseReason.TransportError)]
    [InlineData(8, ZlinkStreamCloseReason.ClientClose)]
    [InlineData(9, ZlinkStreamCloseReason.HeartbeatTimeout)]
    [InlineData(10, ZlinkStreamCloseReason.ProtocolError)]
    [InlineData(42, ZlinkStreamCloseReason.TransportError)]
    public async Task QuicPostConnectedReasonIsReported(int reason, ZlinkStreamCloseReason expected)
    {
        var native = new FakeUdpClient { ConnectImmediately = true };
        await using var connector = CreateUdpConnector(
            UdpOptions(new Uri("tls://127.0.0.1:1")),
            native
        );
        var closed = new TaskCompletionSource<ZlinkStreamCloseReason>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var subscription = connector.OnDisconnected(
            (message, _) =>
            {
                closed.TrySetResult(message.CloseReason);
                return ValueTask.CompletedTask;
            }
        );
        await connector.Connect.Async();
        native.EnqueueEvent(QuicDisconnected(reason));
        Assert.Equal(expected, await closed.Task.WaitAsync(UdpTestTimeout));
    }

    private static ZlinkUdpEvent QuicDisconnected(int reason) =>
        new(ZlinkUdpEventType.Disconnected, DisconnectReason: (ZlinkQuicDisconnectReason)reason);

    [Theory]
    [InlineData(
        1,
        ZlinkStreamErrorCode.TlsValidationFailed,
        ZlinkStreamCloseReason.TransportError,
        null
    )]
    [InlineData(2, ZlinkStreamErrorCode.Disconnected, ZlinkStreamCloseReason.TransportError, null)]
    [InlineData(3, ZlinkStreamErrorCode.Disconnected, ZlinkStreamCloseReason.TransportError, null)]
    [InlineData(4, ZlinkStreamErrorCode.Disconnected, ZlinkStreamCloseReason.TransportError, null)]
    [InlineData(
        5,
        ZlinkStreamErrorCode.ConnectTimeout,
        ZlinkStreamCloseReason.TransportError,
        null
    )]
    [InlineData(
        6,
        ZlinkStreamErrorCode.Disconnected,
        ZlinkStreamCloseReason.TransportError,
        ZlinkStreamCloseReason.TransportError
    )]
    [InlineData(
        7,
        ZlinkStreamErrorCode.Disconnected,
        ZlinkStreamCloseReason.TransportError,
        ZlinkStreamCloseReason.TransportError
    )]
    [InlineData(8, null, null, ZlinkStreamCloseReason.ClientClose)]
    [InlineData(
        9,
        ZlinkStreamErrorCode.ConnectTimeout,
        ZlinkStreamCloseReason.TransportError,
        ZlinkStreamCloseReason.HeartbeatTimeout
    )]
    [InlineData(
        10,
        ZlinkStreamErrorCode.FrameDecodeFailed,
        ZlinkStreamCloseReason.ProtocolError,
        ZlinkStreamCloseReason.ProtocolError
    )]
    [InlineData(
        42,
        ZlinkStreamErrorCode.Disconnected,
        ZlinkStreamCloseReason.TransportError,
        ZlinkStreamCloseReason.TransportError
    )]
    public void QuicReasonMapsToConnectorOutcome(
        int reason,
        ZlinkStreamErrorCode? connectError,
        ZlinkStreamCloseReason? beforeReady,
        ZlinkStreamCloseReason? afterReady
    )
    {
        var nativeReason = (ZlinkQuicDisconnectReason)reason;
        var preConnected = new ZlinkQuicDisconnect(nativeReason, connected: false);
        Assert.Equal((connectError, beforeReady), preConnected.Outcome);
        if (connectError is not null)
            Assert.Same(preConnected, preConnected.ToStreamException().InnerException);
        if (afterReady is not null)
            Assert.Equal(
                afterReady,
                new ZlinkQuicDisconnect(nativeReason, connected: true).Outcome.CloseReason
            );
    }

    [Fact]
    public async Task QuicOpeningTransportDoesNotSendBeforeConnected()
    {
        var native = new FakeUdpClient();
        using var cancellation = new CancellationTokenSource(UdpTestTimeout);
        var opening = UdpStreamConnection.ConnectAsync(native, cancellation.Token).AsTask();
        Assert.Equal(1, native.ConnectCalls);
        Assert.False(opening.IsCompleted);
        Assert.Equal(0, native.SendAttempts);
        native.EnqueueEvent(new(ZlinkUdpEventType.Connected));
        var transport = await opening;
        try
        {
            Assert.Equal(0, native.SendAttempts);
        }
        finally
        {
            await transport.CloseAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task AppAuthenticationRequestIsTheFirstReliableMessageAfterQuicConnected()
    {
        const string authenticationPacketName = "Login";
        var headerCodec = new ZlinkStreamHeaderCodec();
        var native = new FakeUdpClient
        {
            ConnectImmediately = true,
            Reply = frame =>
            {
                var request = headerCodec.Decode(DecodePacket(frame).Header);
                var response = new ZlinkStreamHeader(
                    ZlinkStreamMessageKind.Response,
                    ZlinkStreamCodec.Raw,
                    ZlinkStreamHeaderFlags.HasRequestSeq,
                    request.RequestSeq,
                    string.Empty,
                    ZlinkStreamMetadata.Empty
                );
                return ZlinkStreamFrameCodec.Encode(headerCodec.Encode(response).Span, "ok"u8);
            },
        };
        await using var connector = CreateUdpConnector(
            UdpOptions(new Uri("tls://127.0.0.1:1")),
            native
        );

        await connector.Connect.Async();
        Assert.Equal(1, native.ConnectCalls);
        Assert.Equal(0, native.SendAttempts);

        var appPayload = "app-token"u8.ToArray();
        await connector
            .Request(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, appPayload))
            .PacketName(authenticationPacketName)
            .Timeout(UdpTestTimeout)
            .Async();

        var packet = DecodePacket(Assert.Single(native.Frames));
        var header = headerCodec.Decode(packet.Header);
        Assert.Equal(ZlinkStreamMessageKind.Request, header.Kind);
        Assert.Equal(authenticationPacketName, header.Name);
        Assert.Equal(appPayload, packet.Payload);
    }

    [Fact]
    public async Task ExplicitUdpDenialDoesNotStartSecureFallback()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var native = new FakeUdpClient();
        native.EnqueueEvent(QuicDisconnected((int)ZlinkQuicDisconnectReason.Refused));
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        await using var connector = CreateUdpConnector(
            UdpOptions(new Uri($"tls://127.0.0.1:{port}")),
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

        native.EnqueueEvent(QuicDisconnected((int)ZlinkQuicDisconnectReason.Refused));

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
                if (entry.DisconnectReason == ZlinkQuicDisconnectReason.Refused)
                    tlsConnected.SetResult(tls);
            },
        };
        var connecting = StartUdpFallback(native, _ => new(tlsConnected.Task));

        native.EnqueueEvent(QuicDisconnected((int)ZlinkQuicDisconnectReason.Refused));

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

        native.EnqueueEvent(new(ZlinkUdpEventType.Connected));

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
        beforeDelay.EnqueueEvent(new(ZlinkUdpEventType.Connected));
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

    [Fact]
    public void UdpRejectsSkippingServerCertificateValidation()
    {
        var error = Assert.Throws<ZlinkStreamException>(() =>
            ZlinkStreamConnectorFactory.Create(
                new ZlinkStreamConnectorOptions
                {
                    Endpoint = new Uri("udp://127.0.0.1:12345"),
                    Udp = new ZlinkStreamUdpOptions
                    {
                        FallbackEndpoint = new Uri("tls://127.0.0.1:12345"),
                        CaCertificatePath = "fixture.pem",
                    },
                    SkipServerCertificateValidation = true,
                }
            )
        );

        Assert.Equal(ZlinkStreamErrorCode.ConfigurationError, error.Error.Code);
    }

    [Theory]
    [InlineData("tcp")]
    [InlineData("ws")]
    public void UdpRejectsPlaintextFallback(string scheme)
    {
        var options = UdpOptions(new Uri($"{scheme}://127.0.0.1:12345"));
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
            connectTimeout: TimeSpan.FromMilliseconds(100)
        );
        await using var connector = new ZlinkStreamConnector(
            options,
            cancellation =>
                ZlinkStreamTransportFactory.ConnectAsync(options, cancellation, _ => native)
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
        using var native = CreateNativeQuicClient();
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
    public async Task NativeQuicHandshakeCompletesWithPollingAlone()
    {
        var endpoint = new Uri(Environment.GetEnvironmentVariable("ZLINK_UDP_TEST_ENDPOINT")!);
        using var client = ZlinkUdpNativeClient.Create(
            endpoint,
            Environment.GetEnvironmentVariable("ZLINK_QUIC_TEST_CA_FILE"),
            Environment.GetEnvironmentVariable("ZLINK_QUIC_TEST_SERVER_NAME")
        );
        using var timeout = new CancellationTokenSource(UdpTestTimeout);
        client.Connect();
        while (true)
        {
            using var entry = client.Poll();
            if (entry.Type == ZlinkUdpEventType.Connected)
                return;
            Assert.Equal(ZlinkUdpEventType.None, entry.Type);
            await Task.Delay(2, timeout.Token);
        }
    }

    private static IZlinkUdpClient CreateNativeQuicClient() =>
        ZlinkUdpNativeClient.Create(
            new Uri("udp://127.0.0.1:12345"),
            Environment.GetEnvironmentVariable("ZLINK_QUIC_TEST_CA_FILE")
        );

    [NativeUdpFact]
    public async Task NativeUdpServerEchoesReliableStreamFrame()
    {
        var endpoint = new Uri(Environment.GetEnvironmentVariable("ZLINK_UDP_TEST_ENDPOINT")!);
        await using var connector = ZlinkStreamConnectorFactory.Create(
            UdpOptions(
                new Uri("tls://127.0.0.1:1"),
                endpoint,
                caCertificatePath: Environment.GetEnvironmentVariable("ZLINK_QUIC_TEST_CA_FILE"),
                serverName: Environment.GetEnvironmentVariable("ZLINK_QUIC_TEST_SERVER_NAME")
            )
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
        await using var connector = ZlinkStreamConnectorFactory.Create(
            UdpOptions(
                new Uri("tls://127.0.0.1:1"),
                endpoint,
                caCertificatePath: Environment.GetEnvironmentVariable("ZLINK_QUIC_TEST_CA_FILE"),
                serverName: Environment.GetEnvironmentVariable("ZLINK_QUIC_TEST_SERVER_NAME")
            )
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
            if (Environment.GetEnvironmentVariable("ZLINK_UDP_TEST_ENDPOINT") is null)
                Skip = "Set ZLINK_UDP_TEST_ENDPOINT for the native QUIC server.";
        }
    }

    private static ZlinkStreamConnectorOptions UdpOptions(
        Uri fallback,
        Uri? endpoint = null,
        TimeSpan? connectTimeout = null,
        string? caCertificatePath = "fixture.pem",
        string? serverName = null
    ) =>
        new()
        {
            Endpoint = endpoint ?? new Uri("udp://127.0.0.1:12345"),
            Udp = new ZlinkStreamUdpOptions
            {
                FallbackEndpoint = fallback,
                CaCertificatePath = caCertificatePath,
                ServerName = serverName,
            },
            Heartbeat = DisabledHeartbeat(),
            DispatchMode = ZlinkStreamDispatchMode.Immediate,
            ConnectTimeout = connectTimeout ?? UdpTestTimeout,
            Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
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
                    endpoint =>
                    {
                        Assert.Equal(options.Endpoint, endpoint);
                        return native;
                    },
                    TimeSpan.FromMilliseconds(25)
                )
        );

    private static ZlinkStreamConnector CreateUdpConnectorWithTestSecureFallback(
        ZlinkStreamConnectorOptions options,
        FakeUdpClient native
    )
    {
        var secureOptions = new ZlinkStreamConnectorOptions
        {
            Endpoint = options.Udp!.FallbackEndpoint,
            SkipServerCertificateValidation = true,
        };
        return new ZlinkStreamConnector(
            options,
            token =>
                ZlinkStreamUdpFallback.ConnectAsync(
                    () => native,
                    secureToken =>
                        ZlinkStreamTransportFactory.ConnectAsync(secureOptions, secureToken),
                    TimeSpan.FromMilliseconds(25),
                    token
                )
        );
    }

    private static Task<IZlinkStreamConnection> StartUdpFallback(
        FakeUdpClient native,
        Func<CancellationToken, ValueTask<IZlinkStreamConnection>> connectTls,
        TimeSpan udpFallbackDelay = default,
        CancellationToken cancellationToken = default
    )
    {
        return ZlinkStreamUdpFallback
            .ConnectAsync(() => native, connectTls, udpFallbackDelay, cancellationToken)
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

    private static ZlinkUdpEvent UdpMessage(
        byte[] frame,
        ZlinkUdpPacketInfo? packetInfo = null,
        Action? onRelease = null
    ) =>
        new(
            ZlinkUdpEventType.Message,
            PacketInfo: packetInfo,
            Message: new FakeUdpMessage(frame, onRelease)
        );

    private sealed class FakeUdpMessage(byte[] frame, Action? onRelease) : IZlinkUdpReceivedMessage
    {
        public ReadOnlyMemory<byte> ReadData() => frame;

        public void Dispose() => onRelease?.Invoke();
    }

    private sealed class FakeUdpClient : IZlinkUdpClient
    {
        private readonly object _eventGate = new();
        private readonly Queue<ZlinkUdpEvent> _events = new();
        private bool _closed;
        private readonly System.Threading.Channels.Channel<int> _waits =
            System.Threading.Channels.Channel.CreateUnbounded<int>();
        private bool _sendBudgetReady;
        private bool _waitActive;
        private int _waitCalls;
        private int _pollCalls;
        private int _sendAttempts;
        internal List<byte[]> Frames { get; } = [];
        internal TaskCompletionSource Disposed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource FirstBusySend { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal Action<ZlinkUdpEvent>? OnEventPolled { get; init; }
        internal Func<byte[], byte[]>? Reply { get; init; }
        internal List<byte> UnreliableChannels { get; } = [];
        internal bool ConnectImmediately { get; init; }
        internal bool CloseWakesWait { get; init; } = true;

        internal async Task WaitUntilNativeWaitAsync(int count)
        {
            using var timeout = new CancellationTokenSource(UdpTestTimeout);
            while (await _waits.Reader.ReadAsync(timeout.Token) < count) { }
        }

        internal int BusySends { get; init; }
        internal int SendAttempts => Volatile.Read(ref _sendAttempts);
        internal int WaitCalls => Volatile.Read(ref _waitCalls);
        internal Thread? WaitThread { get; private set; }
        internal int PollCalls => Volatile.Read(ref _pollCalls);
        internal int ConnectCalls { get; private set; }
        internal int Disposals { get; private set; }

        public void Connect()
        {
            ConnectCalls++;
            if (ConnectImmediately)
                EnqueueEvent(new(ZlinkUdpEventType.Connected));
        }

        internal void EnqueueEvent(ZlinkUdpEvent entry)
        {
            lock (_eventGate)
            {
                _events.Enqueue(entry);
                Monitor.Pulse(_eventGate);
            }
        }

        public bool WaitForEvent()
        {
            lock (_eventGate)
            {
                if (_waitActive)
                    throw new IOException("Concurrent native wait.");
                _waitActive = true;
                try
                {
                    WaitThread = Thread.CurrentThread;
                    _waits.Writer.TryWrite(Interlocked.Increment(ref _waitCalls));
                    while (_events.Count == 0 && !_sendBudgetReady && !_closed)
                        Monitor.Wait(_eventGate);
                    _sendBudgetReady = false;
                    return _events.Count != 0;
                }
                finally
                {
                    _waitActive = false;
                }
            }
        }

        internal void RestoreSendBudget()
        {
            lock (_eventGate)
            {
                _sendBudgetReady = true;
                Monitor.Pulse(_eventGate);
            }
        }

        public ZlinkUdpEvent Poll()
        {
            Interlocked.Increment(ref _pollCalls);
            ZlinkUdpEvent entry;
            lock (_eventGate)
            {
                if (!_events.TryDequeue(out entry))
                    return default;
            }

            OnEventPolled?.Invoke(entry);
            return entry;
        }

        public ZlinkUdpReceiveDrops GetReceiveDrops() =>
            new(staleSequence: 3, invalidFrame: 4, oversizedFrame: 5, discardedByLegacyPoll: 6);

        public bool TrySendReliable(ReadOnlyMemory<byte> frame)
        {
            if (Interlocked.Increment(ref _sendAttempts) <= BusySends)
            {
                FirstBusySend.TrySetResult();
                return false;
            }
            var copy = frame.ToArray();
            Frames.Add(copy);
            EnqueueEvent(UdpMessage(Reply?.Invoke(copy) ?? copy));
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
            EnqueueEvent(
                UdpMessage(frame, packetInfo: new ZlinkUdpPacketInfo(channel, 0, bindingGeneration))
            );
        }

        public void Close()
        {
            lock (_eventGate)
            {
                _closed = CloseWakesWait;
                if (_closed)
                    Monitor.Pulse(_eventGate);
            }
        }

        public void Dispose()
        {
            Disposals++;
            Disposed.TrySetResult();
        }
    }
}
