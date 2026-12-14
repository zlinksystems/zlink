using System.Buffers.Binary;
using System.Diagnostics.Metrics;
using System.Text;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Handlers;

namespace Zlink.Framework.UnitTests;

// #6860: Unreliable (kind 6) on TCP, TLS, WS and IPC STREAM connections
// (stream-connector spec §4.2, §4.7, §5.1, §5.6).
public sealed partial class StreamSessionForcedCleanupTests
{
    [Fact]
    public async Task Byte_stream_bound_actor_unreliable_send_carries_channel_and_generation_in_the_header()
    {
        await using var provider = new ServiceCollection().BuildServiceProvider();
        var runtime = CreateRuntime(provider, new ZLinkFrameworkRegistration());
        var udp = new FakeUdpStream { ExpectedKind = ZlinkStreamMessageKind.Unreliable };
        var socket = new TestStreamSocket { Udp = udp };
        await using var handlers = new ZLinkScopedHandlerInstanceOwner(provider);
        var rid = RoutingId.From("tcp-bound-peer");
        var context = CreateSendContext(runtime, handlers, socket, rid, TcpLocalAddr);
        var actorRef = new ActorRef("tcp-bound-actor", 1, "actors", RoutingId.From("actor-owner"));
        var sessionOwnerRid = RoutingId.From("session-owner");
        const ulong generation = ushort.MaxValue + 20UL;
        var bound = new ZLinkSessionActor(context, actorRef.ActorId, rid, "local-binding", slot: 8);
        runtime.BindActorSession(
            actorRef.ActorId,
            sessionOwnerRid,
            rid,
            bound.BindingToken,
            generation,
            actorRef.ObjectGeneration,
            1,
            actorRef.MeshName,
            ownerLeaseGeneration: 1,
            sessionOwnerId: "session-owner",
            sessionOwnerLeaseGeneration: 1
        );
        runtime.BindSessionActor(
            actorRef.ActorId,
            context,
            bound.BindingToken,
            bound,
            generation,
            ZLinkSessionBindingRoute.Create(actorRef, "actors", 1, 1, 1),
            1,
            sessionOwnerRid,
            "session-owner",
            1
        );
        using var frame = Message.From(EncodeJsonFrame(new UdpUpdate(14)));

        var result = await runtime.SendActorBoundSessionIfCurrentAsync(
            actorRef.ActorId,
            bound.BindingToken,
            [frame],
            CancellationToken.None,
            unreliableChannel: 26
        );

        Assert.Equal(ZLinkOneWaySubmitStatus.Submitted, result.Status);
        Assert.Equal((rid, (byte)26, 14, (ushort)1, (ushort?)8), Assert.Single(udp.Submissions));
        Assert.Equal(((byte)26, (ushort)1), Assert.Single(udp.HeaderFields));
        Assert.Empty(socket.SentFrames);
    }

    [Fact]
    public async Task Unreliable_kind_drops_stale_generations_and_reaches_the_send_handler()
    {
        var registration = new ZLinkFrameworkRegistration();
        var observed = new UdpReceiveObservation();
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(observed)
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            runtime.ErrorSink,
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        var node = new ZLinkStreamNodeRuntime(
            "tcp",
            provider,
            socket,
            monitor,
            typeof(UdpReceiveSession),
            runner,
            "tcp"
        );
        var rid = RoutingId.From("tcp-stale-peer");
        var drops = 0;
        using var metrics = new MeterListener();
        metrics.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Name == "zlink.stream.unreliable.dropped")
                listener.EnableMeasurementEvents(instrument);
        };
        metrics.SetMeasurementEventCallback<long>(
            (_, count, tags, _) =>
            {
                foreach (var tag in tags)
                    if (tag.Key == "reason" && Equals(tag.Value, "stale_binding"))
                        Interlocked.Add(ref drops, checked((int)count));
            }
        );
        metrics.Start();

        try
        {
            node.Start();
            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    rid,
                    "tcp://local",
                    "tcp://remote",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            var context = await observed.Connected.Task.WaitAsync(TimeSpan.FromSeconds(5));
            const string actorId = "tcp-actor";
            var actor = new ZLinkSessionActor(context, actorId, rid, "binding", slot: 4);
            runtime.BindSessionActor(
                actorId,
                context,
                actor.BindingToken,
                actor,
                19,
                ZLinkSessionBindingRoute.Create(
                    new ActorRef(actorId, 1, "actors", RoutingId.From("actor-owner")),
                    "actors",
                    1,
                    1,
                    1
                ),
                sessionOwnerNodeGeneration: 1,
                sessionOwnerNodeRid: RoutingId.From("session-owner"),
                sessionOwnerId: "session-owner",
                sessionOwnerLeaseGeneration: 1
            );

            EmitUnreliable(3, 1, "unknown-slot");
            EmitUnreliable(actor.Slot, 19, "stale");
            EmitUnreliable(actor.Slot, 1, "current");
            EmitUnreliable(null, 0, "session");

            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            Assert.Equal(
                (actorId, "current"),
                await observed.Packets.Reader.ReadAsync(deadline.Token)
            );
            Assert.Equal(
                ((string?)null, "session"),
                await observed.Packets.Reader.ReadAsync(deadline.Token)
            );
            Assert.False(observed.Packets.Reader.TryRead(out _));
            Assert.Equal(2, Volatile.Read(ref drops));
            Assert.Equal(0, socket.DisconnectCount);
            Assert.Equal(1, node.SessionCount);

            void EmitUnreliable(ushort? slot, ushort generation, string name)
            {
                // No Core prefix metadata: on a byte-stream connection the header carries it.
                var header = new ZlinkStreamHeader(
                    ZlinkStreamMessageKind.Unreliable,
                    ZlinkStreamCodec.Raw,
                    ZlinkStreamHeaderFlags.None,
                    null,
                    name,
                    ZlinkStreamMetadata.Empty,
                    ActorSlot: slot,
                    Channel: 7,
                    BindingGeneration: generation
                );
                socket.EnqueuePacket(
                    rid,
                    ZLinkStreamProtocolDefaults.EncodeHeader(header).Span,
                    [1]
                );
            }
        }
        finally
        {
            await node.DisposeAsync();
            await runner.StopAsync();
        }
    }

    [Theory]
    [InlineData("udp://127.0.0.1:4000", true)]
    [InlineData("quic://127.0.0.1:4000", true)]
    [InlineData("tcp://127.0.0.1:4000", false)]
    [InlineData("tls://127.0.0.1:4000", false)]
    [InlineData("ws://127.0.0.1:4000", false)]
    [InlineData("wss://127.0.0.1:4000", false)]
    [InlineData("ipc:///tmp/zlink.sock", false)]
    [InlineData("inproc://stream", false)]
    public void Connection_route_is_set_once_from_the_transport_core_reports(
        string localAddr,
        bool datagram
    )
    {
        var expected = datagram ? ZLinkStreamRoute.Datagram : ZLinkStreamRoute.ByteStream;
        var stream = new ZLinkManagedStream(
            new TestStreamSocket(),
            RoutingId.From("route-peer"),
            new ZLinkCodecRegistryBuilder()
        );
        Assert.Null(stream.KnownRoute);

        stream.UpdateAddresses(localAddr, "peer");
        stream.UpdateAddresses(localAddr, "peer");

        Assert.Equal(expected, stream.KnownRoute);
        Assert.Equal(expected, stream.Route);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("local")]
    [InlineData("udp:/127.0.0.1:4000")]
    [InlineData("http://127.0.0.1:4000")]
    public void Connection_report_without_a_known_transport_is_an_error(string? localAddr)
    {
        var stream = new ZLinkManagedStream(
            new TestStreamSocket(),
            RoutingId.From("route-peer"),
            new ZLinkCodecRegistryBuilder()
        );

        Assert.Throws<InvalidOperationException>(() => stream.UpdateAddresses(localAddr, "peer"));

        Assert.Null(stream.KnownRoute);
        Assert.Null(stream.LocalAddr);
        Assert.Throws<InvalidOperationException>(() => stream.Route);
    }

    [Fact]
    public void Connection_report_cannot_change_the_route()
    {
        var stream = new ZLinkManagedStream(
            new TestStreamSocket(),
            RoutingId.From("route-peer"),
            new ZLinkCodecRegistryBuilder()
        );
        stream.UpdateAddresses(TcpLocalAddr, "peer");

        Assert.Throws<InvalidOperationException>(() =>
            stream.UpdateAddresses(UdpLocalAddr, "peer")
        );

        Assert.Equal(ZLinkStreamRoute.ByteStream, stream.Route);
        Assert.Equal(TcpLocalAddr, stream.LocalAddr);
    }

    [Fact]
    public async Task Unreliable_send_before_core_reports_the_connection_throws()
    {
        await using var provider = new ServiceCollection().BuildServiceProvider();
        var runtime = CreateRuntime(provider, new ZLinkFrameworkRegistration());
        var udp = new FakeUdpStream();
        var socket = new TestStreamSocket { Udp = udp };
        await using var handlers = new ZLinkScopedHandlerInstanceOwner(provider);
        var client = CreateSendContext(
            runtime,
            handlers,
            socket,
            RoutingId.From("early-peer")
        ).Client;

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            client.Send(new UdpUpdate(1)).Unreliable(0).Async().AsTask()
        );

        Assert.Equal(0, udp.SubmitCount);
        Assert.Empty(socket.SentFrames);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Unreliable_kind_on_a_udp_connection_is_a_decode_error(bool withCorePrefix)
    {
        var registration = new ZLinkFrameworkRegistration();
        var observed = new UdpReceiveObservation();
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(observed)
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            runtime.ErrorSink,
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        var node = new ZLinkStreamNodeRuntime(
            "udp",
            provider,
            socket,
            monitor,
            typeof(UdpReceiveSession),
            runner,
            "udp"
        );
        var rid = RoutingId.From("udp-kind6-peer");

        try
        {
            node.Start();
            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    rid,
                    UdpLocalAddr,
                    "udp://127.0.0.1:5000",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            await observed.Connected.Task.WaitAsync(TimeSpan.FromSeconds(5));

            // With the prefix it came on the unreliable lane; without it, on the reliable lane.
            var header = new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Unreliable,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.None,
                null,
                "kind6",
                ZlinkStreamMetadata.Empty,
                Channel: 7
            );
            socket.EnqueuePacket(
                rid,
                ZLinkStreamProtocolDefaults.EncodeHeader(header).Span,
                [1],
                withCorePrefix ? new ZLinkStreamUnreliableMetadata(7, 0) : null
            );

            await socket.DisconnectStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(observed.Packets.Reader.TryRead(out _));
        }
        finally
        {
            await node.DisposeAsync();
            await runner.StopAsync();
        }
    }

    [Fact]
    [Trait("native", "true")]
    public async Task Connector_unreliable_bound_is_the_core_value()
    {
        // The managed connector keeps Core's 890-byte check itself on TCP, TLS and WS
        // (stream-connector spec §5.1); this pins its constant to the value Core reports.
        await using var native = Systems.Zlink.Zlink.CreateContext();
        using var socket = native.CreateStreamSocket();

        Assert.Equal(
            checked((int)socket.Options.UdpMaxUnreliableBody),
            ZlinkStreamOneWaySubmitQueue.MaxUnreliableBody
        );
    }

    [Fact]
    [Trait("native", "true")]
    public async Task Tcp_connector_unreliable_arrives_at_native_stream_as_the_unreliable_kind()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var cancellation = deadline.Token;
        await using var native = Systems.Zlink.Zlink.CreateContext();
        using var server = native.CreateStreamSocket();
        server.Options.ReceiveMode = StreamReceiveMode.Packet;
        server.Bind("tcp://127.0.0.1:0");
        var endpoint = new Uri(server.Options.LastEndpoint);
        await using var connector = ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = endpoint,
                DispatchMode = ZlinkStreamDispatchMode.Immediate,
                Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
                Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
            }
        );
        var received = Channel.CreateUnbounded<byte>();
        using var handler = connector.On(
            "tick",
            (message, _) =>
            {
                received.Writer.TryWrite(message.Payload.Payload.Span[0]);
                return ValueTask.CompletedTask;
            }
        );
        await connector.Connect.Async(cancellation);

        await connector
            .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, new byte[] { 7 }))
            .PacketName("tick")
            .Unreliable(9)
            .Async(cancellation);

        var (rid, header, body) = await ReceiveApplicationPacketAsync(server, cancellation);
        var decoded = ZLinkStreamProtocolDefaults.DecodeHeader(header);
        Assert.Equal(ZlinkStreamMessageKind.Unreliable, decoded.Kind);
        Assert.Equal((byte)9, decoded.Channel);
        Assert.Equal((ushort)0, decoded.BindingGeneration);
        Assert.Equal("tick", decoded.Name);
        Assert.Equal(new byte[] { 7 }, body);

        // Server to connector: a packet for an unknown actor slot is dropped and counted, the
        // connection stays open and the next packet on another channel arrives.
        Assert.True(SendUnreliable(server, rid, channel: 4, slot: 3, generation: 1, value: 1));
        Assert.True(SendUnreliable(server, rid, channel: 5, slot: null, generation: 0, value: 2));
        Assert.Equal((byte)2, await received.Reader.ReadAsync(cancellation));
        Assert.False(received.Reader.TryRead(out _));
        Assert.Equal(
            1,
            Assert
                .IsType<ZlinkStreamConnector>(connector)
                .GetUnreliableDropCounts()
                .UnknownActorSlot
        );
        Assert.Equal(ZlinkStreamConnectionState.Connected, connector.State);

        // 890 bytes of header plus payload is the bound on every path (Core checks it).
        var tooLarge = Assert.Throws<ZlinkSubmitException>(() =>
            server.TrySendUnreliable(rid, 6, 0, 1, new byte[891])
        );
        Assert.True(tooLarge.IsMessageTooLarge);
    }

    [Fact]
    [Trait("native", "true")]
    public async Task Tcp_native_round_trip_carries_unreliable_both_ways_and_bounds_its_size()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var cancellation = deadline.Token;
        var registration = new ZLinkFrameworkRegistration();
        var observed = new UdpReceiveObservation();
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(observed)
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration, new ZLinkDotNetBackendAdapterFactory());

        await using var native = Systems.Zlink.Zlink.CreateContext();
        var socket = native.CreateStreamSocket();
        var backend = new ZLinkBackendStreamSocketWrapper(
            socket,
            null!,
            new ZLinkMeshCompletionTable(),
            ownsNode: false
        );
        var runner = new ZLinkRuntimeTaskRunner(
            runtime.ErrorSink,
            cancellation,
            runtime.ExecutionOwner
        );
        var node = new ZLinkStreamNodeRuntime(
            "native-tcp",
            provider,
            backend,
            new ZLinkBackendSocketMonitorWrapper(socket.MonitorOpen()),
            typeof(UdpReceiveSession),
            runner,
            "tcp",
            actorDispatchEnabled: true
        );

        try
        {
            await runtime.StartAsync(cancellation);
            backend.Bind("tcp://127.0.0.1:0");
            var endpoint = new Uri(backend.GetLastEndpoint());
            node.Start();
            await using var connector = ZlinkStreamConnectorFactory.Create(
                new ZlinkStreamConnectorOptions
                {
                    Endpoint = endpoint,
                    DispatchMode = ZlinkStreamDispatchMode.Immediate,
                    Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
                    Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                }
            );

            await connector.Connect.Async(cancellation);
            var session = await observed.Connected.Task.WaitAsync(cancellation);

            var oversize = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                session
                    .Client.Send(new string('x', 890))
                    .Unreliable(12)
                    .Async()
                    .AsTask()
                    .WaitAsync(cancellation)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, oversize.Kind);
            Assert.True(
                Assert.IsType<ZlinkSubmitException>(oversize.InnerException).IsMessageTooLarge
            );

            await session
                .Client.Send(new UdpUpdate(3))
                .Unreliable(2)
                .Async()
                .AsTask()
                .WaitAsync(cancellation);
            var sessionPacket = await connector.WaitFor(nameof(UdpUpdate)).Async(cancellation);
            Assert.Equal(new UdpUpdate(3), DecodeUdpUpdate(sessionPacket.Payload.Payload.Span));
            Assert.Null(sessionPacket.ActorId);

            var actor = new ActorRef(
                "tcp-native-actor",
                1,
                "actors",
                RoutingId.From("actor-owner")
            );
            var bound = Assert.IsType<ZLinkSessionActor>(
                await SessionActorCoordinatorTests.BindWithDescriptorFixtureAsync(
                    session,
                    actor,
                    cancellation
                )
            );
            await session.Client.Send(new UdpUpdate(1)).Async().AsTask().WaitAsync(cancellation);
            Assert.Equal(
                new UdpUpdate(1),
                DecodeUdpUpdate(
                    (await connector.WaitFor(nameof(UdpUpdate)).Async(cancellation))
                        .Payload
                        .Payload
                        .Span
                )
            );
            var connectorActor = Assert.IsType<ZlinkStreamActor>(connector.Actor(actor.ActorId));
            Assert.Equal((ushort)1, connectorActor.BindingGeneration);

            await connectorActor
                .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, new byte[] { 7 }))
                .PacketName("tcp-native-unreliable")
                .Unreliable(7)
                .Async(cancellation);
            Assert.Equal(
                (actor.ActorId, "tcp-native-unreliable"),
                await observed.Packets.Reader.ReadAsync(cancellation)
            );
            await connector
                .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, new byte[] { 8 }))
                .PacketName("tcp-native-session-unreliable")
                .Unreliable(8)
                .Async(cancellation);
            Assert.Equal(
                ((string?)null, "tcp-native-session-unreliable"),
                await observed.Packets.Reader.ReadAsync(cancellation)
            );
            Assert.False(observed.Packets.Reader.TryRead(out _));

            Assert.True(runtime.TryGetActorState(actor.ActorId, out var boundActorState));
            var boundSession = new ZLinkBoundSessionService(runtime).Create(boundActorState);
            await boundSession
                .Send(new UdpUpdate(14))
                .Unreliable(26)
                .Async()
                .AsTask()
                .WaitAsync(cancellation);
            var reply = await connector.WaitFor(nameof(UdpUpdate)).Async(cancellation);
            Assert.Equal(actor.ActorId, reply.ActorId);
            Assert.Equal(new UdpUpdate(14), DecodeUdpUpdate(reply.Payload.Payload.Span));
            Assert.Equal(
                default,
                Assert.IsType<ZlinkStreamConnector>(connector).GetUnreliableDropCounts()
            );

            var connectorOversize = await Assert.ThrowsAsync<ZlinkStreamException>(async () =>
                await connector
                    .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, new byte[890]))
                    .PacketName("tcp-native-session-unreliable")
                    .Unreliable(8)
                    .Async(cancellation)
            );
            Assert.Equal(ZlinkStreamErrorCode.ValidationFailed, connectorOversize.Error.Code);
            Assert.Equal(ZlinkStreamConnectionState.Connected, connector.State);
            runtime.UnbindSessionActor(actor.ActorId, session, bound.BindingToken);
        }
        finally
        {
            await node.DisposeAsync();
            await runner.StopAsync();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private static async Task<(
        RoutingId Rid,
        byte[] Header,
        byte[] Body
    )> ReceiveApplicationPacketAsync(IStreamSocket server, CancellationToken cancellationToken)
    {
        using var packet = StreamPacket.Create();
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (
                server.RecvPacket(packet, RecvFlags.DontWait)
                && packet.Header is { } header
                && header.Size > 0
            )
                return (packet.RoutingId!.Value, header.ToArray(), packet.Body!.ToArray());
            await Task.Delay(5, cancellationToken);
        }
    }

    private static bool SendUnreliable(
        IStreamSocket server,
        RoutingId rid,
        byte channel,
        ushort? slot,
        ushort generation,
        byte value
    )
    {
        var header = new List<byte>
        {
            0xF2,
            (byte)ZlinkStreamMessageKind.Unreliable,
            (byte)ZlinkStreamCodec.Raw,
            (byte)(slot is null ? 0 : 0x20),
            channel,
            (byte)(generation >> 8),
            (byte)generation,
        };
        var name = Encoding.UTF8.GetBytes("tick");
        header.Add((byte)name.Length);
        header.AddRange(name);
        if (slot is { } actorSlot)
        {
            var slotBytes = new byte[2];
            BinaryPrimitives.WriteUInt16BigEndian(slotBytes, actorSlot);
            header.AddRange(slotBytes);
        }
        var body = new byte[header.Count + 1];
        header.CopyTo(body);
        body[^1] = value;
        return server.TrySendUnreliable(
            rid,
            channel,
            generation,
            checked((ushort)header.Count),
            body
        );
    }
}
