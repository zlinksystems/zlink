using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Net;
using System.Net.Sockets;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Configuration.Builders;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Handlers;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests;

public sealed partial class StreamSessionForcedCleanupTests
{
    [Fact]
    public async Task Udp_unreliable_send_passes_each_channel_and_payload_to_the_backend()
    {
        await using var provider = new ServiceCollection().BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration();
        var runtime = CreateRuntime(provider, registration);
        var udp = new FakeUdpStream();
        var socket = new TestStreamSocket { Udp = udp };
        var routingId = RoutingId.From("udp-peer");
        await using var handlers = new ZLinkScopedHandlerInstanceOwner(provider);
        var client = CreateSendContext(runtime, handlers, socket, routingId, UdpLocalAddr).Client;

        var first = client.Send(new UdpUpdate(1)).Unreliable(0);
        await first.Async();
        await client.Send(new UdpUpdate(2)).Unreliable(255).Async();
        await client.Send(new UdpUpdate(3)).Unreliable(0).Async();

        Assert.Equal(
            [
                (routingId, (byte)0, 1, (ushort)0, (ushort?)null),
                (routingId, (byte)255, 2, (ushort)0, (ushort?)null),
                (routingId, (byte)0, 3, (ushort)0, (ushort?)null),
            ],
            udp.Submissions
        );
        Assert.Empty(socket.SentFrames);
    }

    [Theory]
    [InlineData(
        ZlinkSubmitException.ErrorCode.InvalidArgument,
        ZLinkFrameworkErrorKind.InvalidOperation
    )]
    [InlineData(ZlinkSubmitException.ErrorCode.NotConnected, ZLinkFrameworkErrorKind.Unavailable)]
    public async Task Udp_unreliable_send_maps_backend_submit_failure(
        ZlinkSubmitException.ErrorCode result,
        ZLinkFrameworkErrorKind kind
    )
    {
        await using var provider = new ServiceCollection().BuildServiceProvider();
        var runtime = CreateRuntime(provider, new ZLinkFrameworkRegistration());
        var failure = new ZlinkSubmitException(result);
        var udp = new FakeUdpStream { SubmitFailure = failure };
        var socket = new TestStreamSocket { Udp = udp };
        await using var handlers = new ZLinkScopedHandlerInstanceOwner(provider);
        var client = CreateSendContext(
            runtime,
            handlers,
            socket,
            RoutingId.From("udp-peer"),
            UdpLocalAddr
        ).Client;

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            client.Send(new UdpUpdate(4)).Unreliable(12).Async().AsTask()
        );
        Assert.Equal(kind, error.Kind);
        Assert.Same(failure, error.InnerException);
        Assert.Equal(1, udp.SubmitCount);
        Assert.Empty(udp.Submissions);
        Assert.Empty(socket.SentFrames);
    }

    [Fact]
    public async Task Unreliable_send_does_not_fall_back_when_backend_reports_not_supported()
    {
        // #6860: Core accepts unreliable sends on every STREAM route, so the old
        // "ENOTSUP -> reliable Send" lowering is gone and the failure reaches the caller.
        await using var provider = new ServiceCollection().BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration();
        var runtime = CreateRuntime(provider, registration);
        var udp = new FakeUdpStream { Supported = false };
        var socket = new TestStreamSocket { Udp = udp };
        await using var handlers = new ZLinkScopedHandlerInstanceOwner(provider);
        var client = CreateSendContext(
            runtime,
            handlers,
            socket,
            RoutingId.From("reliable-peer"),
            TcpLocalAddr
        ).Client;

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            client.Send(new UdpUpdate(9)).Unreliable(3).Async().AsTask()
        );

        var submit = Assert.IsType<ZlinkSubmitException>(error.InnerException);
        Assert.Equal(ZlinkSubmitException.ErrorCode.NotSupported, submit.Result);
        Assert.Equal(1, udp.SubmitCount);
        Assert.Empty(socket.SentFrames);
    }

    [Theory]
    [InlineData(TcpLocalAddr)]
    [InlineData("ipc:///tmp/zlink.sock")]
    public async Task Byte_stream_unreliable_send_uses_the_unreliable_kind_with_its_channel(
        string localAddr
    )
    {
        await using var provider = new ServiceCollection().BuildServiceProvider();
        var runtime = CreateRuntime(provider, new ZLinkFrameworkRegistration());
        var udp = new FakeUdpStream { ExpectedKind = ZlinkStreamMessageKind.Unreliable };
        var socket = new TestStreamSocket { Udp = udp };
        var routingId = RoutingId.From("tcp-peer");
        await using var handlers = new ZLinkScopedHandlerInstanceOwner(provider);
        var client = CreateSendContext(runtime, handlers, socket, routingId, localAddr).Client;

        await client.Send(new UdpUpdate(1)).Unreliable(0).Async();
        await client.Send(new UdpUpdate(2)).Unreliable(255).Async();

        Assert.Equal(
            [
                (routingId, (byte)0, 1, (ushort)0, (ushort?)null),
                (routingId, (byte)255, 2, (ushort)0, (ushort?)null),
            ],
            udp.Submissions
        );
        Assert.Equal([((byte)0, (ushort)0), ((byte)255, (ushort)0)], udp.HeaderFields);
        Assert.Empty(socket.SentFrames);
    }

    [Fact]
    public async Task Byte_stream_unreliable_send_rejects_compression_before_core()
    {
        await using var provider = new ServiceCollection().BuildServiceProvider();
        var runtime = CreateRuntime(provider, new ZLinkFrameworkRegistration());
        var udp = new FakeUdpStream { ExpectedKind = ZlinkStreamMessageKind.Unreliable };
        var socket = new TestStreamSocket { Udp = udp };
        await using var handlers = new ZLinkScopedHandlerInstanceOwner(provider);
        var client = CreateSendContext(
            runtime,
            handlers,
            socket,
            RoutingId.From("tcp-peer"),
            TcpLocalAddr
        ).Client;

        var error = await Assert.ThrowsAsync<ArgumentException>(() =>
            client.Send(new UdpUpdate(5)).Compress().Unreliable(1).Async().AsTask()
        );

        Assert.Equal("unreliableChannel", error.ParamName);
        Assert.Equal(0, udp.SubmitCount);
        Assert.Empty(socket.SentFrames);
    }

    [Theory]
    [InlineData(UdpLocalAddr)]
    [InlineData(TcpLocalAddr)]
    public async Task Session_unreliable_compressed_send_is_an_argument_error_on_every_route(
        string localAddr
    )
    {
        await using var provider = new ServiceCollection().BuildServiceProvider();
        var runtime = CreateRuntime(provider, new ZLinkFrameworkRegistration());
        var udp = new FakeUdpStream
        {
            ExpectedKind =
                localAddr == TcpLocalAddr
                    ? ZlinkStreamMessageKind.Unreliable
                    : ZlinkStreamMessageKind.Send,
        };
        var socket = new TestStreamSocket { Udp = udp };
        await using var handlers = new ZLinkScopedHandlerInstanceOwner(provider);
        var client = CreateSendContext(
            runtime,
            handlers,
            socket,
            RoutingId.From("compressed-unreliable"),
            localAddr
        ).Client;

        var error = await Assert.ThrowsAsync<ArgumentException>(() =>
            client.Send(new UdpUpdate(6)).Unreliable(1).Compress().Async().AsTask()
        );

        Assert.Equal("unreliableChannel", error.ParamName);
        Assert.Equal(0, udp.SubmitCount);
        Assert.Empty(udp.Submissions);
        Assert.Empty(socket.SentFrames);
    }

    [Fact]
    public async Task Actor_controls_are_submitted_before_bound_completion()
    {
        await using var provider = new ServiceCollection().BuildServiceProvider();
        var runtime = CreateRuntime(provider, new ZLinkFrameworkRegistration());
        var socket = new TestStreamSocket { BlockSendAsync = true };
        await using var handlers = new ZLinkScopedHandlerInstanceOwner(provider);
        var context = CreateSendContext(
            runtime,
            handlers,
            socket,
            RoutingId.From("actor-controls")
        );
        var actor = new ActorRef("actor-controls", 1, "actors", RoutingId.From("actor-owner"));
        var generationSubmitted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        socket.FrameSent = (_, frame) =>
        {
            if (DecodeStreamHeader(frame).Name == "$zlink.actor.generation")
                generationSubmitted.TrySetResult();
        };

        var binding = SessionActorCoordinatorTests
            .BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None)
            .AsTask();
        try
        {
            await generationSubmitted.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.False(binding.IsCompleted);
            Assert.Equal(
                ["$zlink.actor.bound", "$zlink.actor.generation"],
                socket.SentFrames.Select(frame => DecodeStreamHeader(frame).Name)
            );
        }
        finally
        {
            socket.AllowSendAsync.TrySetResult();
            await binding;
        }
    }

    [Theory]
    [InlineData("$zlink.actor.bound", false)]
    [InlineData("$zlink.actor.generation", false)]
    [InlineData("$zlink.actor.generation", true)]
    public async Task Failed_actor_announcement_retires_the_slot(
        string failedControl,
        bool cleanupFails
    )
    {
        await using var provider = new ServiceCollection().BuildServiceProvider();
        var runtime = CreateRuntime(provider, new ZLinkFrameworkRegistration());
        var socket = new TestStreamSocket();
        await using var handlers = new ZLinkScopedHandlerInstanceOwner(provider);
        var context = CreateSendContext(runtime, handlers, socket, RoutingId.From("actor-cleanup"));
        var actor = new ActorRef("actor-cleanup", 1, "actors", RoutingId.From("actor-owner"));
        var announcementError = new InvalidOperationException("Announcement failed.");
        var cleanupError = new InvalidOperationException("Cleanup failed.");
        socket.FrameSent = (_, frame) =>
        {
            var name = DecodeStreamHeader(frame).Name;
            if (name == failedControl)
                throw announcementError;
            if (cleanupFails && name == "$zlink.actor.unbound")
                throw cleanupError;
        };

        var failure = await Record.ExceptionAsync(() =>
            SessionActorCoordinatorTests
                .BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None)
                .AsTask()
        );

        Assert.Empty(runtime.SnapshotSessionActors(context));
        Assert.Equal(
            ["$zlink.actor.bound", "$zlink.actor.generation", "$zlink.actor.unbound"],
            socket.SentFrames.Select(frame => DecodeStreamHeader(frame).Name)
        );
        if (cleanupFails)
            Assert.Equal(
                [announcementError, cleanupError],
                Assert.IsType<AggregateException>(failure).InnerExceptions
            );
        else
            Assert.Same(announcementError, failure);
    }

    [Fact]
    public void Stream_bind_stores_the_normalized_endpoint()
    {
        var node = new ZLinkStreamNodeRegistration { StreamNodeName = "udp" };
        new ZLinkStreamNodeBuilder(node).Bind(" UDP://LOCALHOST:04000/ ");
        Assert.Equal("udp://localhost:4000", node.BindEndpoint);
        Assert.True(node.BindsUdp);
    }

    [Theory]
    [InlineData("tls://127.0.0.1:4001")]
    [InlineData("wss://127.0.0.1:4001/game")]
    public void Udp_configures_existing_token_options_before_bind(string fallback)
    {
        var registration = UdpRegistration(fallback, out var tokens);
        ZLinkFrameworkRegistrationValidator.Validate(registration);
        var udp = new FakeUdpStream();
        var socket = new TestStreamSocket { Udp = udp };

        var bound = ZLinkStreamRuntimeManager.BindEndpoints(
            socket,
            registration.StreamNodes["udp"],
            registration.NetworkOptions
        );

        Assert.Same(tokens, udp.Tokens);
        Assert.Equal("udp://127.0.0.1:4000", bound);
        Assert.Equal(["configure", bound, fallback], udp.BindOperations);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("tcp://127.0.0.1:4001")]
    [InlineData("ws://127.0.0.1:4001")]
    [InlineData("tls:///4001")]
    [InlineData("tls://127.0.0.1")]
    [InlineData("wss://127.0.0.1:0")]
    public void Udp_rejects_missing_or_insecure_fallback(string? fallback)
    {
        var registration = UdpRegistration(fallback, out _);
        var failure = Assert.Throws<ZLinkConfigurationException>(() =>
            ZLinkFrameworkRegistrationValidator.Validate(registration)
        );
        Assert.Contains("TLS or WSS", failure.Message);
    }

    [Theory]
    [InlineData("udp://127.0.0.1")]
    [InlineData("udp://127.0.0.1:-1")]
    [InlineData("udp://127.0.0.1:65536")]
    [InlineData("udp://:4000")]
    public void Udp_rejects_invalid_bind_host_or_port(string endpoint)
    {
        var registration = UdpRegistration("tls://127.0.0.1:4001", out _);
        var builder = new ZLinkStreamNodeBuilder(registration.StreamNodes["udp"]);
        var failure = Assert.Throws<ZLinkConfigurationException>(() => builder.Bind(endpoint));
        Assert.Contains("requires a UDP host and port", failure.Message);
    }

    [Fact]
    public void Udp_accepts_bind_port_zero()
    {
        var registration = UdpRegistration("tls://127.0.0.1:4001", out _);
        new ZLinkStreamNodeBuilder(registration.StreamNodes["udp"]).Bind("udp://127.0.0.1:0");
        ZLinkFrameworkRegistrationValidator.Validate(registration);
    }

    [Fact]
    public void Stream_fallback_requires_udp_bind()
    {
        var registration = UdpRegistration("tls://127.0.0.1:4001", out _);
        new ZLinkStreamNodeBuilder(registration.StreamNodes["udp"]).Bind("tcp://127.0.0.1:4000");
        var failure = Assert.Throws<ZLinkConfigurationException>(() =>
            ZLinkFrameworkRegistrationValidator.Validate(registration)
        );
        Assert.Contains("requires a UDP bind endpoint to configure fallback", failure.Message);
    }

    [Fact]
    public void Udp_requires_enabled_connect_token_verification()
    {
        var registration = UdpRegistration("tls://127.0.0.1:4001", out var tokens);
        registration.StreamNodes["udp"].ConnectTokenVerification = tokens with { Enabled = false };
        var failure = Assert.Throws<ZLinkConfigurationException>(() =>
            ZLinkFrameworkRegistrationValidator.Validate(registration)
        );
        Assert.Contains("requires connect token verification", failure.Message);
    }

    [Fact]
    public async Task Udp_local_bound_send_passes_the_owner_slot_and_binding_generation()
    {
        await using var provider = new ServiceCollection().BuildServiceProvider();
        var runtime = CreateRuntime(provider, new ZLinkFrameworkRegistration());
        var udp = new FakeUdpStream();
        var socket = new TestStreamSocket { Udp = udp };
        await using var handlers = new ZLinkScopedHandlerInstanceOwner(provider);
        var rid = RoutingId.From("udp-bound-peer");
        var context = CreateSendContext(runtime, handlers, socket, rid, UdpLocalAddr);
        var actorRef = new ActorRef("udp-bound-actor", 1, "actors", RoutingId.From("actor-owner"));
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
        var packet = Assert.Single(udp.Submissions);
        Assert.Equal((rid, (byte)26, 14, (ushort)1, (ushort?)8), packet);
        Assert.Empty(socket.SentFrames);
    }

    [Fact]
    public async Task Udp_drops_wrong_binding_generation_and_keeps_session_open()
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
        var rid = RoutingId.From("udp-stale-peer");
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
                    "udp://local",
                    "remote",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            var context = await observed.Connected.Task.WaitAsync(TimeSpan.FromSeconds(5));
            const string actorId = "udp-actor";
            const ulong bindingGeneration = 19;
            var actor = new ZLinkSessionActor(context, actorId, rid, "binding", slot: 4);
            var route = ZLinkSessionBindingRoute.Create(
                new ActorRef(actorId, 1, "actors", RoutingId.From("actor-owner")),
                "actors",
                1,
                1,
                1
            );
            runtime.BindSessionActor(
                actorId,
                context,
                actor.BindingToken,
                actor,
                bindingGeneration,
                route,
                sessionOwnerNodeGeneration: 1,
                sessionOwnerNodeRid: RoutingId.From("session-owner"),
                sessionOwnerId: "session-owner",
                sessionOwnerLeaseGeneration: 1
            );
            EmitUnreliable(3, 1);
            EmitUnreliable(actor.Slot, 19);
            EmitUnreliable(actor.Slot, 1);

            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            Assert.Equal(
                (actorId, "UdpUpdate1"),
                await observed.Packets.Reader.ReadAsync(deadline.Token)
            );
            Assert.False(observed.Packets.Reader.TryRead(out _));
            Assert.Equal(2, Volatile.Read(ref drops));
            Assert.Equal(0, socket.DisconnectCount);
            Assert.Equal(1, node.SessionCount);

            void EmitUnreliable(ushort slot, ushort generation)
            {
                var header = new ZlinkStreamHeader(
                    ZlinkStreamMessageKind.Send,
                    ZlinkStreamCodec.Raw,
                    ZlinkStreamHeaderFlags.HasActorSlot,
                    null,
                    $"UdpUpdate{generation}",
                    ZlinkStreamMetadata.Empty,
                    ActorSlot: slot
                );
                socket.EnqueuePacket(
                    rid,
                    ZLinkStreamProtocolDefaults.EncodeHeader(header).Span,
                    [1],
                    new ZLinkStreamUnreliableMetadata(7, generation)
                );
            }
        }
        finally
        {
            await node.DisposeAsync();
            await runner.StopAsync();
        }
    }

    [Fact]
    public async Task Session_actor_slot_dispatch_does_not_wait_for_binding_table()
    {
        await using var provider = new ServiceCollection().BuildServiceProvider();
        var runtime = CreateRuntime(provider, new ZLinkFrameworkRegistration());
        await using var handlers = new ZLinkScopedHandlerInstanceOwner(provider);
        var rid = RoutingId.From("slot-peer");
        var context = CreateSendContext(runtime, handlers, new TestStreamSocket(), rid);
        var owner = RoutingId.From("session-owner");
        var actor = new ZLinkSessionActor(context, "slot-actor", rid, "binding", slot: 4);
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.HasActorSlot,
            null,
            "Update",
            ZlinkStreamMetadata.Empty,
            ActorSlot: actor.Slot
        );
        Bind(actor);
        var publishing = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pendingBind = Task.Run(() =>
            Bind(
                new ZLinkSessionActor(context, "other-actor", rid, "other-binding", slot: 5),
                _ =>
                {
                    publishing.SetResult();
                    release.Task.GetAwaiter().GetResult();
                }
            )
        );
        Task? dispatch = null;
        Task? completed = null;
        try
        {
            await publishing.Task.WaitAsync(TimeSpan.FromSeconds(5));
            dispatch = Task.Run(() =>
            {
                Assert.Same(
                    actor,
                    context
                        .EnterDispatch(header, unreliable: new ZLinkStreamUnreliableMetadata(7, 1))
                        ?.Actor
                );
                context.ExitDispatch();
                Assert.Same(actor, context.EnterDispatch(header)?.Actor);
                context.ExitDispatch();
            });
            completed = await Task.WhenAny(dispatch, Task.Delay(TimeSpan.FromSeconds(2)));
        }
        finally
        {
            release.SetResult();
            await pendingBind;
        }
        Assert.Same(dispatch, completed);
        await dispatch!;

        void Bind(
            ZLinkSessionActor binding,
            Action<IReadOnlyList<ZLinkSessionBindingEntry>>? prepare = null
        ) =>
            runtime.BindSessionActor(
                binding.ActorId,
                context,
                binding.BindingToken,
                binding,
                19,
                ZLinkSessionBindingRoute.Create(
                    new ActorRef(binding.ActorId, 1, "actors", owner),
                    "actors",
                    1,
                    1,
                    1
                ),
                1,
                owner,
                "session-owner",
                1,
                prepare
            );
    }

    [NativeUdpRoundTripFact]
    [Trait("native", "true")]
    [Trait("native-udp", "true")]
    public async Task Udp_native_round_trip_carries_the_bound_actor_generation()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var cancellation = deadline.Token;
        var registration = new ZLinkFrameworkRegistration();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var observed = new UdpReceiveObservation();
        using var flowLog = new StreamFlowLoggerFactory();
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(observed)
            .AddSingleton<ILoggerFactory>(flowLog)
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
            "native-udp",
            provider,
            backend,
            new ZLinkBackendSocketMonitorWrapper(socket.MonitorOpen()),
            typeof(UdpReceiveSession),
            runner,
            "udp",
            actorDispatchEnabled: true
        );

        try
        {
            await runtime.StartAsync(cancellation);
            const ulong protocolId = 42;
            const ulong clientId = 7;
            var key = new byte[32];
            int port;
            using (var probe = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0)))
                port = ((IPEndPoint)probe.Client.LocalEndPoint!).Port;
            var bindAddress = $"udp://0.0.0.0:{port}";
            var spotAddress = new IPEndPoint(IPAddress.Loopback, port).ToString();
            using (var unconfigured = native.CreateStreamSocket())
            {
                unconfigured.Options.ReceiveMode = StreamReceiveMode.Packet;
                unconfigured.Options.ConfigureUdp(key, [], protocolId);
                var error = Assert.Throws<ZlinkBindException>(() => unconfigured.Bind(bindAddress));
                Assert.Equal(ZlinkBindException.ErrorCode.InvalidArgument, error.Result);
            }

            backend.ConfigureUdp(
                new ZLinkConnectTokenVerificationOptions(true, key, null, protocolId, spotAddress)
            );
            backend.Bind(bindAddress);
            var endpoint = new Uri($"udp://{spotAddress}");
            node.Start();
            var token = ZLinkUdpConnectTokenIssuer.Issue(
                new ZLinkUdpConnectTokenKeys(key),
                protocolId,
                clientId,
                endpoint.Authority,
                [],
                10
            );
            await using var connector = ZlinkStreamConnectorFactory.Create(
                new ZlinkStreamConnectorOptions
                {
                    Endpoint = endpoint,
                    DispatchMode = ZlinkStreamDispatchMode.Immediate,
                    Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
                    Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                    Udp = new ZlinkStreamUdpOptions
                    {
                        ProtocolId = protocolId,
                        ClientId = clientId,
                        FallbackEndpoint = new Uri("tls://127.0.0.1:1"),
                        ConnectTokenProvider = _ =>
                            ValueTask.FromResult<ReadOnlyMemory<byte>>(token),
                    },
                }
            );

            await connector.Connect.Async(cancellation);
            var session = await observed.Connected.Task.WaitAsync(cancellation);
            var udpMaxUnreliableBody = checked((int)socket.Options.UdpMaxUnreliableBody);
            var oversize = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                session
                    .Client.Send(new string('x', udpMaxUnreliableBody))
                    .Unreliable(12)
                    .Async()
                    .AsTask()
                    .WaitAsync(cancellation)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, oversize.Kind);
            var submitFailure = Assert.IsType<ZlinkSubmitException>(oversize.InnerException);
            Assert.True(submitFailure.IsMessageTooLarge);

            var actor = new ActorRef(
                "udp-native-actor",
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
            var reliable = await connector.WaitFor(nameof(UdpUpdate)).Async(cancellation);
            Assert.Equal(new UdpUpdate(1), DecodeUdpUpdate(reliable.Payload.Payload.Span));
            var connectorActor = Assert.IsType<ZlinkStreamActor>(connector.Actor(actor.ActorId));
            Assert.Equal((ushort)1, connectorActor.BindingGeneration);

            await connectorActor
                .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, new byte[] { 1 }))
                .PacketName("udp-native-reliable")
                .Async(cancellation);
            Assert.Equal(
                (actor.ActorId, "udp-native-reliable"),
                await observed.Packets.Reader.ReadAsync(cancellation)
            );

            await connectorActor
                .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, new byte[] { 7 }))
                .PacketName("udp-native-unreliable")
                .Unreliable(7)
                .Async(cancellation);
            Assert.Equal(
                (actor.ActorId, "udp-native-unreliable"),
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

            var unbound = new TaskCompletionSource<string>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var unboundRegistration = connector.OnActorUnbound(
                (removed, _) =>
                {
                    unbound.TrySetResult(removed.ActorId);
                    return ValueTask.CompletedTask;
                }
            );
            runtime.UnbindSessionActor(actor.ActorId, session, bound.BindingToken);
            Assert.Equal(actor.ActorId, await unbound.Task.WaitAsync(cancellation));
        }
        finally
        {
            await node.DisposeAsync();
            await runner.StopAsync();
            await runtime.StopAsync(CancellationToken.None);
            if (
                Environment.GetEnvironmentVariable("ZLINK_TEST_FLOW_DIRECTORY") is
                { } traceDirectory
            )
            {
                await File.WriteAllLinesAsync(
                    Path.Combine(
                        traceDirectory,
                        nameof(Udp_native_round_trip_carries_the_bound_actor_generation) + ".flow"
                    ),
                    flowLog.Messages
                );
            }
        }
    }

    public sealed class NativeUdpRoundTripFactAttribute : FactAttribute
    {
        public NativeUdpRoundTripFactAttribute()
        {
            if (Environment.GetEnvironmentVariable("ZLINK_TEST_NATIVE_UDP") != "1")
                Skip =
                    "Set ZLINK_TEST_NATIVE_UDP=1 with UDP-enabled Core, client and issuer libraries.";
        }
    }

    private const string UdpLocalAddr = "udp://127.0.0.1:4000";
    private const string TcpLocalAddr = "tcp://127.0.0.1:4000";

    private static ZLinkSessionContext CreateSendContext(
        ZLinkFrameworkRuntime runtime,
        ZLinkScopedHandlerInstanceOwner handlers,
        TestStreamSocket socket,
        RoutingId rid,
        string? localAddr = null
    )
    {
        var stream = new ZLinkManagedStream(socket, rid, runtime.Registration.Codecs);
        // Null leaves the stream as before Core's ConnectionReady report.
        if (localAddr is not null)
            stream.UpdateAddresses(localAddr, "peer");
        return new(
            runtime,
            stream,
            new ZLinkSessionHandlerRegistry(handlers),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
    }

    private static ZLinkFrameworkRegistration UdpRegistration(
        string? fallback,
        out ZLinkConnectTokenVerificationOptions tokens
    )
    {
        var registration = new ZLinkFrameworkRegistration();
        var stream = new ZLinkFrameworkOptionsBuilder(registration).AddStreamNode("udp");
        stream.Bind("udp://127.0.0.1:4000").AddSession<DrainRaceSession>();
        if (fallback is not null)
            stream.SetFallbackEndpoint(fallback);
        stream.AuthenticationPacketName = "Login";
        tokens = new ZLinkConnectTokenVerificationOptions(
            true,
            new byte[32],
            Enumerable.Repeat((byte)1, 32).ToArray(),
            42,
            "127.0.0.1:4000"
        );
        stream.ConnectTokenVerification = tokens;
        return registration;
    }

    private static readonly System.Text.Json.JsonSerializerOptions UdpJson = new(
        System.Text.Json.JsonSerializerDefaults.Web
    );

    private static UdpUpdate DecodeUdpUpdate(ReadOnlySpan<byte> payload) =>
        System.Text.Json.JsonSerializer.Deserialize<UdpUpdate>(payload, UdpJson)!;

    private sealed record UdpUpdate(int Update);

    private sealed class UdpReceiveObservation
    {
        internal TaskCompletionSource<ZLinkSessionContext> Connected { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal Channel<(string? ActorId, string PacketName)> Packets { get; } =
            Channel.CreateUnbounded<(string? ActorId, string PacketName)>();
    }

    private sealed class UdpReceiveSession(
        IZLinkSessionContext context,
        UdpReceiveObservation observation
    ) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public ValueTask OnConnectedAsync(CancellationToken cancellationToken)
        {
            observation.Connected.TrySetResult((ZLinkSessionContext)Context);
            return ValueTask.CompletedTask;
        }

        public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnErrorAsync(
            ZLinkStreamError error,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage payload,
            CancellationToken cancellationToken
        )
        {
            return observation.Packets.Writer.WriteAsync(
                (dispatch.Actor?.ActorId, dispatch.PacketName),
                cancellationToken
            );
        }
    }

    private sealed class FakeUdpStream
    {
        public List<(
            RoutingId Rid,
            byte Channel,
            int Update,
            ushort Generation,
            ushort? Slot
        )> Submissions { get; } = [];
        public List<string> BindOperations { get; } = [];
        public ZLinkConnectTokenVerificationOptions? Tokens { get; set; }
        public bool Supported { get; init; } = true;
        public ZlinkSubmitException? SubmitFailure { get; init; }
        public int SubmitCount { get; private set; }
        public ZlinkStreamMessageKind ExpectedKind { get; init; } = ZlinkStreamMessageKind.Send;
        public List<(byte Channel, ushort Generation)> HeaderFields { get; } = [];

        public bool TrySubmit(
            RoutingId rid,
            byte channel,
            ushort generation,
            ushort headerLength,
            ReadOnlySpan<byte> body
        )
        {
            SubmitCount++;
            if (!Supported)
                return false;
            if (SubmitFailure is { } failure)
                throw failure;

            var header = ZLinkStreamProtocolDefaults.DecodeHeader(body[..headerLength].ToArray());
            Assert.Equal(ExpectedKind, header.Kind);
            var update = DecodeUdpUpdate(body[headerLength..]);
            Submissions.Add((rid, channel, update.Update, generation, header.ActorSlot));
            HeaderFields.Add((header.Channel, header.BindingGeneration));
            return true;
        }
    }

    [Fact]
    public async Task Fatal_pool_failure_ends_stream_source_and_is_reported_once()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(StreamSessionForcedCleanupTests),
                nameof(Fatal_pool_failure_ends_stream_source_and_is_reported_once)
            )
        )
            return;
        var registration = new ZLinkFrameworkRegistration();
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var nativeSocket = context.CreateStreamSocket();
        var failure = new InvalidOperationException("fatal stream pool");
        var poller = new MeshReceiveWakeTests.ControlledReceivePoller
        {
            BeforeWait = () => throw failure,
        };
        var source = ZLinkProcessExecutionPool.CreateReceiveSource(() => poller);
        var socket = new TestStreamSocket
        {
            ReceivePollerOverride =
                Zlink.Framework.Runtime.Backend.DotNet.Wrappers.ZLinkBackendSocketPoller.Create(
                    nativeSocket
                ),
        };
        using var stop = new CancellationTokenSource();
        var taskReports = new NamedFailureReporter(runtime.ErrorSink);
        var runner = new ZLinkRuntimeTaskRunner(taskReports, stop.Token, runtime.ExecutionOwner);
        var node = new ZLinkStreamNodeRuntime(
            "fatal-stream",
            provider,
            socket,
            new TestSocketMonitor(),
            null,
            runner,
            "test"
        );
        var callbackErrors = new System.Collections.Concurrent.ConcurrentQueue<Exception>();
        runtime.ErrorSink.UnhandledCallbackException += exception =>
        {
            callbackErrors.Enqueue(exception);
        };
        node.Start();
        // Observe the receive task itself before shutdown cancels unrelated node loops.
        var ended = node.ReceiveCompletion;
        try
        {
            await poller.FirstWait.Task.WaitAsync(TimeSpan.FromSeconds(5));
            poller.AllowWait();
            await ended.WaitAsync(TimeSpan.FromSeconds(5));
            var receiveFailure = Assert.Single(
                taskReports.Failures.Where(item => item.Name == "stream-recv:fatal-stream")
            );
            Assert.Same(failure, receiveFailure.Error);
            Assert.All(taskReports.Failures, item => Assert.Same(failure, item.Error));
            Assert.All(callbackErrors, error => Assert.Same(failure, error));
        }
        finally
        {
            try
            {
                try
                {
                    try
                    {
                        await stop.CancelAsync();
                    }
                    finally
                    {
                        poller.ReleaseWait();
                    }
                    await ended.WaitAsync(TimeSpan.FromSeconds(5));
                }
                finally
                {
                    Assert.Same(
                        failure,
                        await Record.ExceptionAsync(() => node.DisposeAsync().AsTask())
                    );
                }
            }
            finally
            {
                try
                {
                    await runner.StopAsync();
                }
                finally
                {
                    Assert.Same(
                        failure,
                        await Record.ExceptionAsync(() => source.DisposeAsync().AsTask())
                    );
                }
            }
        }
    }

    [Theory]
    [InlineData(0UL)]
    [InlineData(3UL)]
    [InlineData(4UL)]
    [InlineData(5UL)]
    public async Task Monitor_disconnect_preserves_reason_and_existing_terminal_effects(
        ulong reason
    )
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new SessionOrderingLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        var closed = new ConcurrentQueue<(long Count, string? Reason)>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, owner) =>
            {
                if (
                    instrument.Meter.Name == ZLinkMeters.Framework
                    && instrument.Name == "zlink.stream.connections.closed"
                )
                    owner.EnableMeasurementEvents(instrument);
            },
        };
        listener.SetMeasurementEventCallback<long>(
            (_, value, tags, _) =>
            {
                string? transport = null;
                string? closeReason = null;
                foreach (var tag in tags)
                {
                    if (tag.Key == "transport")
                        transport = tag.Value?.ToString();
                    if (tag.Key == "close_reason")
                        closeReason = tag.Value?.ToString();
                }
                if (transport == "disconnect-contract")
                    closed.Enqueue((value, closeReason));
            }
        );
        listener.Start();
        await using var node = new ZLinkStreamNodeRuntime(
            "disconnect-contract",
            provider,
            socket,
            monitor,
            typeof(SessionOrderingSession),
            runner,
            "disconnect-contract"
        );
        var routingId = RoutingId.From("disconnect-contract");
        node.Start();
        var failedPeer = RoutingId.From("failed-handshake");
        // A handshake failure and disconnect before session creation have no callback target.
        monitor.Emit(
            new ZLinkBackendSocketMonitorEvent(
                ZLinkSocketNativeEventType.HandshakeFailedProtocol,
                failedPeer,
                "tcp://local",
                "remote",
                3
            )
        );
        monitor.Emit(
            new ZLinkBackendSocketMonitorEvent(
                ZLinkSocketNativeEventType.Disconnected,
                failedPeer,
                "tcp://local",
                "remote",
                reason
            )
        );
        monitor.Emit(
            new ZLinkBackendSocketMonitorEvent(
                ZLinkSocketNativeEventType.ConnectionReady,
                routingId,
                "tcp://local",
                "remote",
                1,
                MonitorEventFlags.ConnectionReadyEdge
            )
        );
        await lifetime.WaitConnectedAsync(routingId);
        Assert.Equal(new[] { "connected" }, lifetime.Events(routingId));
        Assert.Empty(closed);
        monitor.Emit(
            new ZLinkBackendSocketMonitorEvent(
                ZLinkSocketNativeEventType.Disconnected,
                routingId,
                "tcp://local",
                "remote",
                reason
            )
        );
        await lifetime.WaitDisconnectedAsync(routingId);
        // Drain the existing terminal path before checking duplicate delivery and metric count.
        Assert.True(await node.DrainSessionsAsync(CancellationToken.None));
        monitor.Emit(
            new ZLinkBackendSocketMonitorEvent(
                ZLinkSocketNativeEventType.Disconnected,
                routingId,
                "tcp://local",
                "remote",
                reason
            )
        );
        await monitor.WaitReceivedAsync(5);
        await node.DisposeAsync();
        Assert.Equal(new[] { "connected", "error", "disconnected" }, lifetime.Events(routingId));
        var error = Assert.Single(lifetime.Errors);
        Assert.Equal(ZLinkStreamSessionError.TransportError, error.Error);
        Assert.Equal((1L, (string?)"transport_error"), Assert.Single(closed));
        // Reflection lets this regression execute against the pre-change public contract.
        var property = typeof(ZLinkStreamError).GetProperty("DisconnectReason");
        Assert.NotNull(property);
        var observed = property.GetValue(error);
        Assert.NotNull(observed);
        Assert.Equal(reason, Convert.ToUInt64(observed));
    }

    [Theory]
    [InlineData(6UL)]
    [InlineData(999UL)]
    [InlineData((1UL << 32) + 3UL)]
    public async Task Monitor_disconnect_maps_unknown_reason_to_Unknown_and_preserves_terminal_effects(
        ulong rawReason
    )
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new SessionOrderingLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        var closed = new ConcurrentQueue<(long Count, string? Reason)>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, owner) =>
            {
                if (
                    instrument.Meter.Name == ZLinkMeters.Framework
                    && instrument.Name == "zlink.stream.connections.closed"
                )
                    owner.EnableMeasurementEvents(instrument);
            },
        };
        listener.SetMeasurementEventCallback<long>(
            (_, value, tags, _) =>
            {
                string? transport = null;
                string? closeReason = null;
                foreach (var tag in tags)
                {
                    if (tag.Key == "transport")
                        transport = tag.Value?.ToString();
                    if (tag.Key == "close_reason")
                        closeReason = tag.Value?.ToString();
                }
                if (transport == "disconnect-unknown")
                    closed.Enqueue((value, closeReason));
            }
        );
        listener.Start();
        await using var node = new ZLinkStreamNodeRuntime(
            "disconnect-unknown",
            provider,
            socket,
            monitor,
            typeof(SessionOrderingSession),
            runner,
            "disconnect-unknown"
        );
        var routingId = RoutingId.From("disconnect-unknown");
        node.Start();
        monitor.Emit(
            new ZLinkBackendSocketMonitorEvent(
                ZLinkSocketNativeEventType.ConnectionReady,
                routingId,
                "tcp://local",
                "remote",
                1,
                MonitorEventFlags.ConnectionReadyEdge
            )
        );
        await lifetime.WaitConnectedAsync(routingId);
        monitor.Emit(
            new ZLinkBackendSocketMonitorEvent(
                ZLinkSocketNativeEventType.Disconnected,
                routingId,
                "tcp://local",
                "remote",
                rawReason
            )
        );
        await lifetime.WaitDisconnectedAsync(routingId);
        Assert.True(await node.DrainSessionsAsync(CancellationToken.None));
        monitor.Emit(
            new ZLinkBackendSocketMonitorEvent(
                ZLinkSocketNativeEventType.Disconnected,
                routingId,
                "tcp://local",
                "remote",
                rawReason
            )
        );
        await monitor.WaitReceivedAsync(3);
        await node.DisposeAsync();
        Assert.Equal(new[] { "connected", "error", "disconnected" }, lifetime.Events(routingId));
        var error = Assert.Single(lifetime.Errors);
        Assert.Equal(ZLinkStreamSessionError.TransportError, error.Error);
        Assert.True(error.DisconnectReason.HasValue);
        Assert.Equal(ZLinkDisconnectReason.Unknown, error.DisconnectReason.Value);
        Assert.Equal((1L, (string?)"transport_error"), Assert.Single(closed));
    }

    [Fact]
    public async Task Non_monitor_error_has_no_disconnect_reason_and_keeps_existing_constructor()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new SessionOrderingLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        await using var session = await ZLinkStreamSessionRuntime.CreateAsync(
            provider,
            new TestStreamSocket(),
            RoutingId.From("protocol-contract"),
            typeof(SessionOrderingSession),
            static _ => { },
            "test",
            TimeProvider.System
        );
        Assert.Equal(
            ZLinkSerialPostAdmission.Accepted,
            session.EnqueueConnected("tcp://local", "remote")
        );
        await lifetime.WaitConnectedAsync(RoutingId.From("protocol-contract"));
        await session.CloseForProtocolErrorAsync(new InvalidOperationException("protocol failure"));
        await lifetime.WaitDisconnectedAsync(RoutingId.From("protocol-contract"));
        var error = Assert.Single(lifetime.Errors);
        Assert.Equal(ZLinkStreamSessionError.Internal, error.Error);
        var property = typeof(ZLinkStreamError).GetProperty("DisconnectReason");
        Assert.NotNull(property);
        Assert.Null(property.GetValue(error));
        Assert.Null(
            property.GetValue(
                new ZLinkStreamError(ZLinkStreamSessionError.TransportError, "legacy")
            )
        );
    }

    [Theory]
    [InlineData(MonitorEventFlags.None)]
    [InlineData(MonitorEventFlags.ConnectionReadyEdge)]
    public void Monitor_mapping_preserves_ready_edge_flag(MonitorEventFlags flags)
    {
        var native = new MonitorEvent(
            MonitorEventType.ConnectionReady,
            0,
            RoutingId.From("mapping-ready"),
            "local",
            "remote",
            0,
            0,
            flags
        );
        var mapped =
            Zlink.Framework.Runtime.Backend.DotNet.Mappings.ZLinkDotNetBackendMappings.ToFramework(
                native
            );
        Assert.Equal(flags, mapped.Flags);
    }

    [Fact]
    public async Task Ready_count_snapshot_cannot_create_session_but_ready_edge_can()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new SessionOrderingLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime);
        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        await using var node = new ZLinkStreamNodeRuntime(
            "ready-edge-contract",
            provider,
            socket,
            monitor,
            typeof(SessionOrderingSession),
            runner,
            "test"
        );
        var snapshot = RoutingId.From("count-snapshot");
        var edge = RoutingId.From("actual-ready-edge");
        node.Start();
        monitor.Emit(
            new ZLinkBackendSocketMonitorEvent(
                ZLinkSocketNativeEventType.Disconnected,
                snapshot,
                "tcp://local-snapshot",
                "remote-snapshot",
                0
            )
        );
        monitor.Emit(
            new ZLinkBackendSocketMonitorEvent(
                ZLinkSocketNativeEventType.ConnectionReady,
                snapshot,
                "tcp://local-snapshot",
                "remote-snapshot",
                0,
                MonitorEventFlags.None
            )
        );
        monitor.Emit(
            new ZLinkBackendSocketMonitorEvent(
                ZLinkSocketNativeEventType.ConnectionReady,
                edge,
                "tcp://local-edge",
                "remote-edge",
                1,
                MonitorEventFlags.ConnectionReadyEdge
            )
        );
        await lifetime.WaitConnectedAsync(edge);
        Assert.Empty(lifetime.Events(snapshot));
        Assert.Equal(1, node.SessionCount);
        var edgeAfterSnapshotDisconnect = RoutingId.From("actual-ready-edge-after-snapshot");
        monitor.Emit(
            new ZLinkBackendSocketMonitorEvent(
                ZLinkSocketNativeEventType.ConnectionReady,
                edgeAfterSnapshotDisconnect,
                "tcp://local-edge-after-snapshot",
                "remote-edge-after-snapshot",
                2,
                MonitorEventFlags.ConnectionReadyEdge
            )
        );
        await lifetime.WaitConnectedAsync(edgeAfterSnapshotDisconnect);
        EmitJson(socket, edgeAfterSnapshotDisconnect, new SessionOrderingMessage());
        await lifetime.WaitDispatchCompletedAsync(edgeAfterSnapshotDisconnect);
        Assert.Equal(
            new[] { "connected", "dispatch-start", "dispatch-end" },
            lifetime.Events(edgeAfterSnapshotDisconnect)
        );
        Assert.Equal(2, node.SessionCount);
    }

    [Theory]
    [InlineData(null)]
    [InlineData(ZlinkStreamMessageKind.Send)]
    [InlineData(ZlinkStreamMessageKind.Control)]
    public async Task Stream_inbound_deadline_contract(ZlinkStreamMessageKind? inboundKind)
    {
        var registration = new ZLinkFrameworkRegistration();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(_ => runtime);
        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var time = new ControllableTimeProvider();
        await using var session = await ZLinkStreamSessionRuntime.CreateAsync(
            provider,
            socket,
            RoutingId.From("heartbeat-contract"),
            typeof(DrainRaceSession),
            static _ => { },
            "test",
            time,
            requireConnectionReady: true
        );

        time.Advance(TimeSpan.FromSeconds(5));
        Assert.Equal(0, socket.DisconnectCount);
        Assert.False(socket.SendAsyncStarted.Task.IsCompleted);
        Assert.Equal(
            ZLinkSerialPostAdmission.Accepted,
            session.EnqueueConnected("tcp://local", "remote")
        );

        if (inboundKind is { } kind)
        {
            for (var cycle = 0; cycle < 3; cycle++)
            {
                time.Advance(TimeSpan.FromSeconds(5) - TimeSpan.FromMilliseconds(1));
                var header = new ZlinkStreamHeader(
                    kind,
                    ZlinkStreamCodec.Raw,
                    ZlinkStreamHeaderFlags.None,
                    null,
                    kind == ZlinkStreamMessageKind.Control
                        ? Systems
                            .Zlink
                            .Stream
                            .Connector
                            .Runtime
                            .Protocol
                            .ZlinkStreamControlProtocol
                            .HeartbeatPongName
                        : "heartbeat-data",
                    ZlinkStreamMetadata.Empty
                );
                if (kind == ZlinkStreamMessageKind.Control)
                    Assert.True(
                        await session.DispatchControlPacketAsync(header, ReadOnlyMemory<byte>.Empty)
                    );
                else
                    Assert.Equal(
                        ZLinkSerialPostAdmission.Accepted,
                        session.TryEnqueuePacket(
                            Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(header).Span),
                            Message.From(Array.Empty<byte>()),
                            decoded: header
                        )
                    );
                Assert.Equal(0, socket.DisconnectCount);
            }
        }

        time.Advance(TimeSpan.FromSeconds(5) - TimeSpan.FromSeconds(1));
        session.EnqueueConnected("tcp://duplicate-local", "duplicate-remote");
        time.Advance(TimeSpan.FromSeconds(1));
        await session.AdvanceLivenessAsync(time.GetTimestamp(), confirmExpiry: true);
        await socket.DisconnectStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        AssertHeartbeatTimeoutFrame(socket.SentFrames.Last());
    }

    [Theory]
    [InlineData(2, 2)]
    [InlineData(2, 1)]
    [InlineData(1, 1)]
    public async Task Stream_reader_confirms_unscheduled_deadline_after_history_wrap(
        int connections,
        int remaining
    )
    {
        var registration = new ZLinkFrameworkRegistration();
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var time = new ControllableTimeProvider();
        await using var session = await ZLinkStreamSessionRuntime.CreateAsync(
            provider,
            new TestStreamSocket(),
            RoutingId.From("late"),
            typeof(DrainRaceSession),
            static _ => { },
            "test",
            time,
            requireConnectionReady: true
        );
        var reader = new ZLinkStreamSessionLiveness.Reader(time, static () => { });
        using var timer = new ZLinkStreamSessionRuntime.LivenessTimer(session);
        reader.ConnectionsChanged(connections);
        var deadline = time.GetTimestamp();
        for (int frame = 1; frame <= 65; frame++)
        {
            time.Advance(TimeSpan.FromTicks(1));
            reader.RecordReceiveAttempt(time.GetTimestamp(), true);
            if (frame == 2 && remaining != connections)
                reader.ConnectionsChanged(remaining);
        }
        if (connections == 1)
        {
            Assert.True(reader.Confirm(timer, deadline));
            return;
        }
        Assert.False(reader.Confirm(timer, deadline));
        for (int frame = 66; frame < 129; frame++)
            Assert.False(reader.RecordReceiveAttempt(time.GetTimestamp(), true));
        Assert.True(reader.RecordReceiveAttempt(time.GetTimestamp(), true));
        Assert.True(reader.Confirm(timer, deadline));
    }

    [Fact]
    public void Stream_reader_bounds_history_on_continuous_input()
    {
        var time = new ControllableTimeProvider();
        var reader = new ZLinkStreamSessionLiveness.Reader(time, static () => { });
        reader.ConnectionsChanged(50000);
        for (var frame = 0; frame < 10000; frame++)
        {
            time.Advance(TimeSpan.FromTicks(1));
            reader.RecordReceiveAttempt(time.GetTimestamp(), true);
        }
        Assert.Equal(64, reader.HistoryCapacity);
    }

    [Theory]
    [InlineData(2, 0, 128)]
    [InlineData(2, 1, 128)]
    [InlineData(3, 0, 192)]
    public async Task Stream_reader_counts_first_frame_toward_scheduled_limit(
        int connections,
        int ticks,
        int limit
    )
    {
        var registration = new ZLinkFrameworkRegistration();
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var time = new ControllableTimeProvider();
        await using var session = await ZLinkStreamSessionRuntime.CreateAsync(
            provider,
            new TestStreamSocket(),
            RoutingId.From("scheduled"),
            typeof(DrainRaceSession),
            static _ => { },
            "test",
            time,
            requireConnectionReady: true
        );
        var reader = new ZLinkStreamSessionLiveness.Reader(time, static () => { });
        using var timer = new ZLinkStreamSessionRuntime.LivenessTimer(session);
        reader.ConnectionsChanged(2);
        var deadline = time.GetTimestamp() + 1;
        reader.Schedule(timer, deadline);
        time.Advance(TimeSpan.FromTicks(1));
        if (connections == 3)
        {
            reader.ConnectionsChanged(1);
            reader.ConnectionsChanged(2);
            reader.ConnectionsChanged(3);
        }
        time.Advance(TimeSpan.FromTicks(ticks));
        var due = new HashSet<ZLinkStreamSessionRuntime.LivenessTimer>();
        Assert.True(reader.RecordReceiveAttempt(deadline, true));
        reader.Collect(due, false);
        Assert.Contains(timer, due);
        due.Clear();
        Assert.False(reader.Confirm(timer, deadline));
        for (int frame = 2; frame < limit; frame++)
            Assert.False(reader.RecordReceiveAttempt(deadline, true));
        Assert.True(reader.RecordReceiveAttempt(deadline, true));
        reader.Collect(due, false);
        Assert.Contains(timer, due);
        Assert.True(reader.Confirm(timer, deadline));
    }

    [Theory]
    [InlineData(3)]
    [InlineData(1)]
    [InlineData(1, true)]
    public async Task Stream_reader_uses_connections_at_first_frame_for_equal_deadlines(
        int connections,
        bool delayConfirmation = false
    )
    {
        var registration = new ZLinkFrameworkRegistration();
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var time = new ControllableTimeProvider();
        await using var session = await ZLinkStreamSessionRuntime.CreateAsync(
            provider,
            new TestStreamSocket(),
            RoutingId.From("deadline"),
            typeof(DrainRaceSession),
            static _ => { },
            "test",
            time,
            requireConnectionReady: true
        );
        var reader = new ZLinkStreamSessionLiveness.Reader(time, static () => { });
        using var current = new ZLinkStreamSessionRuntime.LivenessTimer(session);
        using var next = new ZLinkStreamSessionRuntime.LivenessTimer(session);
        time.Advance(TimeSpan.FromSeconds(1));
        reader.ConnectionsChanged(2);
        var deadline = time.GetTimestamp();
        reader.RecordReceiveAttempt(deadline, true);
        reader.ConnectionsChanged(connections);

        if (!delayConfirmation)
            Assert.False(reader.Confirm(current, deadline));
        time.Advance(TimeSpan.FromTicks(1));
        if (!delayConfirmation)
            Assert.False(reader.Confirm(next, time.GetTimestamp()));
        var due = new HashSet<ZLinkStreamSessionRuntime.LivenessTimer>();
        const int currentLimit = 2 * ZLinkReceiveBatchBudget.MaximumRecords;
        int nextLimit = 1 + connections * ZLinkReceiveBatchBudget.MaximumRecords;
        for (int frame = 2; frame <= Math.Max(currentLimit, nextLimit); frame++)
        {
            reader.RecordReceiveAttempt(time.GetTimestamp(), true);
            if (delayConfirmation && frame == nextLimit)
            {
                Assert.False(reader.Confirm(current, deadline));
                Assert.True(reader.Confirm(next, time.GetTimestamp()));
            }
            reader.Collect(due, false);
            Assert.Equal(frame >= currentLimit, due.Contains(current));
            if (!delayConfirmation)
                Assert.Equal(frame >= nextLimit, due.Contains(next));
        }
    }

    [Theory]
    [InlineData(0, false)]
    [InlineData(ZLinkReceiveBatchBudget.MaximumRecords + 1, false)]
    [InlineData(2 * ZLinkReceiveBatchBudget.MaximumRecords + 1, false)]
    [InlineData(2 * ZLinkReceiveBatchBudget.MaximumRecords + 1, true)]
    public async Task Stream_reader_confirms_expiry_at_the_specified_receive_boundary(
        int queuedFrames,
        bool delayNotification
    )
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.StreamNodes["expiry"] = new ZLinkStreamNodeRegistration
        {
            StreamNodeName = "expiry",
            HeartbeatInterval = TimeSpan.FromSeconds(4),
            HeartbeatTimeout = TimeSpan.FromSeconds(5),
        };
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var time = new ControllableTimeProvider();
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            runtime.ErrorSink,
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        await using var node = new ZLinkStreamNodeRuntime(
            "expiry",
            provider,
            socket,
            monitor,
            typeof(DrainRaceSession),
            runner,
            "expiry",
            timeProvider: time
        );
        var silentRid = RoutingId.From("expiry-silent");
        var activeRid = RoutingId.From("expiry-active");
        monitor.Emit(ConnectionReady(silentRid));
        monitor.Emit(ConnectionReady(activeRid));
        node.Start();
        await WaitUntilAsync(() => node.SessionCount == 2);
        await WaitUntilAsync(() => time.ActiveTimerCount == 2);
        await WaitUntilAsync(() => socket.PollWaitCount > 0);

        var pollWaitCountBeforeHeartbeat = socket.PollWaitCount;
        time.Advance(TimeSpan.FromSeconds(4));
        await WaitUntilAsync(() => socket.RecvPacketCount >= 1);
        await WaitUntilAsync(() => time.ArmedTimerCount(TimeSpan.FromSeconds(1)) == 2);
        await WaitUntilAsync(() => socket.PollWaitCount > pollWaitCountBeforeHeartbeat);
        var receiveAttemptsBeforeExpiry = socket.RecvPacketCount;
        var receiveEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var pendingFrameReceiveEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var releaseReceive = new ManualResetEventSlim();
        using var releasePendingFrameReceive = new ManualResetEventSlim();
        using var releaseNextRead = new ManualResetEventSlim();
        var nextPings = new ConcurrentQueue<RoutingId>();
        var firstAttempt = 0;
        var expiryAttempt = new TaskCompletionSource<int>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        // The terminal decision disposes the session timer before asynchronous transport close.
        time.TimerDisposed = () => expiryAttempt.TrySetResult(socket.RecvPacketCount);
        var closing = new TaskCompletionSource<byte[]>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        socket.FrameSent = (rid, bytes) =>
        {
            if (!ZLinkStreamFrameCodec.TryDecode(bytes, out var header, out _))
                return;
            var name = ZLinkStreamProtocolDefaults.DecodeHeader(header.ToArray()).Name;
            if (rid == silentRid && name == ZlinkStreamSessionClosingCodec.ControlName)
                closing.TrySetResult(bytes);
            if (
                time.GetTimestamp() >= TimeSpan.FromSeconds(8).Ticks
                && name == ZlinkStreamControlProtocol.HeartbeatPingName
            )
                nextPings.Enqueue(rid);
        };
        var boundary = Math.Min(queuedFrames, 2 * ZLinkReceiveBatchBudget.MaximumRecords - 1);
        var blockOnce = 1;
        socket.BeforeRecvPacket = () =>
        {
            if (
                (delayNotification || time.GetTimestamp() >= TimeSpan.FromSeconds(5).Ticks)
                && Interlocked.Exchange(ref blockOnce, 0) == 1
            )
            {
                if (delayNotification)
                    time.AdvanceMonotonicWithoutTimers(TimeSpan.FromSeconds(1));
                firstAttempt = socket.RecvPacketCount;
                receiveEntered.TrySetResult();
                releaseReceive.Wait(TimeSpan.FromSeconds(5));
            }
            if (boundary > 0 && socket.DequeuedPacketCount == boundary)
            {
                pendingFrameReceiveEntered.TrySetResult();
                releasePendingFrameReceive.Wait(TimeSpan.FromSeconds(5));
            }
            if (
                socket.DequeuedPacketCount == 2 * ZLinkReceiveBatchBudget.MaximumRecords
                && expiryAttempt.Task.IsCompleted
            )
                releaseNextRead.Wait(TimeSpan.FromSeconds(5));
            return true;
        };
        try
        {
            if (!delayNotification)
            {
                time.Advance(TimeSpan.FromSeconds(1));
                await receiveEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
            }
            var pong = ZLinkStreamProtocolDefaults.EncodeHeader(
                new ZlinkStreamHeader(
                    ZlinkStreamMessageKind.Control,
                    ZlinkStreamCodec.Raw,
                    ZlinkStreamHeaderFlags.None,
                    null,
                    Systems
                        .Zlink
                        .Stream
                        .Connector
                        .Runtime
                        .Protocol
                        .ZlinkStreamControlProtocol
                        .HeartbeatPongName,
                    ZlinkStreamMetadata.Empty
                )
            );
            var framesToQueue =
                queuedFrames == ZLinkReceiveBatchBudget.MaximumRecords + 1
                    ? queuedFrames + 1
                    : queuedFrames;
            for (var index = 0; index < framesToQueue; index++)
            {
                socket.Emit(
                    index == framesToQueue - 1 ? silentRid : activeRid,
                    Message.From(pong.Span),
                    Message.From(Array.Empty<byte>())
                );
            }
            releaseReceive.Set();

            if (boundary > 0)
            {
                await pendingFrameReceiveEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
                Assert.Equal(boundary, socket.DequeuedPacketCount);
                Assert.Empty(socket.DisconnectedPeers);
                releasePendingFrameReceive.Set();
                if (queuedFrames == ZLinkReceiveBatchBudget.MaximumRecords + 1)
                {
                    await WaitUntilAsync(() => socket.DequeuedPacketCount == queuedFrames + 1);
                    await WaitUntilAsync(() => time.ArmedTimerCount(TimeSpan.FromSeconds(3)) == 2);
                    time.Advance(TimeSpan.FromSeconds(3));
                    await WaitUntilAsync(() =>
                        nextPings.Contains(activeRid) && nextPings.Contains(silentRid)
                    );
                    Assert.Contains(activeRid, nextPings);
                    Assert.Contains(silentRid, nextPings);
                    Assert.Empty(socket.DisconnectedPeers);
                    return;
                }
            }

            AssertHeartbeatTimeoutFrame(await closing.Task.WaitAsync(TimeSpan.FromSeconds(2)));
            await WaitUntilAsync(() =>
                socket.DisconnectFrameCounts.Any(item => item.RoutingId == silentRid)
            );
            var expectedSilentDisconnectFrameCount = Math.Min(
                queuedFrames,
                2 * ZLinkReceiveBatchBudget.MaximumRecords
            );
            var disconnectedSilent = Assert.Single(
                socket.DisconnectFrameCounts.Where(item => item.RoutingId == silentRid)
            );
            Assert.Equal(expectedSilentDisconnectFrameCount, disconnectedSilent.ReceivedFrameCount);
            if (queuedFrames == 0)
            {
                await WaitUntilAsync(() => socket.DisconnectFrameCounts.Count == 2);
                Assert.Contains(activeRid, socket.DisconnectedPeers);
                Assert.True(
                    Assert
                        .Single(
                            socket.DisconnectFrameCounts.Where(item => item.RoutingId == silentRid)
                        )
                        .ReceiveAttemptCount > receiveAttemptsBeforeExpiry
                );
            }
            else
            {
                Assert.Equal(
                    firstAttempt + expectedSilentDisconnectFrameCount - 1,
                    await expiryAttempt.Task.WaitAsync(TimeSpan.FromSeconds(2))
                );
                Assert.DoesNotContain(activeRid, socket.DisconnectedPeers);
            }
        }
        finally
        {
            releaseReceive.Set();
            releasePendingFrameReceive.Set();
            releaseNextRead.Set();
            time.TimerDisposed = null;
            socket.FrameSent = null;
            socket.BeforeRecvPacket = null;
        }

        static ZLinkBackendSocketMonitorEvent ConnectionReady(RoutingId routingId) =>
            new(
                ZLinkSocketNativeEventType.ConnectionReady,
                routingId,
                "tcp://local",
                routingId.ToString(),
                1,
                MonitorEventFlags.ConnectionReadyEdge
            );
    }

    [Fact]
    public async Task Stream_permit_resume_preserves_idle_timeout_with_many_sessions()
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.StreamNodes["expiry"] = new ZLinkStreamNodeRegistration
        {
            StreamNodeName = "expiry",
            HeartbeatInterval = TimeSpan.FromSeconds(30),
            HeartbeatTimeout = TimeSpan.FromSeconds(60),
            IdleTimeout = TimeSpan.FromSeconds(3),
        };
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var time = new ControllableTimeProvider();
        var timerChanges = 0;
        time.TimerChanging = () => Interlocked.Increment(ref timerChanges);
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            runtime.ErrorSink,
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        using var applicationJobQueue = new ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                1,
                1
            )
        );
        await using var node = new ZLinkStreamNodeRuntime(
            "expiry",
            provider,
            socket,
            monitor,
            typeof(DrainRaceSession),
            runner,
            "expiry",
            applicationJobQueue: applicationJobQueue,
            timeProvider: time
        );
        var silentRid = RoutingId.From("expiry-silent");
        var activeRid = RoutingId.From("expiry-active-0");
        monitor.Emit(ConnectionReady(silentRid));
        var silentFrames = new ConcurrentQueue<byte[]>();
        socket.FrameSent = (rid, bytes) =>
        {
            if (rid == silentRid)
                silentFrames.Enqueue(bytes);
        };
        for (var index = 0; index < 99; index++)
            monitor.Emit(ConnectionReady(RoutingId.From($"expiry-active-{index}")));
        node.Start();
        await WaitUntilAsync(() => node.SessionCount == 100);
        await WaitUntilAsync(() => time.ActiveTimerCount == 100);
        await WaitUntilAsync(() => time.ArmedTimerCount(TimeSpan.FromSeconds(3)) == 100);
        var baselineTimerChanges = Volatile.Read(ref timerChanges);
        var pong = ZLinkStreamProtocolDefaults.EncodeHeader(
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Control,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.None,
                null,
                Systems
                    .Zlink
                    .Stream
                    .Connector
                    .Runtime
                    .Protocol
                    .ZlinkStreamControlProtocol
                    .HeartbeatPongName,
                ZlinkStreamMetadata.Empty
            )
        );
        try
        {
            for (var cycle = 0; cycle < 4; cycle++)
            {
                using var heldPermit = await applicationJobQueue.AcquireAsync(
                    CancellationToken.None,
                    ZLinkApplicationJobOrigin.RemoteWithoutPause
                );
                socket.Emit(activeRid, Message.From(pong.Span), Message.From(Array.Empty<byte>()));
                await WaitUntilAsync(() => applicationJobQueue.GetStatus().CapacityWaiters == 1);
                time.Advance(TimeSpan.FromSeconds(1));
                if (cycle == 2)
                    await WaitUntilAsync(() =>
                        time.ArmedTimerCount(TimeSpan.FromSeconds(27)) == 100
                    );
                Assert.Empty(socket.DisconnectedPeers);
                var previousPollWaits = socket.PollWaitCount;
                heldPermit.Dispose();
                await WaitUntilAsync(() => socket.DequeuedPacketCount >= cycle + 1);
                await WaitUntilAsync(() => socket.PollWaitCount > previousPollWaits);
                if (cycle < 2)
                    Assert.Equal(baselineTimerChanges, Volatile.Read(ref timerChanges));
                if (cycle == 2)
                {
                    await WaitUntilAsync(() =>
                        time.ArmedTimerCount(TimeSpan.FromSeconds(3)) == 100
                    );
                    baselineTimerChanges = Volatile.Read(ref timerChanges);
                }
                if (cycle == 3)
                    Assert.Equal(baselineTimerChanges, Volatile.Read(ref timerChanges));
            }

            time.Advance(TimeSpan.FromSeconds(2));
            await WaitUntilAsync(() => time.ArmedTimerCount(TimeSpan.FromSeconds(1)) == 100);
            Assert.Empty(socket.DisconnectedPeers);
            time.Advance(TimeSpan.FromSeconds(1));
            await WaitUntilAsync(() => socket.DisconnectedPeers.Contains(silentRid));
            Assert.Contains(
                silentFrames,
                frame =>
                    ZLinkStreamFrameCodec.TryDecode(frame, out var header, out var payload)
                    && ZLinkStreamProtocolDefaults.DecodeHeader(header.ToArray()).Name
                        == ZlinkStreamSessionClosingCodec.ControlName
                    && ZlinkStreamSessionClosingCodec.Decode(payload).Reason
                        == ZlinkStreamCloseReason.IdleTimeout
            );
        }
        finally
        {
            socket.FrameSent = null;
            time.TimerChanging = null;
        }

        static ZLinkBackendSocketMonitorEvent ConnectionReady(RoutingId routingId) =>
            new(
                ZLinkSocketNativeEventType.ConnectionReady,
                routingId,
                "tcp://local",
                routingId.ToString(),
                1,
                MonitorEventFlags.ConnectionReadyEdge
            );
    }

    [Fact]
    public async Task Stream_reader_sends_only_due_heartbeats_and_keeps_connection_phase()
    {
        var registration = new ZLinkFrameworkRegistration();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(_ => runtime);
        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var time = new ControllableTimeProvider();
        var earlySocket = new TestStreamSocket();
        var lateSocket = new TestStreamSocket();
        var options = new ZLinkStreamNodeRegistration { StreamNodeName = "heartbeat" };
        new ZLinkStreamNodeBuilder(options).SetIdleTimeout(TimeSpan.FromMilliseconds(4900));

        var connectedAt = time.GetTimestamp();
        time.Advance(TimeSpan.FromMilliseconds(100));
        await using var early = await CreateSessionAsync(earlySocket, "early");
        early.EnqueueConnected("tcp://local", "remote", connectedAt);
        time.Advance(TimeSpan.FromMilliseconds(300));
        await using var late = await CreateSessionAsync(lateSocket, "late");
        late.EnqueueConnected("tcp://local", "remote");
        await AdvanceAsync(TimeSpan.FromMilliseconds(599));
        Assert.Empty(earlySocket.SentFrames);
        Assert.Empty(lateSocket.SentFrames);
        await AdvanceAsync(TimeSpan.FromMilliseconds(1));
        Assert.Single(earlySocket.SentFrames);
        Assert.Empty(lateSocket.SentFrames);
        await AdvanceAsync(TimeSpan.FromMilliseconds(400));
        Assert.Single(lateSocket.SentFrames);

        await AdvanceAsync(TimeSpan.FromMilliseconds(1850));
        Assert.Equal(2, earlySocket.SentFrames.Count);
        Assert.Equal(2, lateSocket.SentFrames.Count);
        await AdvanceAsync(TimeSpan.FromMilliseconds(149));
        Assert.Equal(2, earlySocket.SentFrames.Count);
        Assert.Equal(2, lateSocket.SentFrames.Count);
        await AdvanceAsync(TimeSpan.FromMilliseconds(1));
        Assert.Equal(2, earlySocket.SentFrames.Count);
        Assert.Equal(3, lateSocket.SentFrames.Count);
        await AdvanceAsync(TimeSpan.FromMilliseconds(599));
        Assert.Equal(2, earlySocket.SentFrames.Count);
        Assert.Equal(3, lateSocket.SentFrames.Count);
        await AdvanceAsync(TimeSpan.FromMilliseconds(1));
        Assert.Equal(3, earlySocket.SentFrames.Count);
        Assert.Equal(3, lateSocket.SentFrames.Count);

        await AdvanceAsync(TimeSpan.FromMilliseconds(999));
        Assert.Equal(0, earlySocket.DisconnectCount);
        await AdvanceAsync(TimeSpan.FromMilliseconds(1));
        await earlySocket.DisconnectStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        AssertHeartbeatTimeoutFrame(earlySocket.SentFrames.Last());

        async Task AdvanceAsync(TimeSpan elapsed)
        {
            time.Advance(elapsed);
            var timestamp = time.GetTimestamp();
            await early.AdvanceLivenessAsync(timestamp, confirmExpiry: true);
            await late.AdvanceLivenessAsync(timestamp, confirmExpiry: true);
        }

        ValueTask<ZLinkStreamSessionRuntime> CreateSessionAsync(
            TestStreamSocket socket,
            string rid
        ) =>
            ZLinkStreamSessionRuntime.CreateAsync(
                provider,
                socket,
                RoutingId.From(rid),
                typeof(DrainRaceSession),
                static _ => { },
                "test",
                time,
                requireConnectionReady: true,
                livenessOptions: options
            );
    }

    private static void AssertHeartbeatTimeoutFrame(byte[] frame)
    {
        Assert.True(ZLinkStreamFrameCodec.TryDecode(frame, out _, out var payload));
        Assert.Equal(
            Systems.Zlink.Stream.Connector.Runtime.Protocol.ZlinkStreamSessionClosingCodec.EncodeHeartbeatTimeout(),
            payload.ToArray()
        );
    }

    [Fact]
    public async Task CloseAfterPhysicalPeerDisconnect_CompletesAndCleansBindingOnce()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new RejectedTerminalLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddScoped<RejectedTerminalDependency>()
            .AddSingleton(_ => runtime);
        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        await using var nativeContext = Systems.Zlink.Zlink.CreateContext();
        var nativeSocket = nativeContext.CreateStreamSocket();
        await using var backend = new ZLinkBackendStreamSocketWrapper(
            nativeSocket,
            null!,
            new ZLinkMeshCompletionTable(),
            ownsNode: false
        );
        var connection = await ConnectPhysicalPeerAsync(
            nativeSocket,
            backend,
            CancellationToken.None
        );
        using var monitor = connection.Monitor;
        using var peer = connection.Peer;
        var routingId = connection.RoutingId;
        await using var session = await ZLinkStreamSessionRuntime.CreateAsync(
            provider,
            backend,
            routingId,
            typeof(RejectedTerminalSession),
            _ => lifetime.RemoveCount++,
            "tcp",
            TimeProvider.System
        );
        runtime.BindActorSession(
            "absent-peer-actor",
            null,
            routingId,
            ZLinkActorBoundSessionBindingToken.Native(routingId),
            objectGeneration: 1,
            authorityOwnerGeneration: 1,
            meshName: "actors",
            ownerLeaseGeneration: 1
        );
        Assert.True(runtime.TryGetActorBoundSession("absent-peer-actor", out _));

        peer.Dispose();
        var disconnected = await ReceiveStreamMonitorEventAsync(
            monitor,
            MonitorEventType.Disconnected
        );
        Assert.Equal(routingId, disconnected.RoutingId);
        await session.CloseAsync();
        await session.CloseAsync();
        await lifetime.CleanupCompleted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await session.DisposeAsync();
        await session.DisposeAsync();

        Assert.False(runtime.TryGetActorBoundSession("absent-peer-actor", out _));
        Assert.Equal(1, lifetime.DisconnectedCount);
        Assert.Equal(1, lifetime.DependencyDisposeCount);
        Assert.Equal(1, lifetime.RemoveCount);
    }

    internal static async Task<(
        ISocketMonitor Monitor,
        TcpClient Peer,
        RoutingId RoutingId
    )> ConnectPhysicalPeerAsync(
        IStreamSocket socket,
        ZLinkBackendStreamSocketWrapper backend,
        CancellationToken cancellationToken
    )
    {
        var monitor = socket.MonitorOpen();
        var peer = new TcpClient();
        try
        {
            backend.Bind("tcp://127.0.0.1:0");
            var endpoint = new Uri(backend.GetLastEndpoint());
            await peer.ConnectAsync(endpoint.Host, endpoint.Port, cancellationToken);
            var connected = await ReceiveStreamMonitorEventAsync(
                monitor,
                MonitorEventType.ConnectionReady
            );
            return (monitor, peer, Assert.IsType<RoutingId>(connected.RoutingId));
        }
        catch
        {
            peer.Dispose();
            monitor.Dispose();
            throw;
        }
    }

    internal static async Task<MonitorEvent> ReceiveStreamMonitorEventAsync(
        ISocketMonitor monitor,
        MonitorEventType expected
    )
    {
        var started = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(started) < TimeSpan.FromSeconds(5))
        {
            if (monitor.Recv(RecvFlags.DontWait) is { } value && value.Event == expected)
                return value;
            await Task.Delay(5);
        }
        throw new TimeoutException($"Expected STREAM monitor event {expected} was not received.");
    }

    [Fact]
    public async Task Stream_Node_Concurrent_Dispose_Callers_Share_Socket_Cleanup()
    {
        var registration = new ZLinkFrameworkRegistration();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(_ => runtime);
        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var failure = new InvalidOperationException("stream socket cleanup failed");
        var socket = new TestStreamSocket { BlockDispose = true, DisposeFailure = failure };
        var node = new ZLinkStreamNodeRuntime(
            "dispose-node",
            provider,
            socket,
            new TestSocketMonitor(),
            null,
            new ZLinkRuntimeTaskRunner(
                new ZLinkRuntimeErrorSink(),
                CancellationToken.None,
                runtime.ExecutionOwner
            ),
            "test"
        );

        Task first;
        using (ExecutionContext.SuppressFlow())
            first = node.DisposeAsync().AsTask();
        await socket.DisposeStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var second = node.DisposeAsync().AsTask();

        Assert.Same(first, second);
        Assert.False(second.IsCompleted);
        socket.AllowDispose.TrySetResult();
        var firstFailure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            first.WaitAsync(TimeSpan.FromSeconds(5))
        );
        var secondFailure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            second.WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.Same(failure, firstFailure);
        Assert.Same(firstFailure, secondFailure);
        Assert.Equal(1, socket.DisposeCount);
    }

    [Fact]
    public async Task Stream_Request_Emits_Received_Dispatched_Then_Replied_With_Wire_Correlation()
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var lifetime = new StreamFlowLifetime();
        var loggerFactory = new StreamFlowLoggerFactory();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton<ILoggerFactory>(loggerFactory)
            .AddSingleton(_ => runtime);

        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var session = await ZLinkStreamSessionRuntime.CreateAsync(
            provider,
            socket,
            RoutingId.From("stream-flow-client"),
            typeof(StreamFlowSession),
            static _ => { },
            "test",
            TimeProvider.System
        );
        const string flowId = "0196f7c2-4cb4-7cc8-89d4-2d6aee6fca2d";
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(17),
            nameof(StreamFlowRequest),
            ZlinkStreamMetadata.Empty,
            "stream-corr-17",
            flowId,
            ZlinkStreamFlowOrigin.Application
        );

        try
        {
            session.EnqueuePacket(
                Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(header).Span),
                Message.From(
                    ZLinkStreamPacketPayloadCodec.EncodeJson(
                        new StreamFlowRequest("request"),
                        typeof(StreamFlowRequest)
                    )
                ),
                decoded: header
            );

            await lifetime.ReplyCompleted.Task.WaitAsync(TimeSpan.FromSeconds(2));
            var frame = await socket.SentFrame.Task.WaitAsync(TimeSpan.FromSeconds(2));
            var response = DecodeStreamHeader(frame);
            Assert.Equal(ZlinkStreamMessageKind.Response, response.Kind);
            Assert.Equal("stream-corr-17", response.CorrelationId);
            Assert.Equal(flowId, response.FlowId);

            await WaitUntilAsync(() => loggerFactory.Messages.Count >= 3);
            var lines = loggerFactory.Messages.ToArray();
            Assert.Equal(3, lines.Length);
            Assert.Collection(
                lines,
                line =>
                {
                    Assert.Contains("phase=received", line, StringComparison.Ordinal);
                    Assert.Contains("corr=stream-corr-17", line, StringComparison.Ordinal);
                },
                line =>
                {
                    Assert.Contains("phase=dispatched", line, StringComparison.Ordinal);
                    Assert.Contains("corr=stream-corr-17", line, StringComparison.Ordinal);
                },
                line =>
                {
                    Assert.Contains("phase=replied", line, StringComparison.Ordinal);
                    Assert.Contains("corr=stream-corr-17", line, StringComparison.Ordinal);
                    Assert.Contains(
                        "source_rid=stream-flow-client",
                        line,
                        StringComparison.Ordinal
                    );
                }
            );
            Assert.Contains(ZLinkMessageFlowTracer.LoggerCategory, loggerFactory.Categories);
        }
        finally
        {
            await session.DisposeAsync();
        }
    }

    [Fact]
    public async Task Stream_Request_Without_Wire_Correlation_DoesNotInvent_One_From_RequestSeq()
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var lifetime = new StreamFlowLifetime();
        var loggerFactory = new StreamFlowLoggerFactory();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton<ILoggerFactory>(loggerFactory)
            .AddSingleton(_ => runtime);

        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var session = await ZLinkStreamSessionRuntime.CreateAsync(
            provider,
            socket,
            RoutingId.From("stream-no-corr-client"),
            typeof(StreamFlowSession),
            static _ => { },
            "test",
            TimeProvider.System
        );
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(19),
            nameof(StreamFlowRequest),
            ZlinkStreamMetadata.Empty,
            null,
            null,
            null
        );

        try
        {
            session.EnqueuePacket(
                Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(header).Span),
                Message.From(
                    ZLinkStreamPacketPayloadCodec.EncodeJson(
                        new StreamFlowRequest("request"),
                        typeof(StreamFlowRequest)
                    )
                ),
                decoded: header
            );

            await lifetime.ReplyCompleted.Task.WaitAsync(TimeSpan.FromSeconds(2));
            var frame = await socket.SentFrame.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Null(DecodeStreamHeader(frame).CorrelationId);

            await WaitUntilAsync(() => loggerFactory.Messages.Count >= 3);
            var lines = loggerFactory.Messages.ToArray();
            Assert.Equal(3, lines.Length);
            Assert.Collection(
                lines,
                line => Assert.Contains("phase=received", line, StringComparison.Ordinal),
                line => Assert.Contains("phase=dispatched", line, StringComparison.Ordinal),
                line => Assert.Contains("phase=replied", line, StringComparison.Ordinal)
            );
            Assert.All(
                lines,
                line => Assert.DoesNotContain("corr=", line, StringComparison.Ordinal)
            );
            Assert.All(
                lines,
                line => Assert.DoesNotContain("corr=19", line, StringComparison.Ordinal)
            );
        }
        finally
        {
            await session.DisposeAsync();
        }
    }

    [Fact]
    public async Task Stream_request_retains_payload_owner_until_the_awaited_reply_send_is_terminal()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new StreamFlowLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime);
        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket { BlockSendAsync = true };
        var session = await ZLinkStreamSessionRuntime.CreateAsync(
            provider,
            socket,
            RoutingId.From("stream-retained-reply-client"),
            typeof(StreamFlowSession),
            static _ => { },
            "test",
            TimeProvider.System
        );
        var payloadOwner = new CountingPayloadOwner();
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(23),
            nameof(StreamFlowRequest),
            ZlinkStreamMetadata.Empty
        );

        try
        {
            var admission = session.TryEnqueuePacket(
                Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(header).Span),
                Message.From(
                    ZLinkStreamPacketPayloadCodec.EncodeJson(
                        new StreamFlowRequest("request"),
                        typeof(StreamFlowRequest)
                    )
                ),
                payloadOwner: payloadOwner,
                decoded: header
            );
            Assert.Equal(ZLinkSerialPostAdmission.Accepted, admission);

            await socket.SendAsyncStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(0, payloadOwner.DisposeCount);
            Assert.False(lifetime.ReplyCompleted.Task.IsCompleted);

            socket.AllowSendAsync.TrySetResult();
            await lifetime.ReplyCompleted.Task.WaitAsync(TimeSpan.FromSeconds(2));
            await WaitUntilAsync(() => payloadOwner.DisposeCount == 1);
            Assert.Equal(1, payloadOwner.DisposeCount);
        }
        finally
        {
            socket.AllowSendAsync.TrySetResult();
            await session.DisposeAsync();
        }
    }

    [Fact]
    public async Task Polled_Packets_Are_Offloaded_Serialized_Per_Session_And_Parallel_Across_Sessions()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new SessionOrderingLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime);
        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        var node = new ZLinkStreamNodeRuntime(
            "session-ordering",
            provider,
            socket,
            monitor,
            typeof(SessionOrderingSession),
            runner,
            "test"
        );
        var first = RoutingId.From("session-a");
        var second = RoutingId.From("session-b");
        try
        {
            node.Start();
            for (var attempt = 0; attempt < 200 && monitor.WaitCount == 0; attempt++)
                await Task.Delay(5);
            Assert.True(monitor.WaitCount > 0);
            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    first,
                    "tcp://local-a",
                    "remote-a",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    second,
                    "tcp://local-b",
                    "remote-b",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            await lifetime.WaitConnectedAsync(first);
            await lifetime.WaitConnectedAsync(second);

            // The native poll loop keeps draining even though this session's
            // dispatch remains blocked on its own serial executor.
            EmitJson(socket, first, new SessionOrderingMessage());
            await lifetime.WaitDispatchStartedAsync(first);
            Assert.False(lifetime.IsDispatchCompleted(first));

            // A packet accepted before the disconnect terminal must retain its
            // place ahead of that terminal even while an earlier callback is
            // still occupying the session's serial executor.
            EmitJson(socket, first, new SessionOrderingMessage());
            await WaitUntilAsync(() => socket.DequeuedPacketCount >= 2);

            // A separate session has a separate serial executor and therefore
            // completes while the first session remains blocked.
            EmitJson(socket, second, new SessionOrderingMessage());
            await lifetime.WaitDispatchCompletedAsync(second);
            Assert.False(lifetime.IsDispatchCompleted(first));

            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.Disconnected,
                    first,
                    "tcp://local-a",
                    "remote-a",
                    54
                )
            );
            await Task.Delay(30);
            Assert.DoesNotContain("error", lifetime.Events(first));
            Assert.DoesNotContain("disconnected", lifetime.Events(first));

            lifetime.ReleaseFirst.TrySetResult();
            await lifetime.WaitDisconnectedAsync(first);

            Assert.Equal(
                new[]
                {
                    "connected",
                    "dispatch-start",
                    "dispatch-end",
                    "dispatch-start",
                    "dispatch-end",
                    "error",
                    "disconnected",
                },
                lifetime.Events(first)
            );
            Assert.Equal(
                new[] { "connected", "dispatch-start", "dispatch-end" },
                lifetime.Events(second)
            );
        }
        finally
        {
            lifetime.ReleaseFirst.TrySetResult();
            await node.DisposeAsync();
            await runner.StopAsync();
        }
    }

    [Fact]
    public async Task Packet_before_connection_ready_waits_for_connected_lifecycle()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new SessionOrderingLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime);
        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        var node = new ZLinkStreamNodeRuntime(
            "packet-before-ready",
            provider,
            socket,
            monitor,
            typeof(SessionOrderingSession),
            runner,
            "test"
        );
        var session = RoutingId.From("session-c");
        try
        {
            node.Start();
            EmitJson(socket, session, new SessionOrderingMessage());
            await Task.Delay(50);
            Assert.Empty(lifetime.Events(session));

            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    session,
                    "tcp://local-c",
                    "remote-c",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );

            await lifetime.WaitDispatchCompletedAsync(session);
            Assert.Equal(
                new[] { "connected", "dispatch-start", "dispatch-end" },
                lifetime.Events(session)
            );
        }
        finally
        {
            await node.DisposeAsync();
            await runner.StopAsync();
        }
    }

    [Theory]
    [InlineData("absent", "$zlink.heartbeat.ping")]
    [InlineData("absent", "$zlink.actor.bound")]
    [InlineData("absent", "$zlink.actor.unbound")]
    [InlineData("absent", "unknown.control")]
    [InlineData("pre-ready", "$zlink.heartbeat.ping")]
    [InlineData("pre-ready", "$zlink.actor.bound")]
    [InlineData("pre-ready", "$zlink.actor.unbound")]
    [InlineData("pre-ready", "unknown.control")]
    [InlineData("closing", "$zlink.heartbeat.ping")]
    [InlineData("closing", "$zlink.actor.bound")]
    [InlineData("closing", "$zlink.actor.unbound")]
    [InlineData("closing", "unknown.control")]
    public async Task Issue4345_control_dispatch_is_independent_of_session_state(
        string state,
        string name
    )
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new SessionOrderingLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket { BlockSendAsync = state == "closing" };
        var packetRoundCompleted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        socket.PollWaitStarted = () =>
        {
            if (socket.DequeuedPacketCount == 1)
                packetRoundCompleted.TrySetResult();
        };
        var routingId = RoutingId.From("state-control");
        var decoded = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Control,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.None,
            null,
            name,
            ZlinkStreamMetadata.Empty
        );
        var runner = new ZLinkRuntimeTaskRunner(
            runtime.ErrorSink,
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        using var jobs = new ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                int.MaxValue,
                2
            )
        );
        var node = new ZLinkStreamNodeRuntime(
            "state-control",
            provider,
            socket,
            new TestSocketMonitor(),
            typeof(SessionOrderingSession),
            runner,
            "test",
            applicationJobQueue: jobs
        );
        ZLinkStreamSessionRuntime? session = null;
        Task<bool>? closing = null;
        try
        {
            if (state == "absent")
            {
                node.Start();
                socket.EnqueuePacket(
                    routingId,
                    ZLinkStreamProtocolDefaults.EncodeHeader(decoded).Span,
                    []
                );
                await packetRoundCompleted.Task.WaitAsync(TimeSpan.FromSeconds(2));
                Assert.Equal(0, node.SessionCount);
            }
            else
            {
                session = await ZLinkStreamSessionRuntime.CreateAsync(
                    provider,
                    socket,
                    routingId,
                    typeof(SessionOrderingSession),
                    static _ => { },
                    "test",
                    TimeProvider.System,
                    requireConnectionReady: true
                );
                if (state == "closing")
                {
                    closing = session.CloseForDrainAsync(CancellationToken.None).AsTask();
                    await socket.SendAsyncStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
                    Assert.True(session.IsTransportTerminating);
                }
                await session.DispatchControlPacketAsync(decoded, ReadOnlyMemory<byte>.Empty);
            }
            var frames = socket.SentFrames.ToArray();
            if (name == "$zlink.heartbeat.ping")
            {
                Assert.Collection(
                    frames.Skip(state == "closing" ? 1 : 0),
                    frame =>
                    {
                        Assert.True(
                            ZLinkStreamFrameCodec.TryDecode(frame, out var header, out var payload)
                        );
                        Assert.Equal(
                            "$zlink.heartbeat.pong",
                            ZLinkStreamProtocolDefaults.DecodeHeader(header.ToArray()).Name
                        );
                        Assert.Empty(payload.ToArray());
                    }
                );
                Assert.Equal(0, socket.DisconnectCount);
            }
            else
            {
                await socket.DisconnectStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
                Assert.Contains(
                    socket.SentFrames,
                    frame =>
                        ZLinkStreamFrameCodec.TryDecode(frame, out _, out var payload)
                        && payload
                            .ToArray()
                            .SequenceEqual(
                                Systems.Zlink.Stream.Connector.Runtime.Protocol.ZlinkStreamSessionClosingCodec.EncodeProtocolError()
                            )
                );
            }
            Assert.DoesNotContain("connected", lifetime.Events(routingId));
        }
        finally
        {
            socket.AllowSendAsync.TrySetResult();
            if (closing is not null)
                await closing;
            if (session is not null)
                await session.DisposeAsync();
            await node.DisposeAsync();
            await runner.StopAsync();
        }
        // The receive loop reserves a permit before each pull, so count leaks after it ends.
        Assert.Equal(0UL, jobs.GetStatus().ReservedSupplyPermits);
    }

    [Theory]
    [InlineData("$zlink.heartbeat.ping")]
    [InlineData("$zlink.heartbeat.pong")]
    [InlineData("$zlink.future")]
    [InlineData("unknown.control")]
    public async Task Control_without_a_connected_session_does_not_create_or_reconnect_it(
        string name
    )
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new SessionOrderingLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var firstPacketRoundCompleted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var secondPacketRoundCompleted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        socket.PollWaitStarted = () =>
        {
            if (socket.DequeuedPacketCount >= 1)
                firstPacketRoundCompleted.TrySetResult();
            if (socket.DequeuedPacketCount >= 2)
                secondPacketRoundCompleted.TrySetResult();
        };
        var runner = new ZLinkRuntimeTaskRunner(
            runtime.ErrorSink,
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        using var jobs = new ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                int.MaxValue,
                2
            )
        );
        var node = new ZLinkStreamNodeRuntime(
            "late-control",
            provider,
            socket,
            monitor,
            typeof(SessionOrderingSession),
            runner,
            "test",
            applicationJobQueue: jobs
        );
        var routingId = RoutingId.From("late-control-peer");
        var header = ZLinkStreamProtocolDefaults.EncodeHeader(
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Control,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.None,
                null,
                name,
                ZlinkStreamMetadata.Empty
            )
        );
        try
        {
            node.Start();
            socket.EnqueuePacket(routingId, header.Span, []);
            await firstPacketRoundCompleted.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(1, socket.DequeuedPacketCount);
            Assert.Equal(0, node.SessionCount);
            Assert.Equal(0UL, jobs.GetStatus().ReservedSupplyPermits);
            Assert.Empty(lifetime.Events(routingId));
            if (name == "$zlink.heartbeat.ping")
                Assert.Collection(
                    socket.SentFrames,
                    frame =>
                    {
                        Assert.True(
                            ZLinkStreamFrameCodec.TryDecode(frame, out var decoded, out var body)
                        );
                        Assert.Equal(
                            "$zlink.heartbeat.pong",
                            ZLinkStreamProtocolDefaults.DecodeHeader(decoded.ToArray()).Name
                        );
                        Assert.Empty(body.ToArray());
                    }
                );
            else if (name == "unknown.control")
            {
                Assert.Collection(
                    socket.SentFrames,
                    frame =>
                    {
                        Assert.True(ZLinkStreamFrameCodec.TryDecode(frame, out _, out var body));
                        Assert.Equal(
                            Systems.Zlink.Stream.Connector.Runtime.Protocol.ZlinkStreamSessionClosingCodec.EncodeProtocolError(),
                            body.ToArray()
                        );
                    }
                );
                Assert.Equal(1, socket.DisconnectCount);
            }
            else
                Assert.Empty(socket.SentFrames);

            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    routingId,
                    "tcp://local",
                    "remote",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            await lifetime.WaitConnectedAsync(routingId);
            Assert.Equal(1, node.SessionCount);
            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.Disconnected,
                    routingId,
                    "tcp://local",
                    "remote",
                    0
                )
            );
            await lifetime.WaitDisconnectedAsync(routingId);
            await WaitUntilAsync(() => node.SessionCount == 0);
            socket.EnqueuePacket(routingId, header.Span, []);
            await secondPacketRoundCompleted.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(2, socket.DequeuedPacketCount);
            Assert.Equal(0, node.SessionCount);
            Assert.Equal(0UL, jobs.GetStatus().ReservedSupplyPermits);
            Assert.Equal(
                new[] { "connected", "error", "disconnected" },
                lifetime.Events(routingId)
            );
        }
        finally
        {
            await node.DisposeAsync();
            await runner.StopAsync();
        }
    }

    [Fact]
    public async Task Malformed_stream_frame_disconnects_only_the_offending_peer()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new SessionOrderingLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime);
        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        var node = new ZLinkStreamNodeRuntime(
            "malformed-peer",
            provider,
            socket,
            monitor,
            typeof(SessionOrderingSession),
            runner,
            "test"
        );
        var badPeer = RoutingId.From("malformed-peer");
        var badControlPeer = RoutingId.From("malformed-control-peer");
        var goodPeer = RoutingId.From("good-peer");
        try
        {
            node.Start();
            socket.EnqueuePacket(badPeer, [], new byte[(64 * 1024) + 1]);
            await socket.DisconnectStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    badControlPeer,
                    "tcp://local-control",
                    "remote-control",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            await lifetime.WaitConnectedAsync(badControlPeer);
            var malformedControlHeader = ZLinkStreamProtocolDefaults
                .EncodeHeader(
                    new ZlinkStreamHeader(
                        ZlinkStreamMessageKind.Control,
                        ZlinkStreamCodec.Raw,
                        ZlinkStreamHeaderFlags.None,
                        null,
                        "$zlink.future.header",
                        ZlinkStreamMetadata.Empty
                    )
                )
                .ToArray();
            malformedControlHeader[0] = 0;
            socket.EnqueuePacket(badControlPeer, malformedControlHeader, []);
            await socket.SecondDisconnectStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    goodPeer,
                    "tcp://local-good",
                    "remote-good",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            EmitJson(socket, goodPeer, new SessionOrderingMessage());

            await lifetime.WaitDispatchCompletedAsync(goodPeer);
            Assert.Equal(2, socket.DisconnectCount);
            Assert.Equal(
                new[] { "connected", "dispatch-start", "dispatch-end" },
                lifetime.Events(goodPeer)
            );
        }
        finally
        {
            await node.DisposeAsync();
            await runner.StopAsync();
        }
    }

    [Fact]
    public async Task Compressed_payload_is_judged_against_node_MaxMessageSize_after_decompression()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new SessionOrderingLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime);
        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var reported = new ConcurrentQueue<Exception>();
        runtime.ErrorSink.UnhandledCallbackException += reported.Enqueue;
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        var node = new ZLinkStreamNodeRuntime(
            "compressed-max-message-size",
            provider,
            socket,
            monitor,
            typeof(SessionOrderingSession),
            runner,
            "test",
            maxMessageSize: 128 * 1024
        );
        var okPeer = RoutingId.From("ok-peer");
        var bigPeer = RoutingId.From("big-peer");
        try
        {
            node.Start();
            foreach (var peer in new[] { okPeer, bigPeer })
            {
                monitor.Emit(
                    new ZLinkBackendSocketMonitorEvent(
                        ZLinkSocketNativeEventType.ConnectionReady,
                        peer,
                        "tcp://local",
                        "remote",
                        0,
                        MonitorEventFlags.ConnectionReadyEdge
                    )
                );
                await lifetime.WaitConnectedAsync(peer);
            }

            // 100 KiB decompressed is below the 128 KiB limit and is delivered.
            EmitCompressedJson(socket, okPeer, 100 * 1024);
            await lifetime.WaitDispatchCompletedAsync(okPeer);
            Assert.Equal(0, socket.DisconnectCount);

            // The wire size is far below 128 KiB, but the decompressed 130 KiB is not.
            EmitCompressedJson(socket, bigPeer, 130 * 1024);
            await socket.DisconnectStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
            await WaitUntilAsync(() =>
                reported.Any(static error =>
                    error.Message.Contains("EMSGSIZE", StringComparison.Ordinal)
                )
            );
            Assert.Equal(1, socket.DisconnectCount);
            Assert.DoesNotContain("dispatch-start", lifetime.Events(bigPeer));
        }
        finally
        {
            await node.DisposeAsync();
            await runner.StopAsync();
        }
    }

    private static void EmitCompressedJson(
        TestStreamSocket socket,
        RoutingId routingId,
        int decompressedSize
    )
    {
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.PayloadCompressed,
            null,
            nameof(SessionOrderingMessage),
            ZlinkStreamMetadata.Empty
        );
        var json = new byte[decompressedSize];
        Array.Fill(json, (byte)'a');
        json[0] = (byte)'"';
        json[^1] = (byte)'"';
        var compressed = ZLinkStreamProtocolDefaults.Compress(
            ZLinkStreamProtocolDefaults.CreateLz4CompressionCodec(),
            json
        );
        Assert.True(compressed.Length < 64 * 1024);
        socket.Emit(
            routingId,
            Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(header).Span),
            Message.From(compressed.Span)
        );
    }

    [Fact]
    public async Task Unidentified_stream_packet_does_not_stop_ingress_for_other_peers()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new SessionOrderingLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime);
        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        var node = new ZLinkStreamNodeRuntime(
            "unidentified-part",
            provider,
            socket,
            monitor,
            typeof(SessionOrderingSession),
            runner,
            "test"
        );
        var goodPeer = RoutingId.From("good-peer-after-unidentified-part");
        try
        {
            node.Start();
            socket.EnqueueUnidentifiedPacket([0, 0, 0xff], []);
            await socket.UnidentifiedPacketConsumed.Task.WaitAsync(TimeSpan.FromSeconds(2));

            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    goodPeer,
                    "tcp://local-good",
                    "remote-good",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            EmitJson(socket, goodPeer, new SessionOrderingMessage());

            await lifetime.WaitDispatchCompletedAsync(goodPeer);
            Assert.Equal(0, socket.DisconnectCount);
        }
        finally
        {
            await node.DisposeAsync();
            await runner.StopAsync();
        }
    }

    [Fact]
    public async Task Later_packet_parse_failure_does_not_abort_an_admitted_handler()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new SessionOrderingLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime);
        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        var node = new ZLinkStreamNodeRuntime(
            "stream-payload-owner-parse-failure",
            provider,
            socket,
            monitor,
            typeof(SessionOrderingSession),
            runner,
            "test"
        );
        var routingId = RoutingId.From("session-a");
        try
        {
            node.Start();
            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    routingId,
                    "tcp://local",
                    "remote",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            await lifetime.WaitConnectedAsync(routingId);

            EmitJson(socket, routingId, new SessionOrderingMessage());
            socket.EnqueuePacket(routingId, [], new byte[(64 * 1024) + 1]);

            await lifetime.WaitDispatchStartedAsync(routingId);
            await WaitUntilAsync(() => socket.DisconnectCount == 1);
            Assert.False(lifetime.IsDispatchCompleted(routingId));

            lifetime.ReleaseFirst.TrySetResult();
            await lifetime.WaitDispatchCompletedAsync(routingId);
        }
        finally
        {
            lifetime.ReleaseFirst.TrySetResult();
            await node.DisposeAsync();
            await runner.StopAsync();
        }
    }

    [Fact]
    public async Task Stream_receive_keeps_the_next_packet_until_the_prior_handler_completes()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new SessionOrderingLifetime();
        // Packet pull occurs only after a managed application-job permit is
        // reserved; serial dispatch still preserves per-session ordering.
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime);
        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        var node = new ZLinkStreamNodeRuntime(
            "stream-hwm-recv",
            provider,
            socket,
            monitor,
            typeof(SessionOrderingSession),
            runner,
            "test"
        );
        var routingId = RoutingId.From("session-a");
        try
        {
            node.Start();
            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    routingId,
                    "tcp://local",
                    "remote",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            EmitJson(socket, routingId, new SessionOrderingMessage());
            // The serial session queue owns the second packet while the first
            // handler retains the first packet's binding receive owner.
            EmitJson(socket, routingId, new SessionOrderingMessage());
            await lifetime.WaitDispatchStartedAsync(routingId);

            await Task.Delay(100);
            Assert.Equal(
                1,
                lifetime.Events(routingId).Count(static value => value == "dispatch-start")
            );

            lifetime.ReleaseFirst.TrySetResult();
            await WaitUntilAsync(() =>
                lifetime.Events(routingId).Count(static value => value == "dispatch-end") >= 2
            );
            Assert.Equal(0, socket.DisconnectCount);
        }
        finally
        {
            lifetime.ReleaseFirst.TrySetResult();
            await node.DisposeAsync();
            await runner.StopAsync();
        }
    }

    [Fact]
    public async Task Stream_receive_keeps_blocking_poll_on_its_dedicated_thread_after_capacity_wait()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new SessionOrderingLifetime();
        lifetime.ReleaseFirst.TrySetResult();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime);
        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        using var applicationJobQueue = new ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                1,
                1
            )
        );
        using var heldPermit = await applicationJobQueue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.RemoteWithoutPause
        );
        var firstPoll = new TaskCompletionSource<(int ThreadId, bool Pool)>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var permitWaitStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var resumedReceive = new TaskCompletionSource<(int ThreadId, bool Pool)>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var resumedWaitStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var resumedPoll = new TaskCompletionSource<(int ThreadId, bool Pool)>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        (int ThreadId, bool Pool) CurrentThread() =>
            (Environment.CurrentManagedThreadId, Thread.CurrentThread.IsThreadPoolThread);
        // The capacity wait ends on the thread pool, as it can after liveness work.
        socket.PollWakeWait = async wake =>
        {
            permitWaitStarted.TrySetResult();
            await wake.ConfigureAwait(false);
            await Task.Yield();
        };
        socket.BeforeRecvPacket = () => resumedReceive.TrySetResult(CurrentThread()) || true;
        // Any thread may start a poll. The thread that polls is the one that completes it.
        socket.PollWaitStarted = () =>
        {
            if (socket.DequeuedPacketCount > 0)
                resumedWaitStarted.TrySetResult();
        };
        socket.PollReceiveTurn = () =>
            (socket.DequeuedPacketCount > 0 ? resumedPoll : firstPoll).TrySetResult(
                CurrentThread()
            );
        var node = new ZLinkStreamNodeRuntime(
            "stream-receive-thread",
            provider,
            socket,
            new TestSocketMonitor(),
            typeof(SessionOrderingSession),
            runner,
            "test",
            applicationJobQueue: applicationJobQueue
        );
        try
        {
            socket.EnqueueUnidentifiedPacket([], []);
            node.Start();
            var initial = await firstPoll.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.False(initial.Pool);
            await WaitUntilAsync(() => applicationJobQueue.GetStatus().CapacityWaiters == 1);
            await permitWaitStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
            heldPermit.Dispose();
            var received = await resumedReceive.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.False(received.Pool);
            Assert.Equal(initial.ThreadId, received.ThreadId);
            await resumedWaitStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
            socket.EnqueueUnidentifiedPacket([], []);
            var resumed = await resumedPoll.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.False(resumed.Pool);
            Assert.Equal(initial.ThreadId, resumed.ThreadId);
        }
        finally
        {
            heldPermit.Dispose();
            await node.DisposeAsync();
            await runner.StopAsync();
        }
    }

    [Fact]
    public async Task Stream_receive_reserves_managed_queue_permit_before_native_packet_pull()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new SessionOrderingLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime);
        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        using var applicationJobQueue = new ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                128,
                1
            )
        );
        socket.BeforeRecvPacket = () => applicationJobQueue.GetStatus().PermitsInUse > 0;
        var node = new ZLinkStreamNodeRuntime(
            "stream-hwm-multipart-batch",
            provider,
            socket,
            monitor,
            typeof(SessionOrderingSession),
            runner,
            "test",
            applicationJobQueue: applicationJobQueue
        );
        var routingId = RoutingId.From("session-a");
        try
        {
            node.Start();
            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    routingId,
                    "tcp://local",
                    "remote",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            for (var packet = 0; packet < 4; packet++)
                EmitJson(socket, routingId, new SessionOrderingMessage());

            await lifetime.WaitDispatchStartedAsync(routingId);
            await WaitUntilAsync(() => socket.DequeuedPacketCount >= 4);
            Assert.True(socket.AllPullsHadPermit);
            Assert.Equal(
                1,
                lifetime.Events(routingId).Count(static value => value == "dispatch-start")
            );

            lifetime.ReleaseFirst.TrySetResult();
            await WaitUntilAsync(() =>
                lifetime.Events(routingId).Count(static value => value == "dispatch-end") >= 4
            );
        }
        finally
        {
            lifetime.ReleaseFirst.TrySetResult();
            await node.DisposeAsync();
            await runner.StopAsync();
        }
    }

    [Fact]
    public async Task Unidentified_monitor_lifecycle_does_not_attach_to_a_later_session()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new SessionOrderingLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime);
        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        var node = new ZLinkStreamNodeRuntime(
            "unidentified-monitor",
            provider,
            socket,
            monitor,
            typeof(SessionOrderingSession),
            runner,
            "test"
        );
        var session = RoutingId.From("session-b");
        try
        {
            node.Start();
            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    null,
                    "tcp://stale-local",
                    "stale-remote",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.Disconnected,
                    null,
                    "tcp://stale-local",
                    "stale-remote",
                    0
                )
            );
            await monitor.WaitReceivedAsync(2);

            EmitJson(socket, session, new SessionOrderingMessage());
            await Task.Delay(50);
            Assert.Empty(lifetime.Events(session));

            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    session,
                    "tcp://local-b",
                    "remote-b",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );

            await lifetime.WaitDispatchCompletedAsync(session);
            Assert.Equal(("tcp://local-b", "remote-b"), lifetime.ConnectedAddresses(session));
        }
        finally
        {
            await node.DisposeAsync();
            await runner.StopAsync();
        }
    }

    [Fact]
    public async Task Concurrent_sessions_use_only_exact_monitor_identity()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new SessionOrderingLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime);
        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        var node = new ZLinkStreamNodeRuntime(
            "concurrent-monitor-identity",
            provider,
            socket,
            monitor,
            typeof(SessionOrderingSession),
            runner,
            "test"
        );
        var first = RoutingId.From("session-a");
        var second = RoutingId.From("session-b");
        try
        {
            node.Start();
            EmitJson(socket, first, new SessionOrderingMessage());
            EmitJson(socket, second, new SessionOrderingMessage());
            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    null,
                    "tcp://ambiguous-local-a",
                    "ambiguous-remote-a",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    null,
                    "tcp://ambiguous-local-b",
                    "ambiguous-remote-b",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    second,
                    "tcp://local-b",
                    "remote-b",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    first,
                    "tcp://local-a",
                    "remote-a",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );

            await lifetime.WaitDispatchCompletedAsync(second);
            await lifetime.WaitDispatchStartedAsync(first);
            Assert.Equal(("tcp://local-a", "remote-a"), lifetime.ConnectedAddresses(first));
            Assert.Equal(("tcp://local-b", "remote-b"), lifetime.ConnectedAddresses(second));
        }
        finally
        {
            lifetime.ReleaseFirst.TrySetResult();
            await node.DisposeAsync();
            await runner.StopAsync();
        }
    }

    [Fact]
    public async Task Stream_node_preserves_typed_routing_id_from_backend_callback()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new RoutingIdentityLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime);

        await using var provider = services.BuildServiceProvider();
        runtime = new ZLinkFrameworkRuntime(
            provider,
            null!,
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                provider.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        var node = new ZLinkStreamNodeRuntime(
            "typed-routing-id",
            provider,
            socket,
            monitor,
            typeof(RoutingIdentitySession),
            runner,
            "test"
        );
        try
        {
            node.Start();
            var expected = RoutingId.From([0x00, 0x7f, 0x80, 0xff]);
            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    expected,
                    "tcp://local",
                    "remote",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            var header = new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Send,
                ZlinkStreamCodec.Json,
                ZlinkStreamHeaderFlags.None,
                null,
                nameof(RoutingIdentityMessage),
                ZlinkStreamMetadata.Empty
            );

            socket.Emit(
                expected,
                Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(header).Span),
                Message.From(
                    ZLinkStreamPacketPayloadCodec.EncodeJson(
                        new RoutingIdentityMessage(),
                        typeof(RoutingIdentityMessage)
                    )
                )
            );

            Assert.Equal(expected, await lifetime.Observed.Task.WaitAsync(TimeSpan.FromSeconds(2)));
        }
        finally
        {
            await node.DisposeAsync();
            await runner.StopAsync();
        }
    }

    [Fact]
    public async Task Stream_node_host_deadline_does_not_wait_for_cancellation_callback()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new CancellationAwareLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddScoped<CancellationAwareDependency>()
            .AddSingleton(_ => runtime);

        await using var provider = services.BuildServiceProvider();
        runtime = new ZLinkFrameworkRuntime(
            provider,
            null!,
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                provider.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var socket = new TestStreamSocket();
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        var node = new ZLinkStreamNodeRuntime(
            "forced-cancellation",
            provider,
            socket,
            monitor,
            typeof(CancellationAwareSession),
            runner,
            "test"
        );
        try
        {
            node.Start();
            var routingId = RoutingId.From("node-force");
            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    routingId,
                    "tcp://local",
                    "remote",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            var header = new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Send,
                ZlinkStreamCodec.Json,
                ZlinkStreamHeaderFlags.None,
                null,
                nameof(CancellationAwareMessage),
                ZlinkStreamMetadata.Empty
            );
            socket.Emit(
                routingId,
                Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(header).Span),
                Message.From(
                    ZLinkStreamPacketPayloadCodec.EncodeJson(
                        new CancellationAwareMessage(),
                        typeof(CancellationAwareMessage)
                    )
                )
            );
            await lifetime.Entered.Task.WaitAsync(TimeSpan.FromSeconds(2));

            using var deadline = new CancellationTokenSource();
            var shutdown = node.DisposeAsync(deadline.Token).AsTask();
            deadline.Cancel();
            await lifetime.CancellationCallbackStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await shutdown.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(0, lifetime.HandlerDisposeCount);
            Assert.Equal(0, lifetime.DependencyDisposeCount);
        }
        finally
        {
            lifetime.AllowCancellationCallback.TrySetResult();
            await lifetime.CleanupCompleted.Task.WaitAsync(TimeSpan.FromSeconds(2));
            await runner.StopAsync();
        }

        Assert.Equal(1, lifetime.HandlerDisposeCount);
        Assert.Equal(1, lifetime.DependencyDisposeCount);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task Stream_node_host_deadline_does_not_wait_for_terminal_cancellation_callback(
        bool closeFromDispatch,
        bool closeFromConnected
    )
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new TerminalCancellationLifetime
        {
            CloseFromDispatch = closeFromDispatch,
            HoldDispatch = true,
            CloseFromConnected = closeFromConnected,
        };
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddScoped<TerminalCancellationDependency>()
            .AddSingleton(_ => runtime);

        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket { BlockDisconnect = true };
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        var node = new ZLinkStreamNodeRuntime(
            "terminal-cancellation",
            provider,
            socket,
            monitor,
            typeof(TerminalCancellationSession),
            runner,
            "test"
        );
        try
        {
            node.Start();
            var routingId = RoutingId.From("terminal-force");
            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    routingId,
                    "tcp://local",
                    "remote",
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            if (!closeFromConnected)
                EmitJson(socket, routingId, new TerminalCancellationMessage());
            var timeout = TimeSpan.FromSeconds(5);
            var context = await lifetime.PacketContext.Task.WaitAsync(timeout);
            var ownTurn = closeFromDispatch || closeFromConnected;
            var closing = ownTurn
                ? Task.CompletedTask
                : Task.Run(async () => await context.CloseAsync());
            await socket.DisconnectStarted.Task.WaitAsync(timeout);
            Assert.Equal(ownTurn, closing.IsCompleted);
            socket.AllowDisconnect.TrySetResult();
            await closing.WaitAsync(timeout);
            Assert.Equal(routingId, Assert.Single(socket.DisconnectedPeers));
            Assert.False(lifetime.DisconnectedStarted.Task.IsCompleted);
            lifetime.ReleasePacket.TrySetResult();
            await lifetime.DisconnectedStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

            using var deadline = new CancellationTokenSource();
            var shutdown = node.DisposeAsync(deadline.Token).AsTask();
            deadline.Cancel();
            await lifetime.CancellationCallbackStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await shutdown.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(0, lifetime.DependencyDisposeCount);
        }
        finally
        {
            socket.AllowDisconnect.TrySetResult();
            lifetime.ReleasePacket.TrySetResult();
            lifetime.AllowCancellationCallback.TrySetResult();
            await lifetime.CleanupCompleted.Task.WaitAsync(TimeSpan.FromSeconds(2));
            await runner.StopAsync();
        }

        Assert.Equal(1, lifetime.DisconnectCount);
        Assert.Equal(1, lifetime.DependencyDisposeCount);
        Assert.True(lifetime.CancellationObserved.Task.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task Terminal_cancellation_callback_failure_is_reported_after_scope_cleanup()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new TerminalCancellationLifetime { ThrowFromCancellationCallback = true };
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddScoped<TerminalCancellationDependency>()
            .AddSingleton(_ => runtime);

        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var session = await ZLinkStreamSessionRuntime.CreateAsync(
            provider,
            new TestStreamSocket(),
            RoutingId.From("terminal-failure"),
            typeof(TerminalCancellationSession),
            static _ => { },
            "test",
            TimeProvider.System
        );
        var disposeTask = session.DisposeAsync().AsTask();
        await lifetime.DisconnectedStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

        await session.ForceCloseForShutdownAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(1));
        await lifetime.CancellationCallbackStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        lifetime.AllowCancellationCallback.TrySetResult();

        var failure = await Assert.ThrowsAsync<AggregateException>(() =>
            disposeTask.WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.Equal(
            "terminal cancellation callback failed",
            Assert.IsType<InvalidOperationException>(Assert.Single(failure.InnerExceptions)).Message
        );
        await lifetime.CleanupCompleted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(1, lifetime.DependencyDisposeCount);
    }

    [Fact]
    public async Task Rejected_close_request_starts_disposal_and_releases_the_session_scope()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new RejectedTerminalLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddScoped<RejectedTerminalDependency>()
            .AddSingleton(_ => runtime);

        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        var session = await ZLinkStreamSessionRuntime.CreateAsync(
            provider,
            socket,
            RoutingId.From("rejected-terminal"),
            typeof(RejectedTerminalSession),
            _ => lifetime.RemoveCount++,
            "test",
            TimeProvider.System
        );

        session.RequestStop();
        await session.CloseAsync();

        await lifetime.CleanupCompleted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await session.DisposeAsync();

        Assert.Equal(1, socket.DisconnectCount);
        Assert.Equal(1, lifetime.DisconnectedCount);
        Assert.Equal(1, lifetime.DependencyDisposeCount);
        Assert.Equal(1, lifetime.RemoveCount);
    }

    [Fact]
    public async Task Server_drain_owns_transport_close_when_late_packet_queue_is_closed()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new SessionOrderingLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime);
        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket { BlockSendAsync = true };
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            runtime.ErrorSink,
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        await using var node = new ZLinkStreamNodeRuntime(
            "drain-late-packet",
            provider,
            socket,
            monitor,
            typeof(SessionOrderingSession),
            runner,
            "test"
        );
        var routingId = RoutingId.From("drain-late-peer");
        var receiveBarrierReported = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        void OnReceiveFailure(Exception failure)
        {
            if (failure is InvalidDataException)
                receiveBarrierReported.TrySetResult();
        }
        runtime.ErrorSink.UnhandledCallbackException += OnReceiveFailure;
        try
        {
            node.Start();
            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    routingId,
                    "tcp://local-drain",
                    "remote-drain",
                    1,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            await lifetime.WaitConnectedAsync(routingId);
            var drain = node.DrainSessionsAsync(CancellationToken.None).AsTask();
            await socket.SendAsyncStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
            EmitJson(socket, routingId, new SessionOrderingMessage());
            // The receiver reports this missing-RID packet after processing the
            // preceding normal packet, even when they span separate receive batches.
            socket.EnqueueUnidentifiedPacket([], []);
            await receiveBarrierReported.Task.WaitAsync(TimeSpan.FromSeconds(2));

            Assert.Equal(0, socket.DisconnectCount);
            socket.AllowSendAsync.TrySetResult();
            Assert.True(await drain.WaitAsync(TimeSpan.FromSeconds(2)));
            Assert.Equal(1, socket.DisconnectCount);
        }
        finally
        {
            runtime.ErrorSink.UnhandledCallbackException -= OnReceiveFailure;
            socket.AllowSendAsync.TrySetResult();
        }
    }

    [Fact]
    public async Task Server_drain_accepts_peer_disconnect_after_closing_frame()
    {
        var registration = new ZLinkFrameworkRegistration();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(_ => runtime);

        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket
        {
            BlockSendAsync = true,
            DisconnectFailure = new InvalidOperationException("peer already disconnected"),
        };
        var session = await ZLinkStreamSessionRuntime.CreateAsync(
            provider,
            socket,
            RoutingId.From("server-drain-peer-close"),
            typeof(DrainRaceSession),
            static _ => { },
            "test",
            TimeProvider.System
        );

        try
        {
            var drain = session.CloseForDrainAsync(CancellationToken.None).AsTask();
            var frame = await socket.SentFrame.Task.WaitAsync(TimeSpan.FromSeconds(2));
            var closing = DecodeStreamHeader(frame);
            Assert.Equal(ZlinkStreamMessageKind.Control, closing.Kind);
            Assert.Equal("session-closing", closing.Name);

            session.EnqueueDisconnected(
                new ZLinkStreamError(
                    ZLinkStreamSessionError.TransportError,
                    "peer closed after server drain"
                )
            );
            socket.AllowSendAsync.TrySetResult();

            Assert.True(await drain.WaitAsync(TimeSpan.FromSeconds(2)));
            Assert.Equal(0, socket.DisconnectCount);
        }
        finally
        {
            socket.AllowSendAsync.TrySetResult();
            await session.DisposeAsync();
        }
    }

    [Fact]
    public async Task Server_drain_NotConnected_closing_send_is_completed_teardown()
    {
        var registration = new ZLinkFrameworkRegistration();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(_ => runtime);

        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket
        {
            SendAsyncFailure = new ZlinkSubmitException(
                ZlinkSubmitException.ErrorCode.NotConnected
            ),
            DisconnectFailure = new InvalidOperationException(
                "disconnect must not run after NotConnected"
            ),
        };
        var session = await ZLinkStreamSessionRuntime.CreateAsync(
            provider,
            socket,
            RoutingId.From("server-drain-closed-peer"),
            typeof(DrainRaceSession),
            static _ => { },
            "test",
            TimeProvider.System
        );

        try
        {
            Assert.True(await session.CloseForDrainAsync(CancellationToken.None));
            Assert.Null(session.TerminalFailure);
            Assert.Equal(0, socket.DisconnectCount);
        }
        finally
        {
            await session.DisposeAsync();
        }
    }

    [Fact]
    public async Task Session_table_preserves_closing_failure_as_teardown_cause()
    {
        var registration = new ZLinkFrameworkRegistration();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(_ => runtime);

        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var failure = new InvalidOperationException("closing submit failed");
        var socket = new TestStreamSocket { SendAsyncFailure = failure };
        var table = new ZLinkStreamSessionTable(
            provider,
            socket,
            typeof(DrainRaceSession),
            runtime.DrainAdmission,
            "test",
            TimeProvider.System,
            actorDispatchEnabled: false,
            errorSink: runtime.ErrorSink
        );
        var session = Assert.IsType<ZLinkStreamSessionRuntime>(
            await OpenSessionAsync(table, RoutingId.From("server-drain-submit-failure"))
        );

        try
        {
            var teardown = await Assert.ThrowsAsync<ZLinkDrainForceException>(() =>
                table.DrainSessionsAsync(CancellationToken.None).AsTask()
            );

            Assert.Equal(ZLinkDrainForceReason.TeardownFailed, teardown.Reason);
            Assert.Same(failure, teardown.InnerException);
            Assert.Same(failure, session.TerminalFailure);
        }
        finally
        {
            await session.DisposeAsync();
        }
    }

    [Fact]
    public async Task Rejected_session_uses_async_submit_and_observes_seal_cancellation()
    {
        var registration = new ZLinkFrameworkRegistration();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(_ => runtime);

        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket { BlockSendAsync = true };
        var table = new ZLinkStreamSessionTable(
            provider,
            socket,
            typeof(DrainRaceSession),
            runtime.DrainAdmission,
            "test",
            TimeProvider.System,
            actorDispatchEnabled: false,
            errorSink: runtime.ErrorSink
        );
        using var shutdown = new CancellationTokenSource();
        await table.SealAdmissionAsync(shutdown.Token);

        try
        {
            var rejection = OpenSessionAsync(table, RoutingId.From("shutdown-seal-rejection"))
                .AsTask();
            await socket.SendAsyncStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.False(rejection.IsCompleted);

            await shutdown.CancelAsync();

            Assert.Null(await rejection.WaitAsync(TimeSpan.FromSeconds(2)));
            Assert.Equal(1, socket.DisconnectCount);
        }
        finally
        {
            socket.AllowSendAsync.TrySetResult();
        }
    }

    [Fact]
    public async Task Rejected_close_request_and_force_close_share_one_transport_close()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new RejectedTerminalLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddScoped<RejectedTerminalDependency>()
            .AddSingleton(_ => runtime);

        await using var provider = services.BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket { BlockDisconnect = true };
        var session = await ZLinkStreamSessionRuntime.CreateAsync(
            provider,
            socket,
            RoutingId.From("rejected-terminal-force-race"),
            typeof(RejectedTerminalSession),
            _ => lifetime.RemoveCount++,
            "test",
            TimeProvider.System
        );

        session.RequestStop();
        var rejectedClose = Task.Run(async () => await session.CloseAsync());
        await socket.DisconnectStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

        var forcedClose = session.ForceCloseForShutdownAsync().AsTask();
        await AssertStillRunningAsync(forcedClose);
        socket.AllowDisconnect.TrySetResult();

        await rejectedClose.WaitAsync(TimeSpan.FromSeconds(2));
        await forcedClose.WaitAsync(TimeSpan.FromSeconds(2));
        await lifetime.CleanupCompleted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await session.DisposeAsync();

        Assert.Equal(1, socket.DisconnectCount);
        Assert.Equal(1, lifetime.DependencyDisposeCount);
        Assert.Equal(1, lifetime.RemoveCount);
    }

    [Fact]
    public async Task Forced_shutdown_cancels_cooperative_handler_before_late_cleanup()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new CancellationAwareLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddScoped<CancellationAwareDependency>()
            .AddSingleton(_ => runtime);

        await using var provider = services.BuildServiceProvider();
        runtime = new ZLinkFrameworkRuntime(
            provider,
            null!,
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                provider.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var session = await ZLinkStreamSessionRuntime.CreateAsync(
            provider,
            new TestStreamSocket(),
            RoutingId.From("forced-cancellation"),
            typeof(CancellationAwareSession),
            static _ => { },
            "test",
            TimeProvider.System
        );

        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.None,
            null,
            nameof(CancellationAwareMessage),
            ZlinkStreamMetadata.Empty
        );
        session.EnqueuePacket(
            Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(header).Span),
            Message.From(
                ZLinkStreamPacketPayloadCodec.EncodeJson(
                    new CancellationAwareMessage(),
                    typeof(CancellationAwareMessage)
                )
            ),
            decoded: header
        );
        await lifetime.Entered.Task.WaitAsync(TimeSpan.FromSeconds(2));

        var disposeTask = session.DisposeAsync().AsTask();
        await AssertStillRunningAsync(disposeTask);
        await session.ForceCloseForShutdownAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(1));

        await lifetime.CancellationCallbackStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await AssertStillRunningAsync(disposeTask);
        Assert.Equal(0, lifetime.HandlerDisposeCount);
        Assert.Equal(0, lifetime.DependencyDisposeCount);
        lifetime.AllowCancellationCallback.TrySetResult();
        await lifetime.CancellationCallbackCompleted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await lifetime.CancellationObserved.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await disposeTask.WaitAsync(TimeSpan.FromSeconds(2));
        await session.DisposeAsync();

        Assert.Equal(1, lifetime.HandlerDisposeCount);
        Assert.Equal(1, lifetime.DependencyDisposeCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Forced_shutdown_disposes_handler_and_scoped_dependency_after_blocked_work_drains(
        bool registerHandler
    )
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new HandlerLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddScoped<ScopedDependency>()
            .AddSingleton(_ => runtime);
        if (registerHandler)
            services.AddScoped<BlockingSessionHandler>();

        await using var provider = services.BuildServiceProvider();
        runtime = new ZLinkFrameworkRuntime(
            provider,
            null!,
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                provider.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var socket = new TestStreamSocket();
        var session = await ZLinkStreamSessionRuntime.CreateAsync(
            provider,
            socket,
            RoutingId.From("forced-cleanup"),
            typeof(BlockingSession),
            static _ => { },
            "test",
            TimeProvider.System
        );

        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.None,
            null,
            nameof(BlockingMessage),
            ZlinkStreamMetadata.Empty
        );
        session.EnqueuePacket(
            Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(header).Span),
            Message.From(
                ZLinkStreamPacketPayloadCodec.EncodeJson(
                    new BlockingMessage(),
                    typeof(BlockingMessage)
                )
            ),
            decoded: header
        );
        await lifetime.Entered.Task.WaitAsync(TimeSpan.FromSeconds(2));

        var disposeTask = session.DisposeAsync().AsTask();
        await AssertStillRunningAsync(disposeTask);
        await session.ForceCloseForShutdownAsync();
        await AssertStillRunningAsync(disposeTask);

        lifetime.Release.TrySetResult();
        await lifetime.HandlerDisposeStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await AssertStillRunningAsync(disposeTask);
        lifetime.AllowHandlerDispose.TrySetResult();
        await lifetime.DependencyDisposeStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await AssertStillRunningAsync(disposeTask);
        lifetime.AllowDependencyDispose.TrySetResult();
        await disposeTask.WaitAsync(TimeSpan.FromSeconds(2));
        await session.DisposeAsync();

        Assert.Equal(1, lifetime.HandlerDisposeCount);
        Assert.Equal(1, lifetime.DependencyDisposeCount);
        Assert.Equal(0, lifetime.DisconnectedCount);
    }

    private static async Task AssertStillRunningAsync(Task task)
    {
        var marker = Task.Delay(TimeSpan.FromMilliseconds(50));
        Assert.Same(marker, await Task.WhenAny(task, marker));
    }

    private static async Task WaitUntilAsync(Func<bool> predicate)
    {
        var deadlineTimeout = TimeSpan.FromSeconds(2);
        var deadlineStarted = Stopwatch.GetTimestamp();
        while (!predicate())
        {
            Assert.True(Stopwatch.GetElapsedTime(deadlineStarted) < deadlineTimeout);
            await Task.Delay(5);
        }
    }

    private static ZlinkStreamHeader DecodeStreamHeader(byte[] frame)
    {
        Assert.True(ZLinkStreamFrameCodec.TryDecode(frame, out var headerBytes, out _));
        return ZLinkStreamProtocolDefaults.DecodeHeader(headerBytes.ToArray());
    }

    private static ZLinkFrameworkRuntime CreateRuntime(
        IServiceProvider provider,
        ZLinkFrameworkRegistration registration,
        IZLinkBackendAdapterFactory? backend = null
    )
    {
        var runtime = new ZLinkFrameworkRuntime(
            provider,
            backend!,
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                provider.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        return runtime;
    }

    private sealed class StreamFlowLoggerFactory : ILoggerFactory
    {
        public List<string> Categories { get; } = [];

        public ConcurrentQueue<string> Messages { get; } = new();

        public void AddProvider(ILoggerProvider provider) => _ = provider;

        public ILogger CreateLogger(string categoryName)
        {
            Categories.Add(categoryName);
            return new StreamFlowLogger(Messages);
        }

        public void Dispose() { }
    }

    private sealed class StreamFlowLogger(ConcurrentQueue<string> messages) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        ) => messages.Enqueue(formatter(state, exception));
    }

    private static void EmitJson<TMessage>(
        TestStreamSocket socket,
        RoutingId routingId,
        TMessage message
    )
    {
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.None,
            null,
            typeof(TMessage).Name,
            ZlinkStreamMetadata.Empty
        );
        socket.Emit(
            routingId,
            Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(header).Span),
            Message.From(ZLinkStreamPacketPayloadCodec.EncodeJson(message, typeof(TMessage)))
        );
    }

    private static byte[] EncodeJsonFrame<TMessage>(TMessage message)
    {
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.None,
            null,
            typeof(TMessage).Name,
            ZlinkStreamMetadata.Empty
        );
        return ZLinkStreamFrameCodec.Encode(
            ZLinkStreamProtocolDefaults.EncodeHeader(header).Span,
            ZLinkStreamPacketPayloadCodec.EncodeJson(message, typeof(TMessage))
        );
    }

    private sealed class BlockingSession(IZLinkSessionContext context, HandlerLifetime lifetime)
        : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddHandler<BlockingSessionHandler>();
        }

        public ValueTask OnConnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken)
        {
            lifetime.DisconnectedCount++;
            return ValueTask.CompletedTask;
        }

        public ValueTask OnErrorAsync(
            ZLinkStreamError error,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public async ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage payload,
            CancellationToken cancellationToken
        )
        {
            _ = await Context.Handlers.TryHandleAsync(dispatch, payload, cancellationToken);
        }
    }

    private sealed class StreamFlowSession(
        IZLinkSessionContext context,
        StreamFlowLifetime lifetime
    ) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public ValueTask OnConnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnErrorAsync(
            ZLinkStreamError error,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public async ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage payload,
            CancellationToken cancellationToken
        )
        {
            await Context.Client.Reply(new StreamFlowReply("reply")).Async();
            lifetime.ReplyCompleted.TrySetResult();
        }
    }

    private sealed record StreamFlowRequest(string Value);

    private sealed record StreamFlowReply(string Value);

    private sealed class StreamFlowLifetime
    {
        public TaskCompletionSource ReplyCompleted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed record BlockingMessage;

    private sealed class RejectedTerminalSession(
        IZLinkSessionContext context,
        RejectedTerminalLifetime lifetime,
        RejectedTerminalDependency dependency
    ) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public ValueTask OnConnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken)
        {
            _ = dependency;
            lifetime.DisconnectedCount++;
            return ValueTask.CompletedTask;
        }

        public ValueTask OnErrorAsync(
            ZLinkStreamError error,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage payload,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    private sealed class RejectedTerminalDependency(RejectedTerminalLifetime lifetime)
        : IAsyncDisposable
    {
        public ValueTask DisposeAsync()
        {
            lifetime.DependencyDisposeCount++;
            lifetime.CleanupCompleted.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class DrainRaceSession(IZLinkSessionContext context) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public ValueTask OnConnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnErrorAsync(
            ZLinkStreamError error,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    private sealed class RejectedTerminalLifetime
    {
        public TaskCompletionSource CleanupCompleted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int DisconnectedCount { get; set; }

        public int DependencyDisposeCount { get; set; }

        public int RemoveCount { get; set; }
    }

    private sealed class TerminalCancellationSession(
        IZLinkSessionContext context,
        TerminalCancellationLifetime lifetime,
        TerminalCancellationDependency dependency
    ) : IZLinkSession
    {
        private CancellationTokenRegistration _registration;

        public IZLinkSessionContext Context { get; } = context;

        public async ValueTask OnConnectedAsync(CancellationToken cancellationToken)
        {
            if (!lifetime.CloseFromConnected)
                return;
            await Context.CloseAsync();
            lifetime.PacketContext.TrySetResult(Context);
            await lifetime.ReleasePacket.Task;
        }

        public async ValueTask OnDisconnectedAsync(CancellationToken cancellationToken)
        {
            _ = dependency;
            _registration = cancellationToken.Register(() =>
            {
                try
                {
                    lifetime.CancellationCallbackStarted.TrySetResult();
                    lifetime.AllowCancellationCallback.Task.GetAwaiter().GetResult();
                    if (lifetime.ThrowFromCancellationCallback)
                        throw new InvalidOperationException(
                            "terminal cancellation callback failed"
                        );
                }
                finally
                {
                    lifetime.CancellationObserved.TrySetResult();
                }
            });
            Interlocked.Increment(ref lifetime.DisconnectCount);
            lifetime.DisconnectedStarted.TrySetResult();
            try
            {
                await lifetime.CancellationObserved.Task;
            }
            finally
            {
                _registration.Dispose();
            }
        }

        public ValueTask OnErrorAsync(
            ZLinkStreamError error,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public async ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage payload,
            CancellationToken cancellationToken
        )
        {
            lifetime.DispatchObserved.TrySetResult();
            if (lifetime.CloseFromDispatch)
                await Context.CloseAsync();
            if (lifetime.HoldDispatch)
            {
                lifetime.PacketContext.TrySetResult(Context);
                await lifetime.ReleasePacket.Task;
            }
        }
    }

    private sealed record TerminalCancellationMessage;

    private sealed class TerminalCancellationDependency(TerminalCancellationLifetime lifetime)
        : IAsyncDisposable
    {
        public ValueTask DisposeAsync()
        {
            lifetime.DependencyDisposeCount++;
            lifetime.CleanupCompleted.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class TerminalCancellationLifetime
    {
        public TaskCompletionSource DispatchObserved { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource DisconnectedStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource CancellationCallbackStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource AllowCancellationCallback { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource CancellationObserved { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource CleanupCompleted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool ThrowFromCancellationCallback { get; init; }

        public bool CloseFromDispatch { get; init; }

        public int DisconnectCount;

        public bool CloseFromConnected { get; init; }

        public bool HoldDispatch { get; init; }

        public TaskCompletionSource<IZLinkSessionContext> PacketContext { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource ReleasePacket { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int DependencyDisposeCount { get; set; }
    }

    private sealed class RoutingIdentitySession(
        IZLinkSessionContext context,
        RoutingIdentityLifetime lifetime
    ) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public ValueTask OnConnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnErrorAsync(
            ZLinkStreamError error,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage payload,
            CancellationToken cancellationToken
        )
        {
            lifetime.Observed.TrySetResult(Context.RoutingId!.Value);
            return ValueTask.CompletedTask;
        }
    }

    private sealed record RoutingIdentityMessage;

    private sealed class RoutingIdentityLifetime
    {
        public TaskCompletionSource<RoutingId> Observed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class CancellationAwareSession(IZLinkSessionContext context) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddHandler<CancellationAwareHandler>();
        }

        public ValueTask OnConnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnErrorAsync(
            ZLinkStreamError error,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public async ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage payload,
            CancellationToken cancellationToken
        )
        {
            _ = await Context.Handlers.TryHandleAsync(dispatch, payload, cancellationToken);
        }
    }

    private sealed record CancellationAwareMessage;

    private sealed class CancellationAwareHandler(
        CancellationAwareLifetime lifetime,
        CancellationAwareDependency dependency
    ) : IZLinkSessionPacketHandler<IZLinkSessionContext, CancellationAwareMessage>, IAsyncDisposable
    {
        private CancellationTokenRegistration _registration;

        public async ValueTask HandleAsync(
            IZLinkSessionContext context,
            ZLinkSessionDispatchContext dispatch,
            CancellationAwareMessage message,
            CancellationToken cancellationToken
        )
        {
            _ = context;
            _ = dispatch;
            _ = message;
            _ = dependency;
            _registration = cancellationToken.Register(() =>
            {
                lifetime.CancellationCallbackStarted.TrySetResult();
                lifetime.AllowCancellationCallback.Task.GetAwaiter().GetResult();
                lifetime.CancellationCallbackCompleted.TrySetResult();
            });
            lifetime.Entered.TrySetResult();
            await lifetime.CancellationCallbackCompleted.Task;
            lifetime.CancellationObserved.TrySetResult();
            cancellationToken.ThrowIfCancellationRequested();
        }

        public async ValueTask DisposeAsync()
        {
            _registration.Dispose();
            await Task.Yield();
            lifetime.HandlerDisposeCount++;
        }
    }

    private sealed class CancellationAwareDependency(CancellationAwareLifetime lifetime)
        : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await Task.Yield();
            lifetime.DependencyDisposeCount++;
            lifetime.CleanupCompleted.TrySetResult();
        }
    }

    private sealed class CancellationAwareLifetime
    {
        public TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource CancellationObserved { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource CancellationCallbackStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource AllowCancellationCallback { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource CancellationCallbackCompleted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource CleanupCompleted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int HandlerDisposeCount { get; set; }

        public int DependencyDisposeCount { get; set; }
    }

    private sealed class BlockingSessionHandler(
        HandlerLifetime lifetime,
        ScopedDependency dependency
    ) : IZLinkSessionPacketHandler<IZLinkSessionContext, BlockingMessage>, IAsyncDisposable
    {
        public async ValueTask HandleAsync(
            IZLinkSessionContext context,
            ZLinkSessionDispatchContext dispatch,
            BlockingMessage message,
            CancellationToken cancellationToken
        )
        {
            _ = context;
            _ = dispatch;
            _ = message;
            _ = cancellationToken;
            _ = dependency;
            lifetime.Entered.TrySetResult();
            await lifetime.Release.Task;
        }

        public async ValueTask DisposeAsync()
        {
            lifetime.HandlerDisposeStarted.TrySetResult();
            await lifetime.AllowHandlerDispose.Task;
            lifetime.HandlerDisposeCount++;
        }
    }

    private sealed class ScopedDependency(HandlerLifetime lifetime) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            lifetime.DependencyDisposeStarted.TrySetResult();
            await lifetime.AllowDependencyDispose.Task;
            lifetime.DependencyDisposeCount++;
        }
    }

    private sealed class HandlerLifetime
    {
        public TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource HandlerDisposeStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource AllowHandlerDispose { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource DependencyDisposeStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource AllowDependencyDispose { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int HandlerDisposeCount { get; set; }

        public int DependencyDisposeCount { get; set; }

        public int DisconnectedCount { get; set; }
    }

    private sealed record SessionOrderingMessage;

    private sealed class SessionOrderingSession(
        IZLinkSessionContext context,
        SessionOrderingLifetime lifetime
    ) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public ValueTask OnConnectedAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            lifetime.RecordConnected(
                Context.RoutingId!.Value,
                Context.LocalAddr!,
                Context.RemoteAddr!
            );
            lifetime.Record(Context.RoutingId!.Value, "connected");
            lifetime.SignalConnected(Context.RoutingId.Value);
            return ValueTask.CompletedTask;
        }

        public ValueTask OnErrorAsync(ZLinkStreamError error, CancellationToken cancellationToken)
        {
            lifetime.Errors.Enqueue(error);
            cancellationToken.ThrowIfCancellationRequested();
            lifetime.Record(Context.RoutingId!.Value, "error");
            return ValueTask.CompletedTask;
        }

        public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            lifetime.Record(Context.RoutingId!.Value, "disconnected");
            lifetime.SignalDisconnected(Context.RoutingId.Value);
            return ValueTask.CompletedTask;
        }

        public async ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage payload,
            CancellationToken cancellationToken
        )
        {
            _ = dispatch;
            _ = payload;
            var routingId = Context.RoutingId!.Value;
            lifetime.Record(routingId, "dispatch-start");
            lifetime.SignalDispatchStarted(routingId);
            if (routingId == RoutingId.From("session-a"))
                await lifetime.ReleaseFirst.Task.WaitAsync(cancellationToken);
            lifetime.Record(routingId, "dispatch-end");
            lifetime.SignalDispatchCompleted(routingId);
        }
    }

    private sealed class SessionOrderingLifetime
    {
        public ConcurrentQueue<ZLinkStreamError> Errors { get; } = new();
        private readonly object _gate = new();
        private readonly Dictionary<string, List<string>> _events = new(StringComparer.Ordinal);
        private readonly Dictionary<string, TaskCompletionSource> _connected = new(
            StringComparer.Ordinal
        );
        private readonly Dictionary<string, TaskCompletionSource> _dispatchStarted = new(
            StringComparer.Ordinal
        );
        private readonly Dictionary<string, TaskCompletionSource> _dispatchCompleted = new(
            StringComparer.Ordinal
        );
        private readonly Dictionary<string, TaskCompletionSource> _disconnected = new(
            StringComparer.Ordinal
        );
        private readonly Dictionary<
            string,
            (string LocalAddr, string RemoteAddr)
        > _connectedAddresses = new(StringComparer.Ordinal);

        public TaskCompletionSource ReleaseFirst { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Record(RoutingId routingId, string value)
        {
            lock (_gate)
            {
                var key = routingId.ToHex();
                if (!_events.TryGetValue(key, out var events))
                    _events.Add(key, events = []);
                events.Add(value);
            }
        }

        public string[] Events(RoutingId routingId)
        {
            lock (_gate)
                return _events.TryGetValue(routingId.ToHex(), out var events)
                    ? events.ToArray()
                    : [];
        }

        public void RecordConnected(RoutingId routingId, string localAddr, string remoteAddr)
        {
            lock (_gate)
                _connectedAddresses[routingId.ToHex()] = (localAddr, remoteAddr);
        }

        public (string LocalAddr, string RemoteAddr) ConnectedAddresses(RoutingId routingId)
        {
            lock (_gate)
                return _connectedAddresses[routingId.ToHex()];
        }

        public bool IsDispatchCompleted(RoutingId routingId)
        {
            lock (_gate)
                return Signal(_dispatchCompleted, routingId).Task.IsCompleted;
        }

        public void SignalConnected(RoutingId routingId) =>
            Signal(_connected, routingId).TrySetResult();

        public void SignalDispatchStarted(RoutingId routingId) =>
            Signal(_dispatchStarted, routingId).TrySetResult();

        public void SignalDispatchCompleted(RoutingId routingId) =>
            Signal(_dispatchCompleted, routingId).TrySetResult();

        public void SignalDisconnected(RoutingId routingId) =>
            Signal(_disconnected, routingId).TrySetResult();

        public Task WaitConnectedAsync(RoutingId routingId) =>
            Signal(_connected, routingId).Task.WaitAsync(TimeSpan.FromSeconds(2));

        public Task WaitDispatchStartedAsync(RoutingId routingId) =>
            Signal(_dispatchStarted, routingId).Task.WaitAsync(TimeSpan.FromSeconds(2));

        public Task WaitDispatchCompletedAsync(RoutingId routingId) =>
            Signal(_dispatchCompleted, routingId).Task.WaitAsync(TimeSpan.FromSeconds(2));

        public Task WaitDisconnectedAsync(RoutingId routingId) =>
            Signal(_disconnected, routingId).Task.WaitAsync(TimeSpan.FromSeconds(2));

        private TaskCompletionSource Signal(
            Dictionary<string, TaskCompletionSource> signals,
            RoutingId routingId
        )
        {
            lock (_gate)
            {
                var key = routingId.ToHex();
                if (!signals.TryGetValue(key, out var signal))
                    signals.Add(
                        key,
                        signal = new TaskCompletionSource(
                            TaskCreationOptions.RunContinuationsAsynchronously
                        )
                    );
                return signal;
            }
        }
    }

    private sealed class NamedFailureReporter(IZLinkRuntimeFailureReporter inner)
        : IZLinkRuntimeFailureReporter
    {
        internal readonly System.Collections.Concurrent.ConcurrentQueue<(
            string Name,
            Exception Error
        )> Failures = new();

        public void ReportHandlerException(Exception exception) =>
            inner.ReportHandlerException(exception);

        public void ReportUnhandledCallbackException(Exception exception) =>
            inner.ReportUnhandledCallbackException(exception);

        public void ReportRuntimeTaskException(string taskName, Exception exception)
        {
            Failures.Enqueue((taskName, exception));
            inner.ReportRuntimeTaskException(taskName, exception);
        }
    }

    private sealed class TestStreamSocket : IZLinkBackendStreamSocket
    {
        private readonly System.Collections.Concurrent.ConcurrentQueue<(
            RoutingId? RoutingId,
            Message Header,
            Message Payload,
            ZLinkStreamUnreliableMetadata? Unreliable
        )> _receivedPackets = new();
        private TestStreamSocketPoller? _receivePoller;
        private int _recvPacketCount;
        private int _dequeuedPacketCount;
        private int _pullWithoutPermit;
        private int _pollWaitCount;
        public bool BlockDisconnect { get; init; }
        public bool BlockDispose { get; init; }
        public Exception? DisposeFailure { get; init; }
        private int _disposeCount;
        public int DisposeCount => Volatile.Read(ref _disposeCount);
        public TaskCompletionSource DisposeStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource AllowDispose { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource DisconnectStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource SecondDisconnectStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource AllowDisconnect { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource<byte[]> SentFrame { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public System.Collections.Concurrent.ConcurrentQueue<byte[]> SentFrames { get; } = new();
        public ConcurrentQueue<RoutingId> DisconnectedPeers { get; } = new();
        public ConcurrentQueue<(
            RoutingId RoutingId,
            int ReceivedFrameCount,
            int ReceiveAttemptCount
        )> DisconnectFrameCounts { get; } = new();

        public bool BlockSendAsync { get; init; }

        public Exception? SendAsyncFailure { get; init; }

        public Exception? DisconnectFailure { get; set; }

        public TaskCompletionSource SendAsyncStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource AllowSendAsync { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource UnidentifiedPacketConsumed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int RecvPacketCount => Volatile.Read(ref _recvPacketCount);

        public int PollWaitCount => Volatile.Read(ref _pollWaitCount);

        public int DequeuedPacketCount => Volatile.Read(ref _dequeuedPacketCount);

        public Func<bool>? BeforeRecvPacket { get; set; }
        public Action? PollWaitStarted { get; set; }
        public Action? PollReceiveTurn { get; set; }
        public Func<ValueTask, ValueTask>? PollWakeWait { get; set; }
        public Action<RoutingId, byte[]>? FrameSent { get; set; }

        public bool AllPullsHadPermit => Volatile.Read(ref _pullWithoutPermit) == 0;

        public FakeUdpStream? Udp { get; init; }

        public void Bind(string endpoint) => Udp?.BindOperations.Add(endpoint);

        public void ConfigureUdp(ZLinkConnectTokenVerificationOptions options)
        {
            var udp = Assert.IsType<FakeUdpStream>(Udp);
            udp.Tokens = options;
            udp.BindOperations.Add("configure");
        }

        public bool TrySendUnreliable(
            RoutingId routingId,
            byte channel,
            ushort bindingGeneration,
            ushort headerLength,
            ReadOnlySpan<byte> body
        ) => Udp?.TrySubmit(routingId, channel, bindingGeneration, headerLength, body) ?? false;

        public void SetTlsServer(string certPath, string keyPath, bool requireClientCert) { }

        internal IZLinkBackendSocketPoller? ReceivePollerOverride { get; init; }

        public IZLinkBackendSocketPoller CreateReceivePoller() =>
            ReceivePollerOverride
            ?? (
                _receivePoller = new TestStreamSocketPoller(
                    () => !_receivedPackets.IsEmpty,
                    () =>
                    {
                        Interlocked.Increment(ref _pollWaitCount);
                        PollWaitStarted?.Invoke();
                    },
                    () => PollReceiveTurn?.Invoke(),
                    wake => PollWakeWait?.Invoke(wake) ?? wake
                )
            );

        public bool RecvPacket(
            out ZLinkBackendStreamReceive? received,
            RecvFlags flags = RecvFlags.None
        )
        {
            Interlocked.Increment(ref _recvPacketCount);
            if (BeforeRecvPacket is { } beforeRecvPacket && !beforeRecvPacket())
                Interlocked.Exchange(ref _pullWithoutPermit, 1);
            if (_receivedPackets.TryDequeue(out var packet))
            {
                Interlocked.Increment(ref _dequeuedPacketCount);
                if (packet.RoutingId is null)
                    UnidentifiedPacketConsumed.TrySetResult();
                received = new ZLinkBackendStreamReceive(
                    packet.RoutingId,
                    packet.Header,
                    packet.Payload,
                    packet.Unreliable
                );
                return true;
            }

            received = null;
            return false;
        }

        public void EnqueuePacket(
            RoutingId routingId,
            ReadOnlySpan<byte> header,
            ReadOnlySpan<byte> payload,
            ZLinkStreamUnreliableMetadata? unreliable = null
        ) => EnqueuePacket(routingId, Message.From(header), Message.From(payload), unreliable);

        public void EnqueueUnidentifiedPacket(
            ReadOnlySpan<byte> header,
            ReadOnlySpan<byte> payload
        ) => EnqueuePacket(null, Message.From(header), Message.From(payload));

        private void EnqueuePacket(
            RoutingId? routingId,
            Message header,
            Message payload,
            ZLinkStreamUnreliableMetadata? unreliable = null
        )
        {
            _receivedPackets.Enqueue((routingId, header, payload, unreliable));
            _receivePoller?.Wake();
        }

        public void Emit(RoutingId routingId, Message header, Message payload)
        {
            EnqueuePacket(routingId, header, payload);
        }

        public async Task SendAsync(
            RoutingId routingId,
            Message payload,
            CancellationToken cancellationToken
        )
        {
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                var frame = payload.ToArray();
                SentFrames.Enqueue(frame);
                SentFrame.TrySetResult(frame);
                FrameSent?.Invoke(routingId, frame);
                SendAsyncStarted.TrySetResult();
                if (BlockSendAsync)
                    await AllowSendAsync.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                if (SendAsyncFailure is not null)
                    System
                        .Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(SendAsyncFailure)
                        .Throw();
            }
            finally
            {
                payload.Dispose();
            }
        }

        public int DisconnectCount { get; private set; }

        public void DisconnectPeer(RoutingId routingId)
        {
            DisconnectedPeers.Enqueue(routingId);
            DisconnectFrameCounts.Enqueue((routingId, DequeuedPacketCount, RecvPacketCount));
            DisconnectCount++;
            DisconnectStarted.TrySetResult();
            if (DisconnectCount == 2)
                SecondDisconnectStarted.TrySetResult();
            if (BlockDisconnect)
                AllowDisconnect.Task.GetAwaiter().GetResult();
            if (DisconnectFailure is not null)
                System
                    .Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(DisconnectFailure)
                    .Throw();
        }

        public ValueTask BindActorAsync(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask UnbindActorAsync(
            RoutingId sessionRid,
            string actorId,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public bool SendBoundActor(
            RoutingId sessionRid,
            string actorId,
            IReadOnlyList<Message> parts,
            SendFlags flags
        ) => true;

        public async ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref _disposeCount);
            DisposeStarted.TrySetResult();
            if (BlockDispose)
                await AllowDispose.Task.ConfigureAwait(false);
            while (_receivedPackets.TryDequeue(out var received))
            {
                received.Header.Dispose();
                received.Payload.Dispose();
            }
            _receivePoller?.Wake();
            if (DisposeFailure is not null)
                System
                    .Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(DisposeFailure)
                    .Throw();
        }
    }

    private sealed class CountingPayloadOwner : IDisposable
    {
        private int _disposeCount;

        internal int DisposeCount => Volatile.Read(ref _disposeCount);

        public void Dispose() => Interlocked.Increment(ref _disposeCount);
    }

    private sealed class TestStreamSocketPoller(
        Func<bool> isReadable,
        Action? onWaitStarted = null,
        Action? onReceiveTurn = null,
        Func<ValueTask, ValueTask>? onWakeWait = null
    ) : IZLinkBackendSocketPoller
    {
        private readonly ZLinkProcessExecutionPool.ReceiveSource _source =
            ZLinkProcessExecutionPool.CreateReceiveSource();

        public async ValueTask<ZLinkBackendSocketReadiness> WaitAsync(
            TimeSpan timeout,
            CancellationToken cancellationToken
        )
        {
            _source.SetCancellationToken(cancellationToken);
            // A packet sent on this signal wakes the registered wait; it cannot shorten its timeout.
            var wait = _source.WaitAsync([], isReadable() ? TimeSpan.Zero : timeout);
            onWaitStarted?.Invoke();
            await wait.ConfigureAwait(false);
            onReceiveTurn?.Invoke();
            return isReadable()
                ? ZLinkBackendSocketReadiness.Readable
                : ZLinkBackendSocketReadiness.None;
        }

        public ValueTask ResumeAsync() => _source.ResumeAsync();

        public void Wake() => _source.Wake();

        public ValueTask WaitForWakeAsync(CancellationToken cancellationToken)
        {
            var wake = _source.WaitForWakeAsync(cancellationToken);
            return onWakeWait?.Invoke(wake) ?? wake;
        }

        public ValueTask DisposeAsync() => _source.DisposeAsync();
    }

    private sealed class TestSocketMonitor : IZLinkBackendSocketMonitor
    {
        private readonly System.Collections.Concurrent.ConcurrentQueue<ZLinkBackendSocketMonitorEvent> _events =
            new();
        private TestStreamSocketPoller? _poller;
        private int _waitCount;
        private int _receivedCount;

        public Action? EventRead;

        public int WaitCount => Volatile.Read(ref _waitCount);

        internal readonly TaskCompletionSource WaitingAfterRead = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        public IZLinkBackendSocketPoller CreateReceivePoller() =>
            _poller = new TestStreamSocketPoller(
                () => !_events.IsEmpty,
                () =>
                {
                    Interlocked.Increment(ref _waitCount);
                    if (Volatile.Read(ref _receivedCount) != 0 && _events.IsEmpty)
                        WaitingAfterRead.TrySetResult();
                }
            );

        public void Emit(ZLinkBackendSocketMonitorEvent monitorEvent, bool wake = true)
        {
            _events.Enqueue(monitorEvent);
            if (wake)
                _poller?.Wake();
        }

        public async Task WaitReceivedAsync(int count)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            while (Volatile.Read(ref _receivedCount) < count)
                await Task.Delay(5, timeout.Token);
        }

        public bool TryRecv(out ZLinkBackendSocketMonitorEvent monitorEvent)
        {
            // The production monitor loop uses non-blocking receive with a
            // bounded backoff; count each receive attempt for the startup
            // assertion below.
            Interlocked.Increment(ref _waitCount);
            if (_events.TryDequeue(out monitorEvent))
            {
                Interlocked.Exchange(ref EventRead, null)?.Invoke();
                Interlocked.Increment(ref _receivedCount);
                return true;
            }
            return false;
        }

        public ValueTask DisposeAsync()
        {
            _poller?.Wake();
            return ValueTask.CompletedTask;
        }
    }
}
