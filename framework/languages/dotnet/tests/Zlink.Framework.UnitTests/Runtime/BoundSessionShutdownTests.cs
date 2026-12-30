using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Systems.Zlink;
using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class BoundSessionShutdownTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Client_closing_bound_session_during_shutdown_delivers_disconnect_and_stops_before_deadline(
        bool joinUserSpot
    )
    {
        var probe = new ShutdownProbe();
        var locations = new ZLinkInMemoryProviderLocationStore();
        using var app = BuildOwnerHost(probe, locations, withStreamNode: true);
        await app.StartAsync();
        try
        {
            var actorId = "shutdown-actor-" + Guid.NewGuid().ToString("N");
            var roomId = "shutdown-room-" + Guid.NewGuid().ToString("N");
            var actors = app.Services.GetRequiredService<IZLinkActorManager>();
            var spots = app.Services.GetRequiredService<IZLinkSpotManager>();
            var actorClient = app.Services.GetRequiredService<IZLinkActorClient>();
            var framework = app.Services.GetRequiredService<IZLinkFrameworkRuntime>();

            Assert.IsType<ZLinkActorCreateResult.Created>(
                await actors.Create(actorId, "actor").InMesh("shutdown-mesh").Async()
            );
            if (joinUserSpot)
                await spots.GetOrCreate(roomId, "room").InMesh("shutdown-mesh").Async();

            var endpoint = framework
                .GetListenerStatus(ZLinkListenerKind.Stream, "shutdown-clients")
                .Endpoint;
            await using var client = ZlinkStreamConnectorFactory.Create(
                new()
                {
                    Endpoint = new Uri(endpoint),
                    DispatchMode = ZlinkStreamDispatchMode.Immediate,
                    Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                    Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
                }
            );
            await client.Connect.Async();
            await client.Request(new BindActor(actorId)).Async<ShutdownAck>();

            if (joinUserSpot)
            {
                await client.Request(new JoinRoom(roomId)).Async<ShutdownAck>();
                var location = await actorClient
                    .RequestToActor(actorId, new QueryLocation())
                    .Async<ActorLocation>();
                Assert.Equal(roomId, location.SpotId);
            }

            // Hold one accepted actor request so shutdown deterministically seals admission
            // before the client disconnects its bound STREAM session.
            var heldRequest = actorClient
                .RequestToActor(actorId, new HoldGate())
                .Async<ShutdownAck>()
                .AsTask();
            await probe.GateEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            var shutdown = framework.ShutdownAsync(TimeSpan.FromSeconds(3)).AsTask();
            Assert.Equal(ZLinkFrameworkRuntimeState.Draining, framework.Status.State);
            Assert.False(framework.Status.AcceptingWork);

            await client.DisposeAsync();
            probe.ReleaseGate.TrySetResult();

            await heldRequest.WaitAsync(TimeSpan.FromSeconds(5));
            var result = await shutdown.WaitAsync(TimeSpan.FromSeconds(6));

            Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
            Assert.Equal(ZLinkFrameworkTerminationReason.None, result.Reason);
            Assert.Equal(1, Volatile.Read(ref probe.DisconnectCount));
            if (joinUserSpot)
            {
                var events = probe.Timeline.ToArray();
                var disconnectIndex = Array.IndexOf(events, "room-disconnect");
                var closingIndex = Array.IndexOf(events, "room-closing");
                Assert.True(
                    disconnectIndex >= 0 && closingIndex >= 0 && disconnectIndex < closingIndex,
                    $"Expected room-disconnect before room-closing, saw: [{string.Join(", ", events)}]"
                );
            }
        }
        finally
        {
            probe.ReleaseGate.TrySetResult();
            await app.StopAsync();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Regular_actor_request_after_shutdown_seal_completes_with_shutting_down(
        bool joinUserSpot
    )
    {
        var probe = new ShutdownProbe();
        var locations = new ZLinkInMemoryProviderLocationStore();
        using var owner = BuildOwnerHost(probe, locations, withStreamNode: false);
        await owner.StartAsync();
        using var peer = BuildPeerHost(owner, locations);
        await peer.StartAsync();
        try
        {
            using var readyDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await foreach (
                var observed in peer
                    .Services.GetRequiredService<IZLinkRouteMeshRuntime>()
                    .ObserveAsync("shutdown-mesh", readyDeadline.Token)
            )
                if (observed.Status.ReadyPeerCount >= 1)
                    break;

            var actorId = "seal-actor-" + Guid.NewGuid().ToString("N");
            var roomId = "seal-room-" + Guid.NewGuid().ToString("N");
            var actors = owner.Services.GetRequiredService<IZLinkActorManager>();
            var spots = owner.Services.GetRequiredService<IZLinkSpotManager>();
            var ownerActorClient = owner.Services.GetRequiredService<IZLinkActorClient>();
            var peerActorClient = peer.Services.GetRequiredService<IZLinkActorClient>();
            var framework = owner.Services.GetRequiredService<IZLinkFrameworkRuntime>();

            Assert.IsType<ZLinkActorCreateResult.Created>(
                await actors.Create(actorId, "actor").InMesh("shutdown-mesh").Async()
            );
            if (joinUserSpot)
            {
                await spots.GetOrCreate(roomId, "room").InMesh("shutdown-mesh").Async();
                await ownerActorClient
                    .RequestToActor(actorId, new JoinRoom(roomId))
                    .Async<ShutdownAck>();
                var location = await ownerActorClient
                    .RequestToActor(actorId, new QueryLocation())
                    .Async<ActorLocation>();
                Assert.Equal(roomId, location.SpotId);
            }

            // Warm the peer route to the actor before sealing admission on the owner.
            await peerActorClient
                .RequestToActor(actorId, new PingActor())
                .Async<ShutdownAck>()
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));

            var heldRequest = ownerActorClient
                .RequestToActor(actorId, new HoldGate())
                .Async<ShutdownAck>()
                .AsTask();
            await probe.GateEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            var shutdown = framework.ShutdownAsync(TimeSpan.FromSeconds(5)).AsTask();
            Assert.Equal(ZLinkFrameworkRuntimeState.Draining, framework.Status.State);
            Assert.False(framework.Status.AcceptingWork);

            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                peerActorClient
                    .RequestToActor(actorId, new PingActor())
                    .Async<ShutdownAck>()
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(3))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);

            probe.ReleaseGate.TrySetResult();
            await heldRequest.WaitAsync(TimeSpan.FromSeconds(5));
            var result = await shutdown.WaitAsync(TimeSpan.FromSeconds(6));
            Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
            Assert.Equal(ZLinkFrameworkTerminationReason.None, result.Reason);
        }
        finally
        {
            probe.ReleaseGate.TrySetResult();
            await peer.StopAsync();
            await owner.StopAsync();
        }
    }

    [Fact]
    public async Task Drain_deadline_exceeded_reports_unfinished_stream_session_in_snapshot()
    {
        var disconnectGate = new BlockingDisconnectProbe();
        var logSink = new CapturingLoggerProvider();
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Logging.AddProvider(logSink);
        builder.Services.AddSingleton(disconnectGate);
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddStreamNode("unfinished-stream")
                .Bind("tcp://127.0.0.1:0")
                .AddSession<BlockingDisconnectSession>();
        });
        using var host = builder.Build();
        await host.StartAsync();
        try
        {
            var framework = host.Services.GetRequiredService<IZLinkFrameworkRuntime>();
            var runtime = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
            var endpoint = framework
                .GetListenerStatus(ZLinkListenerKind.Stream, "unfinished-stream")
                .Endpoint;
            await using var client = ZlinkStreamConnectorFactory.Create(
                new()
                {
                    Endpoint = new Uri(endpoint),
                    DispatchMode = ZlinkStreamDispatchMode.Immediate,
                    Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                    Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
                }
            );
            await client.Connect.Async();
            await disconnectGate.Connected.Task.WaitAsync(TimeSpan.FromSeconds(5));

            var state = await runtime.GetStartedStateForRoutingAsync(CancellationToken.None);
            var sessions = await state.StreamNodes.Values.Single().SnapshotPendingSessionsAsync();
            Assert.Single(sessions.SampleIds);

            var snapshot = await runtime.SnapshotUnfinishedOperationsAsync();
            Assert.Contains(
                snapshot,
                item =>
                    item.Name.StartsWith("stream-session:", StringComparison.Ordinal)
                    && item.Owner == "stream-node:unfinished-stream"
            );

            var forced = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var signal = runtime.ForceStopToken.Register(() => forced.TrySetResult());
            var shutdown = framework.ShutdownAsync(TimeSpan.FromMilliseconds(300)).AsTask();
            await forced.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(shutdown.IsCompleted);
            disconnectGate.ReleaseDisconnect.TrySetResult();
            var result = await shutdown.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, result.Outcome);
            Assert.Equal(ZLinkFrameworkTerminationReason.DeadlineExceeded, result.Reason);
            Assert.Contains(
                logSink.Messages,
                message =>
                    message.Contains(
                        "runtime drain deadline exceeded; unfinished:",
                        StringComparison.Ordinal
                    )
                    && message.Contains("stream-session:", StringComparison.Ordinal)
                    && message.Contains(
                        "owner=stream-node:unfinished-stream",
                        StringComparison.Ordinal
                    )
            );
        }
        finally
        {
            disconnectGate.ReleaseDisconnect.TrySetResult();
            await host.StopAsync();
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Mixed_actor_frame_batch_partition_preserves_admission_and_disposes_shared_owner_once(
        bool disposeMatchingFirst
    )
    {
        using var jobs = new ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                4,
                1
            )
        );
        var lease = await jobs.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        var innerOwner = new CountingDisposable();
        var recordOwner = new ZLinkApplicationJobQueueRecordOwner(innerOwner, lease);
        var completionCount = 0;
        var actorRef = new ZLinkBackendActorRef(
            RoutingId.From("partition-node"),
            "partition-actor",
            1
        );
        var controlFrame = new ZLinkSpotActorFrame(
            ZLinkApplicationJobOrigin.Remote,
            actorRef,
            actorRef,
            actorRef.NodeRid,
            default,
            1UL,
            ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
            default,
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.HasRequestSeq,
                new ZlinkStreamRequestSeq(1),
                ZLinkRemoteActorJoinPackets.SessionDisconnectedPacketName,
                ZlinkStreamMetadata.Empty
            ),
            Message.From(ReadOnlySpan<byte>.Empty)
        );
        var appFrame = new ZLinkSpotActorFrame(
            ZLinkApplicationJobOrigin.Remote,
            actorRef,
            actorRef,
            actorRef.NodeRid,
            default,
            2UL,
            ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
            default,
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Json,
                ZlinkStreamHeaderFlags.HasRequestSeq,
                new ZlinkStreamRequestSeq(2),
                nameof(PingActor),
                ZlinkStreamMetadata.Empty
            ),
            Message.From(ReadOnlySpan<byte>.Empty)
        );
        var batch = new ZLinkSpotActorFrameBatch(
            [controlFrame, appFrame],
            () => Interlocked.Increment(ref completionCount),
            recordOwner
        );
        Assert.Same(lease, batch.ApplicationJobAdmission);

        var (matching, remaining) = batch.Partition(static frame =>
            ZLinkActorBoundSessionRelay.IsSessionDisconnectedPacket(frame.Header)
        );
        try
        {
            Assert.NotNull(matching);
            Assert.NotNull(remaining);
            Assert.Equal(1, matching.Count);
            Assert.Equal(1, remaining.Count);
            Assert.Same(lease, matching.ApplicationJobAdmission);
            Assert.Same(lease, remaining.ApplicationJobAdmission);
            Assert.Same(lease, matching.WithCompletion(static () => { }).ApplicationJobAdmission);

            var first = disposeMatchingFirst ? matching : remaining;
            var second = disposeMatchingFirst ? remaining : matching;

            // Disposing one partition twice must not double-count or release the shared owner early.
            first.Dispose();
            first.Dispose();
            Assert.Equal(0, Volatile.Read(ref completionCount));
            Assert.Equal(0, Volatile.Read(ref innerOwner.DisposeCount));
            Assert.Equal(1UL, jobs.GetStatus().PermitsInUse);

            second.Dispose();
            Assert.Equal(1, Volatile.Read(ref completionCount));
            Assert.Equal(1, Volatile.Read(ref innerOwner.DisposeCount));
            Assert.Equal(0UL, jobs.GetStatus().PermitsInUse);

            second.Dispose();
            Assert.Equal(1, Volatile.Read(ref completionCount));
            Assert.Equal(1, Volatile.Read(ref innerOwner.DisposeCount));
        }
        finally
        {
            matching?.Dispose();
            remaining?.Dispose();
        }
    }

    private static IHost BuildOwnerHost(
        ShutdownProbe probe,
        ZLinkInMemoryProviderLocationStore locations,
        bool withStreamNode
    )
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(locations);
            var objects = options
                .AddRouteMesh("shutdown-mesh")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            objects.AddEntrySpot<ShutdownEntrySpot>();
            objects.AddActorFactory<ShutdownActor, ShutdownActorFactory>(
                "actor",
                factory => factory.DisableRelocation()
            );
            objects.AddSpotFactory<ShutdownRoomSpot>(
                "room",
                factory =>
                    factory.ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide).DisableRelocation()
            );
            if (withStreamNode)
                options
                    .AddStreamNode("shutdown-clients")
                    .Bind("tcp://127.0.0.1:0")
                    .EnableActorDispatch()
                    .AddSession<ShutdownBoundSession>();
        });
        return builder.Build();
    }

    private static IHost BuildPeerHost(IHost owner, ZLinkInMemoryProviderLocationStore locations)
    {
        var peerEndpoint = owner
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .GetListenerStatus(ZLinkListenerKind.RouteMesh, "shutdown-mesh")
            .Endpoint;
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(locations);
            var mesh = options.AddRouteMesh("shutdown-mesh").Listen("tcp://127.0.0.1:0");
            mesh.Objects().Client();
            mesh.PeerConnections.Connect(peerEndpoint);
        });
        return builder.Build();
    }

    public sealed record ShutdownAck;

    public sealed record BindActor(string ActorId);

    public sealed record JoinRoom(string RoomId);

    public sealed record QueryLocation;

    public sealed record ActorLocation(string? SpotId);

    public sealed record HoldGate;

    public sealed record PingActor;

    public sealed class ShutdownProbe
    {
        public TaskCompletionSource GateEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseGate { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public ConcurrentQueue<string> Timeline { get; } = new();
        public int DisconnectCount;
    }

    public sealed class ShutdownActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    public sealed class ShutdownActorFactory : IZLinkActorFactory<ShutdownActor>
    {
        public ValueTask<ShutdownActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken ct = default
        ) => ValueTask.FromResult(new ShutdownActor(context));

        async ValueTask<IZLinkActor> IZLinkActorFactory.CreateAsync(
            IZLinkActorContext context,
            CancellationToken ct
        ) => await CreateAsync(context, ct);
    }

    public sealed class ShutdownBoundSession(
        IZLinkSessionContext context,
        IZLinkActorManager actors
    ) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public ValueTask OnConnectedAsync(CancellationToken ct) => ValueTask.CompletedTask;

        public ValueTask OnDisconnectedAsync(CancellationToken ct) => ValueTask.CompletedTask;

        public ValueTask OnErrorAsync(ZLinkStreamError error, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public async ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage message,
            CancellationToken ct
        )
        {
            if (dispatch.PacketName == nameof(BindActor))
            {
                var result = await actors
                    .GetOrCreate(message.Decode<BindActor>().ActorId, "actor")
                    .InMesh("shutdown-mesh")
                    .Async(ct);
                var actor = result switch
                {
                    ZLinkActorCreateResult.Created created => created.Actor,
                    ZLinkActorCreateResult.Existing existing => existing.Actor,
                    _ => throw new InvalidOperationException("Actor creation failed."),
                };
                await Context.Actors.BindAsync(actor, ct);
                await Context.Client.Reply(new ShutdownAck()).Async();
                return;
            }

            await Context.Actors.Bound.Single().RelayAsync(message);
        }
    }

    public sealed class ShutdownEntrySpot(IZLinkEntrySpotContext context, ShutdownProbe probe)
        : IZLinkEntrySpot<ShutdownActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddActorPacket<EntryJoinRoomHandler, ShutdownActor>();
            Context.Handlers.AddActorPacket<EntryQueryLocationHandler, ShutdownActor>();
            Context.Handlers.AddActorPacket<EntryHoldGateHandler, ShutdownActor>();
            Context.Handlers.AddActorPacket<EntryPingHandler, ShutdownActor>();
        }

        public ValueTask OnJoinedActorAsync(ShutdownActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectActorAsync(ShutdownActor actor, CancellationToken ct)
        {
            Interlocked.Increment(ref probe.DisconnectCount);
            probe.Timeline.Enqueue("entry-disconnect");
            return ValueTask.CompletedTask;
        }

        public ValueTask OnLeaveActorAsync(ShutdownActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    public sealed class EntryJoinRoomHandler
        : IZLinkEntrySpotActorRequestHandler<
            ShutdownEntrySpot,
            ShutdownActor,
            JoinRoom,
            ShutdownAck
        >
    {
        public ValueTask<ShutdownAck> HandleAsync(
            ShutdownEntrySpot spot,
            ShutdownActor actor,
            IZLinkMessageContext context,
            JoinRoom request,
            CancellationToken ct
        )
        {
            actor.Context.JoinSpot(request.RoomId).Defer();
            return ValueTask.FromResult(new ShutdownAck());
        }
    }

    public sealed class EntryQueryLocationHandler
        : IZLinkEntrySpotActorRequestHandler<
            ShutdownEntrySpot,
            ShutdownActor,
            QueryLocation,
            ActorLocation
        >
    {
        public ValueTask<ActorLocation> HandleAsync(
            ShutdownEntrySpot spot,
            ShutdownActor actor,
            IZLinkMessageContext context,
            QueryLocation request,
            CancellationToken ct
        ) => ValueTask.FromResult(new ActorLocation(actor.Context.SpotId));
    }

    public sealed class EntryHoldGateHandler(ShutdownProbe probe)
        : IZLinkEntrySpotActorRequestHandler<
            ShutdownEntrySpot,
            ShutdownActor,
            HoldGate,
            ShutdownAck
        >
    {
        public async ValueTask<ShutdownAck> HandleAsync(
            ShutdownEntrySpot spot,
            ShutdownActor actor,
            IZLinkMessageContext context,
            HoldGate request,
            CancellationToken ct
        )
        {
            probe.GateEntered.TrySetResult();
            await probe.ReleaseGate.Task;
            return new ShutdownAck();
        }
    }

    public sealed class EntryPingHandler
        : IZLinkEntrySpotActorRequestHandler<
            ShutdownEntrySpot,
            ShutdownActor,
            PingActor,
            ShutdownAck
        >
    {
        public ValueTask<ShutdownAck> HandleAsync(
            ShutdownEntrySpot spot,
            ShutdownActor actor,
            IZLinkMessageContext context,
            PingActor request,
            CancellationToken ct
        ) => ValueTask.FromResult(new ShutdownAck());
    }

    public sealed class ShutdownRoomSpot(IZLinkSpotContext context, ShutdownProbe probe)
        : IZLinkSpot<ShutdownActor>
    {
        public IZLinkSpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddActorPacket<RoomQueryLocationHandler, ShutdownActor>();
            Context.Handlers.AddActorPacket<RoomHoldGateHandler, ShutdownActor>();
            Context.Handlers.AddActorPacket<RoomPingHandler, ShutdownActor>();
        }

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actor,
            ZLinkMessage request,
            CancellationToken ct
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public ValueTask OnJoinedActorAsync(ShutdownActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectActorAsync(ShutdownActor actor, CancellationToken ct)
        {
            Interlocked.Increment(ref probe.DisconnectCount);
            probe.Timeline.Enqueue("room-disconnect");
            return ValueTask.CompletedTask;
        }

        public ValueTask OnLeaveActorAsync(ShutdownActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnClosingAsync(
            ZLinkSpotClosingContext context,
            CancellationToken cleanupCancellationToken
        )
        {
            probe.Timeline.Enqueue("room-closing");
            return ValueTask.CompletedTask;
        }
    }

    public sealed class RoomQueryLocationHandler
        : IZLinkSpotActorRequestHandler<
            ShutdownRoomSpot,
            ShutdownActor,
            QueryLocation,
            ActorLocation
        >
    {
        public ValueTask<ActorLocation> HandleAsync(
            ShutdownRoomSpot spot,
            ShutdownActor actor,
            IZLinkMessageContext context,
            QueryLocation request,
            CancellationToken ct
        ) => ValueTask.FromResult(new ActorLocation(actor.Context.SpotId));
    }

    public sealed class RoomHoldGateHandler(ShutdownProbe probe)
        : IZLinkSpotActorRequestHandler<ShutdownRoomSpot, ShutdownActor, HoldGate, ShutdownAck>
    {
        public async ValueTask<ShutdownAck> HandleAsync(
            ShutdownRoomSpot spot,
            ShutdownActor actor,
            IZLinkMessageContext context,
            HoldGate request,
            CancellationToken ct
        )
        {
            probe.GateEntered.TrySetResult();
            await probe.ReleaseGate.Task;
            return new ShutdownAck();
        }
    }

    public sealed class RoomPingHandler
        : IZLinkSpotActorRequestHandler<ShutdownRoomSpot, ShutdownActor, PingActor, ShutdownAck>
    {
        public ValueTask<ShutdownAck> HandleAsync(
            ShutdownRoomSpot spot,
            ShutdownActor actor,
            IZLinkMessageContext context,
            PingActor request,
            CancellationToken ct
        ) => ValueTask.FromResult(new ShutdownAck());
    }

    public sealed class BlockingDisconnectProbe
    {
        public TaskCompletionSource Connected { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseDisconnect { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    public sealed class BlockingDisconnectSession(
        IZLinkSessionContext context,
        BlockingDisconnectProbe probe
    ) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public ValueTask OnConnectedAsync(CancellationToken ct)
        {
            probe.Connected.TrySetResult();
            return ValueTask.CompletedTask;
        }

        public async ValueTask OnDisconnectedAsync(CancellationToken ct)
        {
            await probe.ReleaseDisconnect.Task;
        }

        public ValueTask OnErrorAsync(ZLinkStreamError error, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage message,
            CancellationToken ct
        ) => ValueTask.CompletedTask;
    }

    private sealed class CountingDisposable : IDisposable
    {
        public int DisposeCount;

        public void Dispose() => Interlocked.Increment(ref DisposeCount);
    }

    private sealed class CapturingLoggerProvider : ILoggerProvider
    {
        public ConcurrentQueue<string> Messages { get; } = new();

        public ILogger CreateLogger(string categoryName) => new CapturingLogger(Messages);

        public void Dispose() { }

        private sealed class CapturingLogger(ConcurrentQueue<string> messages) : ILogger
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
    }
}
