using System.Collections.Concurrent;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests.LocationStoreOnlyRelocation;

public sealed class LocationStoreOnlyRelocationTests
{
    private const string Mesh = "location-store-only";
    private const string RoomType = "room";
    private const string ActorType = "actor";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(20);

    [Fact]
    public async Task User_spot_and_joined_actor_relocate_without_relocation_store()
    {
        var locationStore = new ZLinkInMemoryProviderLocationStore();
        var probe = new Probe();
        await using var source = await StartHostAsync("source", locationStore, probe, peer: null);
        var actor = await CreateActorAsync(source);
        var spot = await CreateSpotAsync(source);

        await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actor.ActorId, new SetActorState("joined-state"))
            .Timeout(Limit)
            .Async<Ack>();
        await source
            .Services.GetRequiredService<IZLinkSpotClient>()
            .RequestToSpot(spot.SpotId, new SetRoomState("room-state"))
            .Timeout(Limit)
            .Async<Ack>();
        await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actor.ActorId, new JoinRoom(spot.SpotId))
            .Timeout(Limit)
            .Async<Ack>();
        Assert.Equal("Accepted", await probe.NextJoinAsync(actor.ActorId));

        await using var target = await StartHostAsync(
            "target",
            locationStore,
            probe,
            peer: source,
            registerRoom: true
        );
        await WaitForPeerAsync(source, target);

        var relocated = await source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = Limit,
                }
            );
        Assert.Equal(
            (ZLinkFrameworkRelocationOutcome.Relocated, ZLinkFrameworkRelocationReason.None),
            (relocated.Outcome, relocated.Reason)
        );

        var roomState = await target
            .Services.GetRequiredService<IZLinkSpotClient>()
            .RequestToSpot(spot.SpotId, new GetRoomState())
            .Timeout(Limit)
            .Async<StateReply>();
        Assert.Equal(new StateReply("target", "room-state"), roomState);

        var actorState = await target
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actor.ActorId, new GetActorState())
            .Timeout(Limit)
            .Async<StateReply>();
        Assert.Equal(new StateReply("target", "joined-state"), actorState);
    }

    [Fact]
    public async Task Relocation_round_trips()
    {
        for (var batch = 0; batch < 1000; batch++)
        {
            if (batch % 100 == 0)
                Console.WriteLine($"Starting batch {batch}");

            await Task.WhenAll(
                Enumerable.Range(0, 4).Select(_ => Standalone_actor_relocates_without_relocation_store())
            );
        }
    }

    [Fact]
    public async Task Standalone_actor_relocates_without_relocation_store()
    {
        var locationStore = new ZLinkInMemoryProviderLocationStore();
        var probe = new Probe();
        await using var source = await StartHostAsync("source", locationStore, probe, peer: null);
        var actor = await CreateActorAsync(source);

        await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actor.ActorId, new SetActorState("standalone-state"))
            .Timeout(Limit)
            .Async<Ack>();

        await using var target = await StartHostAsync(
            "target",
            locationStore,
            probe,
            peer: source,
            registerRoom: true
        );
        await WaitForPeerAsync(source, target);

        var runtime = source.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        using var stop = new CancellationTokenSource();
        var observation = ObserveRelocationAsync(runtime, probe, stop.Token);
        var peers = ObservePeersAsync(source, target, probe, stop.Token);
        probe.Record($"actor={actor.ActorId} preflight start {Snapshot(source, target)}");
        var relocated = await runtime.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                Deadline = Limit,
            }
        );
        probe.Record($"response {relocated.Outcome}, {relocated.Reason}");
        stop.Cancel();
        await Task.WhenAll(observation, peers);
        if (
            relocated.Outcome != ZLinkFrameworkRelocationOutcome.Relocated
            || relocated.Reason != ZLinkFrameworkRelocationReason.None
        )
            Assert.Fail(
                $"Expected (Relocated, None). {Snapshot(source, target)}{Environment.NewLine}{probe.Timeline}"
            );

        try
        {
            var actorState = await target
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actor.ActorId, new GetActorState())
                .Timeout(Limit)
                .Async<StateReply>();
            Assert.Equal(new StateReply("target", "standalone-state"), actorState);
        }
        catch (Exception error)
        {
            Assert.Fail(
                $"actor={actor.ActorId} {Snapshot(source, target)}{Environment.NewLine}{probe.Timeline}{Environment.NewLine}{error}"
            );
        }
    }

    [Fact]
    public async Task Remote_actor_join_to_user_spot_succeeds_without_relocation_store()
    {
        var locationStore = new ZLinkInMemoryProviderLocationStore();
        var probe = new Probe();
        await using var source = await StartHostAsync(
            "source",
            locationStore,
            probe,
            peer: null,
            registerRoom: false
        );
        var actor = await CreateActorAsync(source);

        await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actor.ActorId, new SetActorState("moving-state"))
            .Timeout(Limit)
            .Async<Ack>();

        await using var target = await StartHostAsync(
            "target",
            locationStore,
            probe,
            peer: source,
            registerRoom: true
        );
        await WaitForPeerAsync(source, target);

        var room = await CreateSpotAsync(target);
        Assert.NotEqual(actor.NodeRid, room.NodeRid);

        await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actor.ActorId, new JoinRoom(room.SpotId))
            .Timeout(Limit)
            .Async<Ack>();
        Assert.Equal("Accepted", await probe.NextJoinAsync(actor.ActorId));

        var actorState = await target
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actor.ActorId, new GetActorState())
            .Timeout(Limit)
            .Async<StateReply>();
        Assert.Equal(new StateReply("target", "moving-state"), actorState);
    }

    private static string Snapshot(HostHandle source, HostHandle target)
    {
        static string Describe(HostHandle host)
        {
            var mesh = host.Services.GetRequiredService<IZLinkRouteMeshRuntime>().GetStatus(Mesh);
            var state = host.Services.GetRequiredService<IZLinkFrameworkRuntime>().Status.State;
            return $"{state} ReadyPeerCount={mesh.ReadyPeerCount}";
        }

        return $"source={Describe(source)} target={Describe(target)}";
    }

    private static async Task ObservePeersAsync(
        HostHandle source,
        HostHandle target,
        Probe probe,
        CancellationToken token
    )
    {
        try
        {
            var previous = Snapshot(source, target);
            while (true)
            {
                await Task.Delay(100, token);
                var current = Snapshot(source, target);
                if (current != previous)
                    probe.Record(current);
                previous = current;
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { }
    }

    private static async Task ObserveRelocationAsync(
        IZLinkFrameworkRuntime runtime,
        Probe probe,
        CancellationToken token
    )
    {
        try
        {
            await foreach (var update in runtime.ObserveAsync(token))
            {
                if (update.Status.State == ZLinkFrameworkRuntimeState.Relocating)
                {
                    probe.Record("preflight complete, Relocating observed");
                    return;
                }
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { }
    }

    private static async Task<HostHandle> StartHostAsync(
        string name,
        ZLinkInMemoryProviderLocationStore locationStore,
        Probe probe,
        HostHandle? peer,
        bool registerRoom = true
    )
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Services.AddSingleton(new NodeName(name));
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(locationStore);
            options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
            var mesh = options.AddRouteMesh(Mesh).Listen("tcp://127.0.0.1:0");
            if (peer is not null)
                mesh.PeerConnections.Connect(
                    peer.Services.GetRequiredService<IZLinkFrameworkRuntime>()
                        .GetListenerStatus(ZLinkListenerKind.RouteMesh, Mesh)
                        .Endpoint
                );
            var objects = mesh.Objects().Server();
            objects.AddEntrySpot<EntrySpot>();
            objects.AddActorFactory<MovingActor, MovingActorFactory>(
                ActorType,
                static factory => factory.PreserveStateWith<MovingActorAdapter>()
            );
            if (registerRoom)
                objects.AddSpotFactory<MovingRoom>(
                    RoomType,
                    static factory => factory.PreserveStateWith<MovingRoomAdapter>()
                );
        });
        var host = builder.Build();
        try
        {
            await host.StartAsync();
            return new HostHandle(host);
        }
        catch
        {
            host.Dispose();
            throw;
        }
    }

    private static async Task<ActorRef> CreateActorAsync(HostHandle host) =>
        Assert
            .IsType<ZLinkActorCreateResult.Created>(
                await host
                    .Services.GetRequiredService<IZLinkActorManager>()
                    .GetOrCreate($"actor:{Guid.NewGuid():N}", ActorType)
                    .InMesh(Mesh)
                    .Async()
            )
            .Actor;

    private static async Task<SpotRef> CreateSpotAsync(HostHandle host) =>
        (
            await host
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate($"room:{Guid.NewGuid():N}", RoomType)
                .InMesh(Mesh)
                .Async()
        ).Spot;

    private static async Task WaitForPeerAsync(HostHandle first, HostHandle second)
    {
        await WaitForReadyPeerAsync(first);
        await WaitForReadyPeerAsync(second);
    }

    private static async Task WaitForReadyPeerAsync(HostHandle host)
    {
        using var timeout = new CancellationTokenSource(Limit);
        await foreach (
            var update in host
                .Services.GetRequiredService<IZLinkRouteMeshRuntime>()
                .ObserveAsync(Mesh, timeout.Token)
        )
        {
            if (update.Status.ReadyPeerCount >= 1)
                return;
        }
        Assert.Fail("Peer did not become ready before timeout.");
    }

    private sealed class HostHandle(IHost host) : IAsyncDisposable
    {
        public IServiceProvider Services => host.Services;

        public async ValueTask DisposeAsync()
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    public sealed record NodeName(string Value);

    public sealed class Probe
    {
        private readonly ConcurrentQueue<string> _events = new();

        public void Record(string step) => _events.Enqueue($"{DateTimeOffset.UtcNow:O} {step}");

        public string Timeline => string.Join(Environment.NewLine, _events);

        private readonly ConcurrentDictionary<string, Channel<string>> _joins = new(
            StringComparer.Ordinal
        );

        public void RecordJoin(string actorId, ZLinkActorJoinCompletion completion)
        {
            var channel = _joins.GetOrAdd(actorId, static _ => Channel.CreateUnbounded<string>());
            channel.Writer.TryWrite(
                completion switch
                {
                    ZLinkActorJoinCompletion.Accepted => "Accepted",
                    ZLinkActorJoinCompletion.Rejected rejected => $"Rejected:{rejected}",
                    _ => completion.GetType().Name,
                }
            );
        }

        public Task<string> NextJoinAsync(string actorId) =>
            _joins
                .GetOrAdd(actorId, static _ => Channel.CreateUnbounded<string>())
                .Reader.ReadAsync()
                .AsTask()
                .WaitAsync(Limit);
    }

    public sealed record SetActorState(string Value);

    public sealed record GetActorState();

    public sealed record SetRoomState(string Value);

    public sealed record GetRoomState();

    public sealed record JoinRoom(string SpotId);

    public sealed record Ack(string Value);

    public sealed record StateReply(string Node, string Value);

    public sealed class MovingActor(IZLinkActorContext context, Probe probe) : IZLinkActor
    {
        public Probe Trace => probe;

        public IZLinkActorContext Context { get; } = context;

        public string State { get; set; } = string.Empty;

        public ValueTask OnJoinCompletedAsync(
            ZLinkActorJoinCompletion completion,
            CancellationToken cancellationToken
        )
        {
            probe.RecordJoin(Context.ActorId, completion);
            return ValueTask.CompletedTask;
        }
    }

    public sealed class MovingActorFactory(Probe probe) : IZLinkActorFactory<MovingActor>
    {
        public ValueTask<MovingActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken = default
        ) => ValueTask.FromResult(new MovingActor(context, probe));

        async ValueTask<IZLinkActor> IZLinkActorFactory.CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken
        ) => await CreateAsync(context, cancellationToken);
    }

    public sealed class MovingActorAdapter : IZLinkActorRelocationAdapter<MovingActor>
    {
        public ValueTask<byte[]> CaptureAsync(
            MovingActor actor,
            CancellationToken cancellationToken
        )
        {
            actor.Trace.Record("source CaptureAsync enter");
            var payload = System.Text.Encoding.UTF8.GetBytes(actor.State);
            actor.Trace.Record("source CaptureAsync exit, handoff pending");
            return ValueTask.FromResult(payload);
        }

        public ValueTask RestoreAsync(
            MovingActor actor,
            ReadOnlyMemory<byte> payload,
            CancellationToken cancellationToken
        )
        {
            actor.Trace.Record("target RestoreAsync enter");
            actor.State = System.Text.Encoding.UTF8.GetString(payload.Span);
            actor.Trace.Record("target RestoreAsync exit");
            return ValueTask.CompletedTask;
        }
    }

    public sealed class MovingRoomAdapter : IZLinkSpotRelocationAdapter<MovingRoom>
    {
        public ValueTask<byte[]> CaptureAsync(
            MovingRoom spot,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(System.Text.Encoding.UTF8.GetBytes(spot.State));

        public ValueTask RestoreAsync(
            MovingRoom spot,
            ReadOnlyMemory<byte> payload,
            CancellationToken cancellationToken
        )
        {
            spot.State = System.Text.Encoding.UTF8.GetString(payload.Span);
            return ValueTask.CompletedTask;
        }
    }

    public sealed class EntrySpot(IZLinkEntrySpotContext context, NodeName node)
        : IZLinkEntrySpot<MovingActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public string Node { get; } = node.Value;

        public void Configure()
        {
            Context.Handlers.AddActorPacket<EntrySetActorStateHandler, MovingActor>();
            Context.Handlers.AddActorPacket<EntryGetActorStateHandler, MovingActor>();
            Context.Handlers.AddActorPacket<EntryJoinRoomHandler, MovingActor>();
        }

        public ValueTask OnJoinedActorAsync(MovingActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectActorAsync(MovingActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(MovingActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    public sealed class MovingRoom(IZLinkSpotContext context, NodeName node)
        : IZLinkSpot<MovingActor>
    {
        public IZLinkSpotContext Context { get; } = context;

        public string Node { get; } = node.Value;

        public string State { get; set; } = string.Empty;

        public void Configure()
        {
            Context.Handlers.AddPacket<RoomSetStateHandler>();
            Context.Handlers.AddPacket<RoomGetStateHandler>();
            Context.Handlers.AddActorPacket<RoomSetActorStateHandler, MovingActor>();
            Context.Handlers.AddActorPacket<RoomGetActorStateHandler, MovingActor>();
        }

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public ValueTask OnJoinedActorAsync(MovingActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectActorAsync(MovingActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(MovingActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    public sealed class EntrySetActorStateHandler
        : IZLinkEntrySpotActorRequestHandler<EntrySpot, MovingActor, SetActorState, Ack>
    {
        public ValueTask<Ack> HandleAsync(
            EntrySpot spot,
            MovingActor actor,
            IZLinkMessageContext context,
            SetActorState request,
            CancellationToken cancellationToken
        )
        {
            actor.State = request.Value;
            return ValueTask.FromResult(new Ack("ok"));
        }
    }

    public sealed class EntryGetActorStateHandler
        : IZLinkEntrySpotActorRequestHandler<EntrySpot, MovingActor, GetActorState, StateReply>
    {
        public ValueTask<StateReply> HandleAsync(
            EntrySpot spot,
            MovingActor actor,
            IZLinkMessageContext context,
            GetActorState request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new StateReply(spot.Node, actor.State));
    }

    public sealed class EntryJoinRoomHandler
        : IZLinkEntrySpotActorRequestHandler<EntrySpot, MovingActor, JoinRoom, Ack>
    {
        public ValueTask<Ack> HandleAsync(
            EntrySpot spot,
            MovingActor actor,
            IZLinkMessageContext context,
            JoinRoom request,
            CancellationToken cancellationToken
        )
        {
            actor.Context.JoinSpot(request.SpotId).Timeout(Limit).Defer();
            return ValueTask.FromResult(new Ack("ok"));
        }
    }

    public sealed class RoomSetStateHandler
        : IZLinkSpotRequestHandler<MovingRoom, SetRoomState, Ack>
    {
        public ValueTask<Ack> HandleAsync(
            MovingRoom spot,
            IZLinkMessageContext context,
            SetRoomState request,
            CancellationToken cancellationToken
        )
        {
            spot.State = request.Value;
            return ValueTask.FromResult(new Ack("ok"));
        }
    }

    public sealed class RoomGetStateHandler
        : IZLinkSpotRequestHandler<MovingRoom, GetRoomState, StateReply>
    {
        public ValueTask<StateReply> HandleAsync(
            MovingRoom spot,
            IZLinkMessageContext context,
            GetRoomState request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new StateReply(spot.Node, spot.State));
    }

    public sealed class RoomSetActorStateHandler
        : IZLinkSpotActorRequestHandler<MovingRoom, MovingActor, SetActorState, Ack>
    {
        public ValueTask<Ack> HandleAsync(
            MovingRoom spot,
            MovingActor actor,
            IZLinkMessageContext context,
            SetActorState request,
            CancellationToken cancellationToken
        )
        {
            actor.State = request.Value;
            return ValueTask.FromResult(new Ack("ok"));
        }
    }

    public sealed class RoomGetActorStateHandler
        : IZLinkSpotActorRequestHandler<MovingRoom, MovingActor, GetActorState, StateReply>
    {
        public ValueTask<StateReply> HandleAsync(
            MovingRoom spot,
            MovingActor actor,
            IZLinkMessageContext context,
            GetActorState request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new StateReply(spot.Node, actor.State));
    }
}
