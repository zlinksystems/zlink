using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests.ActorLeaveStoreFailure;

/// <summary>
/// Actor membership §4: a leave commits to the Location Store before the runtime changes. When one
/// write fails, the Store and the runtime still name the same Spot, whether or not it was applied.
/// </summary>
public sealed class ActorLeaveStoreFailureTests
{
    private const string InRoom = "member=1 context=room handledBy=room store=User:room";
    private const string InEntry = "member=0 context=entry handledBy=entry store=Entry";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(20);

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public async Task Failed_write_that_was_not_applied_keeps_the_actor_in_the_room(
        ZLinkUserSpotExecutionMode mode
    )
    {
        await using var scene = await Scene.StartAsync(mode);
        scene.FailNextActorWrite(applied: false);

        Assert.Equal(
            nameof(ZLinkFrameworkErrorKind.Unavailable),
            await scene.LeaveInHandlerAsync()
        );

        Assert.Equal(1, scene.StoreFailures);
        Assert.Equal(InRoom, await scene.ObserveAsync());
        Assert.Empty(scene.Probe.Moves);
        await scene.LeaveFromOutsideAsync();
        await scene.AssertLeftOnceAsync();
        await scene.JoinRoomAsync();
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public async Task Failed_write_that_was_applied_completes_the_leave(
        ZLinkUserSpotExecutionMode mode
    )
    {
        await using var scene = await Scene.StartAsync(mode);
        scene.FailNextActorWrite(applied: true);

        Assert.Equal("ok", await scene.LeaveInHandlerAsync());

        Assert.Equal(1, scene.StoreFailures);
        await scene.AssertLeftOnceAsync();
        await scene.JoinRoomAsync();
    }

    /// <summary>The Join deadline passes after the Store applied the write and before it answers.</summary>
    [Fact]
    public async Task Join_that_the_store_committed_is_accepted_after_its_deadline()
    {
        await using var scene = await Scene.StartAsync(ZLinkUserSpotExecutionMode.SpotWide);
        Assert.Equal("ok", await scene.LeaveInHandlerAsync());
        scene.Probe.JoinCompletions.Clear();
        scene.FailNextActorWrite(applied: true, untilCanceled: true);

        await scene.JoinRoomAsync(TimeSpan.FromSeconds(1));

        Assert.Equal(1, scene.StoreFailures);
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
            Assert.Single(scene.Probe.JoinCompletions)
        );
    }

    [Fact]
    public async Task Leave_of_an_actor_that_already_left_changes_nothing()
    {
        await using var scene = await Scene.StartAsync(ZLinkUserSpotExecutionMode.SpotWide);
        Assert.Equal("ok", await scene.LeaveInHandlerAsync());
        await scene.AssertLeftOnceAsync();

        await scene.LeaveFromOutsideAsync();

        await scene.AssertLeftOnceAsync();
        await scene.JoinRoomAsync();
    }

    private sealed class Scene(IHost app, FaultStore store, LeaveProbe probe) : IAsyncDisposable
    {
        private readonly string _room = "leave-room:" + Guid.NewGuid();
        private readonly string _actor = "leave-actor:" + Guid.NewGuid();

        public LeaveProbe Probe { get; } = probe;

        public int StoreFailures => store.Failures;

        public static async Task<Scene> StartAsync(ZLinkUserSpotExecutionMode mode)
        {
            var store = new FaultStore(new ZLinkInMemoryProviderLocationStore());
            var probe = new LeaveProbe();
            var builder = Host.CreateApplicationBuilder();
            builder.Services.AddSingleton(probe);
            builder.Services.AddZLinkFramework(o =>
            {
                o.DisableImplicitHandlerAutoRegistration();
                o.AddLocationStore(store);
                o.AddRelocationStore(new SynchronizedRelocationStore());
                var objects = o.AddRouteMesh("leave")
                    .Listen("tcp://127.0.0.1:0")
                    .Objects()
                    .Server();
                objects.AddEntrySpot<LEntry>();
                objects.AddActorFactory<LActor, LFactory>("actor", f => f.RecreateOnRelocation());
                objects.AddSpotFactory<LRoom>(
                    "room",
                    f => f.ExecutionMode(mode).RecreateOnRelocation()
                );
            });
            var app = builder.Build();
            await app.StartAsync();
            var scene = new Scene(app, store, probe);
            await app
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate(scene._room, "room")
                .InMesh("leave")
                .Async();
            await app
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(scene._actor, "actor")
                .InMesh("leave")
                .Async();
            await scene.JoinRoomAsync();
            return scene;
        }

        public void FailNextActorWrite(bool applied, bool untilCanceled = false) =>
            store.Arm(
                ZLinkProviderLocationRepository.AuthorityMetaKey(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(_actor)
                ),
                applied,
                untilCanceled
            );

        public Task<string> LeaveInHandlerAsync() => RequestAsync(new LLeave());

        public Task LeaveFromOutsideAsync() =>
            Probe.Room!.Context.LeaveActorAsync(Probe.Actor!).AsTask().WaitAsync(Limit);

        public async Task JoinRoomAsync(TimeSpan? timeout = null)
        {
            Assert.Equal("ok", await RequestAsync(new LJoin(_room, timeout ?? Limit)));
            Assert.Equal(InRoom, await ObserveAsync());
        }

        public async Task AssertLeftOnceAsync()
        {
            Assert.Equal(InEntry, await ObserveAsync());
            using var limit = new CancellationTokenSource(Limit);
            while (!Probe.Moves.Contains("room-left"))
                await Task.Delay(5, limit.Token);
            Assert.Equal(["entry-joined", "room-left"], Probe.Moves);
        }

        /// <summary>
        /// Where the runtime, the Actor context, the dispatch and the Store place the Actor.
        /// </summary>
        public async Task<string> ObserveAsync()
        {
            var handledBy = await RequestAsync(new LWhere());
            var activation = app
                .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                .GetMeshNodeRuntime("leave")
                .Spots.Single(item => item.SpotId == _room);
            var read = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await app
                    .Services.GetRequiredService<ZLinkLocationRuntime>()
                    .Store.ReadAuthorityAsync(
                        ZLinkActorAuthorityPayloadCodec.AuthorityKey(_actor),
                        CancellationToken.None
                    )
            );
            Assert.True(
                ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                    read.Snapshot.Payload.Span,
                    out var payload
                )
            );
            var stored =
                payload.CurrentSpotKind == ZLinkSpotKind.User
                    ? "User:" + (payload.CurrentSpotId == _room ? "room" : "other")
                    : payload.CurrentSpotKind.ToString();
            var context = Probe.Actor!.Context.SpotId == _room ? "room" : "entry";
            return $"member={activation.JoinedActorCount} context={context} handledBy={handledBy} store={stored}";
        }

        private async Task<string> RequestAsync<TRequest>(TRequest request)
            where TRequest : notnull =>
            (
                await app
                    .Services.GetRequiredService<IZLinkActorClient>()
                    .RequestToActor(_actor, request)
                    .Async<LReply>()
                    .AsTask()
                    .WaitAsync(Limit)
            ).Text;

        public async ValueTask DisposeAsync()
        {
            await app.StopAsync();
            app.Dispose();
        }
    }

    private sealed class FaultStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        private ZLinkStoreKey _key;
        private bool _applied;
        private bool _untilCanceled;
        private int _armed;
        private int _failures;

        public int Failures => Volatile.Read(ref _failures);

        /// <summary>Fails the next write of a record, after applying it or without.</summary>
        public void Arm(ZLinkStoreKey key, bool applied, bool untilCanceled)
        {
            _key = key;
            _applied = applied;
            _untilCanceled = untilCanceled;
            Volatile.Write(ref _armed, 1);
        }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var fails =
                Volatile.Read(ref _armed) != 0
                && request.Mutations.Any(item =>
                    item is ZLinkStoreMutation.Put put && put.Key == _key
                )
                && Interlocked.Exchange(ref _armed, 0) != 0;
            if (!fails)
                return await inner.WriteAsync(request, cancellationToken);
            Interlocked.Increment(ref _failures);
            if (_applied)
                await inner.WriteAsync(request, cancellationToken);
            if (_untilCanceled)
                await Task.Delay(Limit, cancellationToken);
            throw new IOException("Controlled Store failure.");
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }
}

public sealed record LJoin(string Room, TimeSpan Timeout);

public sealed record LLeave;

public sealed record LWhere;

public sealed record LReply(string Text);

public sealed class LeaveProbe
{
    public LActor? Actor { get; set; }
    public LRoom? Room { get; set; }

    /// <summary>The callbacks of a move from the room to the Entry Spot, in order.</summary>
    public ConcurrentQueue<string> Moves { get; } = new();

    public ConcurrentQueue<ZLinkActorJoinCompletion> JoinCompletions { get; } = new();
}

public sealed class LActor(IZLinkActorContext context, LeaveProbe probe) : IZLinkActor
{
    public IZLinkActorContext Context { get; } = context;

    public ValueTask OnJoinCompletedAsync(ZLinkActorJoinCompletion completion, CancellationToken ct)
    {
        probe.JoinCompletions.Enqueue(completion);
        return ValueTask.CompletedTask;
    }
}

public sealed class LFactory(LeaveProbe probe) : IZLinkActorFactory<LActor>
{
    public ValueTask<LActor> CreateAsync(IZLinkActorContext context, CancellationToken ct = default)
    {
        probe.Actor = new LActor(context, probe);
        return ValueTask.FromResult(probe.Actor);
    }

    async ValueTask<IZLinkActor> IZLinkActorFactory.CreateAsync(
        IZLinkActorContext context,
        CancellationToken ct
    ) => await CreateAsync(context, ct);
}

public sealed class LEntry(IZLinkEntrySpotContext context, LeaveProbe probe)
    : IZLinkEntrySpot<LActor>
{
    public IZLinkEntrySpotContext Context { get; } = context;

    public void Configure()
    {
        Context.Handlers.AddActorPacket<LJoinHandler, LActor>();
        Context.Handlers.AddActorPacket<LEntryWhereHandler, LActor>();
    }

    public ValueTask OnJoinedActorAsync(LActor actor, CancellationToken ct)
    {
        probe.Moves.Enqueue("entry-joined");
        return ValueTask.CompletedTask;
    }

    public ValueTask OnDisconnectActorAsync(LActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(LActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;
}

public sealed class LJoinHandler : IZLinkEntrySpotActorRequestHandler<LEntry, LActor, LJoin, LReply>
{
    public ValueTask<LReply> HandleAsync(
        LEntry spot,
        LActor actor,
        IZLinkMessageContext context,
        LJoin request,
        CancellationToken ct
    )
    {
        actor.Context.JoinSpot(request.Room).Timeout(request.Timeout).Defer();
        return ValueTask.FromResult(new LReply("ok"));
    }
}

public sealed class LEntryWhereHandler
    : IZLinkEntrySpotActorRequestHandler<LEntry, LActor, LWhere, LReply>
{
    public ValueTask<LReply> HandleAsync(
        LEntry spot,
        LActor actor,
        IZLinkMessageContext context,
        LWhere request,
        CancellationToken ct
    ) => ValueTask.FromResult(new LReply("entry"));
}

public sealed class LRoom : IZLinkSpot<LActor>
{
    private readonly LeaveProbe _probe;

    public LRoom(IZLinkSpotContext context, LeaveProbe probe)
    {
        Context = context;
        _probe = probe;
        probe.Room = this;
    }

    public IZLinkSpotContext Context { get; }

    public void Configure()
    {
        Context.Handlers.AddActorPacket<LRoomWhereHandler, LActor>();
        Context.Handlers.AddActorPacket<LLeaveHandler, LActor>();
    }

    public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actor,
        ZLinkMessage request,
        CancellationToken ct
    ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

    public ValueTask OnJoinedActorAsync(LActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnDisconnectActorAsync(LActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(LActor actor, CancellationToken ct)
    {
        _probe.Moves.Enqueue("room-left");
        return ValueTask.CompletedTask;
    }
}

public sealed class LRoomWhereHandler : IZLinkSpotActorRequestHandler<LRoom, LActor, LWhere, LReply>
{
    public ValueTask<LReply> HandleAsync(
        LRoom spot,
        LActor actor,
        IZLinkMessageContext context,
        LWhere request,
        CancellationToken ct
    ) => ValueTask.FromResult(new LReply("room"));
}

public sealed class LLeaveHandler : IZLinkSpotActorRequestHandler<LRoom, LActor, LLeave, LReply>
{
    public async ValueTask<LReply> HandleAsync(
        LRoom spot,
        LActor actor,
        IZLinkMessageContext context,
        LLeave request,
        CancellationToken ct
    )
    {
        try
        {
            await spot.Context.LeaveActorAsync(actor, ct);
            return new LReply("ok");
        }
        catch (ZLinkFrameworkException error)
        {
            return new LReply(error.Kind.ToString());
        }
    }
}
