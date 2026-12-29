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
using Zlink.Framework.Runtime.Streams;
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
    public async Task Membership_wait_cancellation(ZLinkUserSpotExecutionMode mode)
    {
        await using var scene = await Scene.StartAsync(mode);
        using var cancellation = new CancellationTokenSource();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        scene.HoldNextWrite(async () =>
        {
            started.SetResult();
            await release.Task;
        });
        try
        {
            var leaving = scene
                .Probe.Room!.Context.LeaveActorAsync(scene.Probe.Actor!, cancellation.Token)
                .AsTask();
            await started.Task.WaitAsync(Limit);
            Assert.False(leaving.IsCompleted);
            cancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => leaving.WaitAsync(Limit));
            Assert.NotNull(scene.Probe.Actor!.Context.SpotId);
        }
        finally
        {
            release.TrySetResult();
        }
        await scene.Probe.EntryStarted.Task.WaitAsync(Limit);
        await scene.AssertLeftOnceAsync();
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public async Task Lifecycle_member_selection(ZLinkUserSpotExecutionMode mode)
    {
        await using var scene = await Scene.StartAsync(mode);
        var original = scene.Probe.Actor!;
        scene.Probe.LeavingMember = original;
        scene.Probe.JoinCompletions.Clear();
        await scene.JoinOtherAsync();
        await scene.Probe.JoinCompleted.Task.WaitAsync(Limit);
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
            Assert.Single(scene.Probe.JoinCompletions)
        );
        Assert.Null(original.Context.SpotId);
        Assert.NotNull(scene.Probe.Actor!.Context.SpotId);
        await scene.Probe.RoomLeft.Task.WaitAsync(Limit);
        Assert.Equal(["entry-joined", "room-left"], scene.Probe.Moves);
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public async Task Membership_admission(ZLinkUserSpotExecutionMode mode)
    {
        await using var scene = await Scene.StartAsync(mode);
        await scene.CreateOtherRoomAsync();
        var state = scene.ActorState;
        state.ReserveMembershipTransition();
        try
        {
            var busy = await Assert.ThrowsAsync<ZLinkFrameworkException>(
                scene.LeaveFromOutsideAsync
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, busy.Kind);
        }
        finally
        {
            state.ReleaseMembershipTransition();
        }
        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(scene.LeaveFromOutsideAsync);
        Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
        state.ReserveMembershipTransition();
        state.ReleaseMembershipTransition();
        Assert.Equal(InRoom, await scene.ObserveAsync());
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public async Task Source_membership_and_closing(ZLinkUserSpotExecutionMode mode)
    {
        await using var scene = await Scene.StartAsync(mode);
        var room = scene.Probe.Room!;
        await scene.CreateOtherRoomAsync();
        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(scene.LeaveFromOutsideAsync);
        Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
        Assert.Equal(InRoom, await scene.ObserveAsync());
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        scene.Probe.EntryRelease = release.Task;
        try
        {
            await room.Context.LeaveActorAsync(scene.Probe.Actor!).AsTask().WaitAsync(Limit);
            var closing = scene.CloseRoomAsync();
            await scene.Probe.EntryStarted.Task.WaitAsync(Limit);
            release.SetResult();
            Assert.True(await closing.WaitAsync(Limit));
            Assert.Equal(["entry-joined", "room-left", "closing"], scene.Probe.Moves);
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public async Task Session_membership_result(ZLinkUserSpotExecutionMode mode)
    {
        await using var scene = await Scene.StartAsync(mode);
        await using var dispatch = ZLinkBoundSessionDispatchScope.Enter(
            scene.Probe.Actor!.Context.ActorId
        );
        await scene.LeaveFromOutsideAsync();
        Assert.Null(scene.Probe.Actor.Context.SpotId);
        await scene.AssertLeftOnceAsync();
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public async Task Lifecycle_membership_completion(ZLinkUserSpotExecutionMode mode)
    {
        await using var scene = await Scene.StartAsync(mode);
        await scene.LeaveFromOutsideAsync();
        await scene.AssertLeftOnceAsync();
        scene.Probe.JoinCompletions.Clear();
        scene.Probe.Moves.Clear();
        scene.Probe.RoomLeft = new(TaskCreationOptions.RunContinuationsAsynchronously);
        scene.Probe.LeaveWhenJoined = true;
        await scene.SubmitJoinAsync(Limit);
        await scene.Probe.JoinCompleted.Task.WaitAsync(Limit);
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
            Assert.Single(scene.Probe.JoinCompletions)
        );
        await scene.AssertLeftOnceAsync();
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public async Task Entry_membership_callbacks(ZLinkUserSpotExecutionMode mode)
    {
        await using var scene = await Scene.StartAsync(mode);
        await scene.Probe.EntryLeft.Task.WaitAsync(Limit);
        scene.Probe.EntryLeft = new(TaskCreationOptions.RunContinuationsAsynchronously);
        scene.Probe.EntryEvents.Clear();
        await scene.LeaveFromOutsideAsync();
        await scene.JoinRoomAsync();
        await scene.Probe.EntryLeft.Task.WaitAsync(Limit);
        Assert.Equal(["joined", "left"], scene.Probe.EntryEvents);
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public async Task Source_application_turn(ZLinkUserSpotExecutionMode mode)
    {
        await using var scene = await Scene.StartAsync(mode);
        scene.Probe.RequestSource = scene.RequestSourceAsync;
        await scene.LeaveFromOutsideAsync();
        await scene.AssertLeftOnceAsync();
        Assert.Equal("source", await scene.Probe.SourceReply.Task.WaitAsync(Limit));
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public async Task Leave_completion_follows_membership_section_4_1(
        ZLinkUserSpotExecutionMode mode
    )
    {
        await using var scene = await Scene.StartAsync(mode);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        scene.Probe.EntryRelease = release.Task;
        try
        {
            var leaving = scene.LeaveInHandlerAsync();
            await scene.Probe.EntryStarted.Task.WaitAsync(Limit);
            await scene.Probe.LeaveReturned.Task.WaitAsync(Limit);
            Assert.False(release.Task.IsCompleted);
            release.SetResult();
            Assert.Equal("ok", await leaving);
            await scene.AssertLeftOnceAsync();
        }
        finally
        {
            release.TrySetResult();
        }
    }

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
            scene._roomRef = (
                await app
                    .Services.GetRequiredService<IZLinkSpotManager>()
                    .GetOrCreate(scene._room, "room")
                    .InMesh("leave")
                    .Async()
            ).Spot;
            await app
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(scene._actor, "actor")
                .InMesh("leave")
                .Async();
            await scene.JoinRoomAsync();
            return scene;
        }

        public ZLinkActorRuntimeState ActorState =>
            app.Services.GetRequiredService<ZLinkFrameworkRuntime>().GetOrCreateActorState(_actor);

        private SpotRef _roomRef;

        public Task<bool> CloseRoomAsync() =>
            app.Services.GetRequiredService<IZLinkSpotManager>().CloseAsync(_roomRef).AsTask();

        public async Task JoinOtherAsync()
        {
            var id = _actor + "-other";
            await app
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(id, "actor")
                .InMesh("leave")
                .Async();
            var reply = await app
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(id, new LJoin(_room, Limit))
                .Async<LReply>();
            Assert.Equal("ok", reply.Text);
        }

        public async Task CreateOtherRoomAsync() =>
            await app
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate(_room + "-other", "room")
                .InMesh("leave")
                .Async();

        public void HoldNextWrite(Func<Task> hold)
        {
            store.Hold = hold;
            FailNextActorWrite(false);
        }

        public void FailNextActorWrite(bool applied, bool untilCanceled = false) =>
            store.Arm(
                ZLinkProviderLocationRepository.AuthorityMetaKey(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(_actor)
                ),
                applied,
                untilCanceled
            );

        public async Task<string> RequestSourceAsync() =>
            (
                await app
                    .Services.GetRequiredService<IZLinkSpotClient>()
                    .RequestToSpot(_room, new LSource())
                    .Timeout(Limit)
                    .Async<LReply>()
            ).Text;

        public Task<string> LeaveInHandlerAsync() => RequestAsync(new LLeave());

        public Task LeaveFromOutsideAsync() =>
            Probe.Room!.Context.LeaveActorAsync(Probe.Actor!).AsTask().WaitAsync(Limit);

        public async Task SubmitJoinAsync(TimeSpan timeout) =>
            Assert.Equal("ok", await RequestAsync(new LJoin(_room, timeout)));

        public async Task JoinRoomAsync(TimeSpan? timeout = null)
        {
            await SubmitJoinAsync(timeout ?? Limit);
            Assert.Equal(InRoom, await ObserveAsync());
        }

        public async Task AssertLeftOnceAsync()
        {
            Assert.Equal(InEntry, await ObserveAsync());
            await Probe.RoomLeft.Task.WaitAsync(Limit);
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

        public Func<Task>? Hold { get; set; }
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
            if (Hold is { } hold)
            {
                await hold();
                return await inner.WriteAsync(request, cancellationToken);
            }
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

public sealed record LSource;

public sealed class LSourceHandler : IZLinkSpotRequestHandler<LRoom, LSource, LReply>
{
    public ValueTask<LReply> HandleAsync(
        LRoom spot,
        IZLinkMessageContext context,
        LSource request,
        CancellationToken ct
    ) => ValueTask.FromResult(new LReply("source"));
}

public sealed record LReply(string Text);

public sealed class LeaveProbe
{
    public Func<Task<string>>? RequestSource { get; set; }
    public TaskCompletionSource<string> SourceReply { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public LActor? LeavingMember { get; set; }
    public TaskCompletionSource RoomLeft { get; set; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public bool LeaveWhenJoined { get; set; }
    public ConcurrentQueue<string> EntryEvents { get; } = new();
    public TaskCompletionSource EntryLeft { get; set; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource JoinCompleted { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource EntryStarted { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource LeaveReturned { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public Task EntryRelease { get; set; } = Task.CompletedTask;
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
        if (probe.LeaveWhenJoined || probe.LeavingMember != null)
            probe.JoinCompleted.TrySetResult();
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

    public async ValueTask OnJoinedActorAsync(LActor actor, CancellationToken ct)
    {
        probe.Moves.Enqueue("entry-joined");
        probe.EntryEvents.Enqueue("joined");
        probe.EntryStarted.TrySetResult();
        if (probe.RequestSource is { } request)
            probe.SourceReply.TrySetResult(await request());
        await probe.EntryRelease;
    }

    public ValueTask OnDisconnectActorAsync(LActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(LActor actor, CancellationToken ct)
    {
        probe.EntryEvents.Enqueue("left");
        probe.EntryLeft.TrySetResult();
        return ValueTask.CompletedTask;
    }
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
        Context.Handlers.AddPacket<LSourceHandler>();
        Context.Handlers.AddActorPacket<LRoomWhereHandler, LActor>();
        Context.Handlers.AddActorPacket<LLeaveHandler, LActor>();
    }

    public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actor,
        ZLinkMessage request,
        CancellationToken ct
    ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

    public ValueTask OnJoinedActorAsync(LActor actor, CancellationToken ct) =>
        _probe.LeavingMember is { } member ? Context.LeaveActorAsync(member, ct)
        : _probe.LeaveWhenJoined ? Context.LeaveActorAsync(actor, ct)
        : ValueTask.CompletedTask;

    public ValueTask OnDisconnectActorAsync(LActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnClosingAsync(ZLinkSpotClosingContext context, CancellationToken ct)
    {
        _probe.Moves.Enqueue("closing");
        return ValueTask.CompletedTask;
    }

    public ValueTask OnLeaveActorAsync(LActor actor, CancellationToken ct)
    {
        _probe.Moves.Enqueue("room-left");
        _probe.RoomLeft.TrySetResult();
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

public sealed class LLeaveHandler(LeaveProbe probe)
    : IZLinkSpotActorRequestHandler<LRoom, LActor, LLeave, LReply>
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
            probe.LeaveReturned.TrySetResult();
            return new LReply("ok");
        }
        catch (ZLinkFrameworkException error)
        {
            return new LReply(error.Kind.ToString());
        }
    }
}
