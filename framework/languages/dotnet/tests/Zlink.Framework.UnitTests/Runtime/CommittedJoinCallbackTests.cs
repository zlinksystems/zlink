using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests.CommittedJoinCallback;

/// <summary>
/// Actor membership §4: OnJoinedActor runs once after the move has committed. Its exception is
/// recorded once and neither fails the move nor withholds OnLeaveActor from the source Spot.
/// </summary>
public sealed class CommittedJoinCallbackTests
{
    private const string Mesh = "committed-join";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(20);

    public enum Joined
    {
        Succeeds,
        Leave,
        Throws,

        /// <summary>Succeeds after the Join timeout.</summary>
        OutlivesTheJoinTimeout,

        /// <summary>Waits for the stop and ends as canceled.</summary>
        EndsWithTheStop,

        /// <summary>Waits for the stop and throws another exception.</summary>
        FailsDuringTheStop,
    }

    public enum Move
    {
        LeaveActor,
        JoinEntrySpot,
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, Joined.Succeeds)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, Joined.Throws)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, Joined.OutlivesTheJoinTimeout)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, Joined.Succeeds)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, Joined.Throws)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, Joined.OutlivesTheJoinTimeout)]
    public async Task User_spot_callback_does_not_change_the_committed_join(
        ZLinkUserSpotExecutionMode mode,
        Joined joined
    )
    {
        var probe = new JoinProbe { RoomJoined = joined };
        using var app = BuildHost(probe, "only", mode: mode);
        await app.StartAsync();
        probe.Observe(app);
        try
        {
            var actor = await CreateActorAsync(app);
            await JoinRoomAsync(app, actor, await CreateRoomAsync(app));

            Assert.Equal("Accepted", await probe.NextCompletionAsync());
            await probe.WaitForAsync("only:entry-left");
            Assert.Equal("room", await WhereAsync(app, actor));
            Assert.Equal(1, probe.Count("only:room-joined"));
            Assert.Equal(1, probe.Count("only:entry-left"));
            var recorded = joined == Joined.Throws ? 1 : 0;
            probe.AssertFailures(recorded);
        }
        finally
        {
            await app.StopAsync();
        }
    }

    [Theory]
    [InlineData(Move.LeaveActor, false)]
    [InlineData(Move.LeaveActor, true)]
    [InlineData(Move.JoinEntrySpot, false)]
    [InlineData(Move.JoinEntrySpot, true)]
    public async Task Entry_spot_callback_does_not_change_the_committed_move(Move move, bool throws)
    {
        var probe = new JoinProbe { EntryJoined = throws ? Joined.Throws : Joined.Succeeds };
        using var app = BuildHost(probe, "only");
        await app.StartAsync();
        probe.Observe(app);
        try
        {
            var actor = await CreateActorAsync(app);
            await JoinRoomAsync(app, actor, await CreateRoomAsync(app));
            Assert.Equal("Accepted", await probe.NextCompletionAsync());

            Assert.Equal("ok", await LeaveAsync(app, actor, move));
            if (move == Move.JoinEntrySpot)
                Assert.Equal("Accepted", await probe.NextCompletionAsync());

            await probe.WaitForAsync("only:room-left");
            Assert.Equal("entry:only", await WhereAsync(app, actor));
            Assert.Equal(
                ["only:entry-joined", "only:room-left"],
                probe.Timeline.Where(static item => item is "only:entry-joined" or "only:room-left")
            );
            var recorded = throws ? 1 : 0;
            probe.AssertFailures(recorded);
        }
        finally
        {
            await app.StopAsync();
        }
    }

    [Fact]
    public Task DeferredJoin_RemoteRoomCanReturnActorDuringJoinedCallback() =>
        ReturnFromRemoteRoomAsync(ZLinkUserSpotExecutionMode.SpotWide, yieldAfterLeave: false);

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public Task RemoteRoomLeaveWaitsForJoinedCallbackAfterEntryJoined(
        ZLinkUserSpotExecutionMode mode
    ) => ReturnFromRemoteRoomAsync(mode, yieldAfterLeave: true);

    private static async Task ReturnFromRemoteRoomAsync(
        ZLinkUserSpotExecutionMode mode,
        bool yieldAfterLeave
    )
    {
        var probe = new JoinProbe { RoomJoined = Joined.Leave, JoinTimeout = Limit };
        var stores = new ZLinkInMemoryProviderLocationStore();
        using var source = BuildHost(probe, "source", stores, registerRoom: false);
        await source.StartAsync();
        probe.Observe(source);
        var actor = await CreateActorAsync(source);
        Assert.Equal("entry:source", await WhereAsync(source, actor));
        using var target = BuildHost(
            probe,
            "target",
            stores,
            peer: source,
            mode: mode,
            registerRoom: true
        );
        await target.StartAsync();
        probe.Observe(target);
        try
        {
            using var ready = new CancellationTokenSource(Limit);
            await foreach (
                var observed in source
                    .Services.GetRequiredService<IZLinkRouteMeshRuntime>()
                    .ObserveAsync(Mesh, ready.Token)
            )
                if (observed.Status.ReadyPeerCount >= 1)
                    break;

            var room = await CreateRoomAsync(target);
            if (yieldAfterLeave)
            {
                var serial = Room(target, room)._serial;
                probe.DuringRoomJoined = async () =>
                {
                    await probe.WaitForAsync("target:entry-joined");
                    // Give the Room a full application turn with OnLeaveActor already
                    // queued. Only the joined callback's lifecycle item holds it back.
                    using var timeout = new CancellationTokenSource(Limit);
                    await ZLinkSerialTurn.Current!.YieldFrameworkCallAsync(
                        ct => serial.ExecuteAsync((_, _) => ValueTask.CompletedTask, ct),
                        timeout.Token
                    );
                    probe.Record("target:joined-ending");
                };
            }
            await JoinRoomAsync(source, actor, room);
            Assert.Equal("Accepted", await probe.NextCompletionAsync());
            await probe.WaitForAsync("target:leave-ended");
            await probe.WaitForAsync("target:room-left");
            await probe.WaitForAsync("source:entry-left");
            var timeline = probe.Timeline.ToArray();
            Assert.Equal(
                ["target:room-joined", "target:leave-ended", "target:room-left"],
                timeline.Where(static item =>
                    item is "target:room-joined" or "target:leave-ended" or "target:room-left"
                )
            );
            Assert.Equal(
                ["target:entry-joined", "target:room-left"],
                timeline.Where(static item => item is "target:entry-joined" or "target:room-left")
            );
            if (yieldAfterLeave)
                Assert.Equal(
                    ["target:entry-joined", "target:joined-ending", "target:room-left"],
                    timeline.Where(static item =>
                        item
                            is "target:entry-joined"
                                or "target:joined-ending"
                                or "target:room-left"
                    )
                );
            Assert.Equal(1, probe.Count("source:entry-left"));
            Assert.True(
                Array.IndexOf(timeline, "target:leave-ended")
                    < Array.IndexOf(timeline, "source:entry-left")
            );
            Assert.Equal("entry:target", await WhereAsync(target, actor));
            probe.AssertFailures(0);
        }
        finally
        {
            await source.StopAsync();
            await target.StopAsync();
        }
        Assert.Equal(1, probe.Count("completion"));
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public async Task DeferredJoin_RemoteRoomLeaveRunsOnLeaveActorAfterJoinedCallback(
        ZLinkUserSpotExecutionMode mode
    )
    {
        var probe = new JoinProbe { RoomJoined = Joined.Leave, JoinTimeout = Limit };
        var gatedStore = new GatedWriteLocationStore(new ZLinkInMemoryProviderLocationStore());
        using var source = BuildHost(probe, "source", gatedStore, registerRoom: false);
        await source.StartAsync();
        probe.Observe(source);
        var actor = await CreateActorAsync(source);
        using var target = BuildHost(
            probe,
            "target",
            gatedStore,
            peer: source,
            mode: mode,
            registerRoom: true
        );
        await target.StartAsync();
        probe.Observe(target);
        var room = await CreateRoomAsync(target);
        var entry = target
            .Services.GetRequiredService<ZLinkFrameworkRuntime>()
            .GetSpotNodeRuntime(Mesh)
            .EntrySpotActivation!;
        var holdGateEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        probe.BeforeRoomLeave = () =>
        {
            gatedStore.ArmNextWrite(holdGateEntered.Task);
            Room(target, room)
                ._serial.Queue(
                    async (_, _) =>
                    {
                        holdGateEntered.TrySetResult();
                        await probe.WaitForAsync("target:entry-joined");
                        await entry._serial.ApplicationDrained.WaitAsync(Limit);
                    }
                );
            return Task.CompletedTask;
        };
        try
        {
            using var ready = new CancellationTokenSource(Limit);
            await foreach (
                var observed in source
                    .Services.GetRequiredService<IZLinkRouteMeshRuntime>()
                    .ObserveAsync(Mesh, ready.Token)
            )
                if (observed.Status.ReadyPeerCount >= 1)
                    break;

            await JoinRoomAsync(source, actor, room);
            Assert.Equal("Accepted", await probe.NextCompletionAsync());
            await probe.WaitForAsync("target:leave-ended");
            await probe.WaitForAsync("target:room-left");
            await probe.WaitForAsync("source:entry-left");
            var timeline = probe.Timeline.ToArray();
            Assert.Equal(
                ["target:room-joined", "target:leave-ended", "target:room-left"],
                timeline.Where(static item =>
                    item is "target:room-joined" or "target:leave-ended" or "target:room-left"
                )
            );
            Assert.Equal("entry:target", await WhereAsync(target, actor));
            probe.AssertFailures(0);
        }
        finally
        {
            await source.StopAsync();
            await target.StopAsync();
        }
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public async Task DeferredJoin_RemoteRoomNextActorMessageRunsAfterJoinedAndCompletion(
        ZLinkUserSpotExecutionMode mode
    )
    {
        var probe = new JoinProbe { JoinTimeout = Limit };
        var stores = new ZLinkInMemoryProviderLocationStore();
        using var source = BuildHost(probe, "source", stores, registerRoom: false);
        await source.StartAsync();
        probe.Observe(source);
        var actor = await CreateActorAsync(source);
        using var target = BuildHost(
            probe,
            "target",
            stores,
            peer: source,
            mode: mode,
            registerRoom: true
        );
        await target.StartAsync();
        probe.Observe(target);
        var room = await CreateRoomAsync(target);
        var appEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseApp = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var joinedEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseJoined = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        probe.DuringRoomJoined = async () =>
        {
            joinedEntered.TrySetResult();
            await releaseJoined.Task.WaitAsync(Limit);
            probe.Record("target:room-joined-ended");
        };
        try
        {
            using var ready = new CancellationTokenSource(Limit);
            await foreach (
                var observed in source
                    .Services.GetRequiredService<IZLinkRouteMeshRuntime>()
                    .ObserveAsync(Mesh, ready.Token)
            )
                if (observed.Status.ReadyPeerCount >= 1)
                    break;

            // Queue a Spot application item ahead of the Join so OnJoinedActor
            // enters the lifecycle lane while application work is pending.
            Room(target, room)
                ._serial.Queue(
                    async (_, _) =>
                    {
                        appEntered.TrySetResult();
                        await releaseApp.Task.WaitAsync(Limit);
                    }
                );
            await appEntered.Task.WaitAsync(Limit);

            var joinTask = JoinRoomAsync(source, actor, room);
            releaseApp.TrySetResult();
            await joinedEntered.Task.WaitAsync(Limit);

            var whereTask = WhereAsync(target, actor);
            releaseJoined.TrySetResult();

            await joinTask;
            Assert.Equal("Accepted", await probe.NextCompletionAsync());
            Assert.Equal("room", await whereTask);

            var timeline = probe.Timeline.ToArray();
            var joinedEnded = Array.IndexOf(timeline, "target:room-joined-ended");
            var completion = Array.IndexOf(timeline, "completion");
            var where = Array.IndexOf(timeline, "target:room-where");
            Assert.True(joinedEnded >= 0, $"Missing joined end: {string.Join(", ", timeline)}");
            Assert.True(completion >= 0, $"Missing completion: {string.Join(", ", timeline)}");
            Assert.True(where >= 0, $"Missing actor message: {string.Join(", ", timeline)}");
            Assert.True(
                joinedEnded < where && completion < where,
                $"Actor message ran too early: {string.Join(", ", timeline)}"
            );
            probe.AssertFailures(0);
        }
        finally
        {
            releaseApp.TrySetResult();
            releaseJoined.TrySetResult();
            await source.StopAsync();
            await target.StopAsync();
        }
    }

    [Fact]
    public async Task Entry_spot_callback_does_not_change_the_committed_join_to_another_node()
    {
        var probe = new JoinProbe { EntryJoined = Joined.Throws };
        var stores = new ZLinkInMemoryProviderLocationStore();
        using var source = BuildHost(probe, "source", stores);
        await source.StartAsync();
        probe.Observe(source);
        var actor = await CreateActorAsync(source);
        using var target = BuildHost(probe, "target", stores, peer: source, registerRoom: false);
        await target.StartAsync();
        probe.Observe(target);
        try
        {
            using var ready = new CancellationTokenSource(Limit);
            await foreach (
                var observed in source
                    .Services.GetRequiredService<IZLinkRouteMeshRuntime>()
                    .ObserveAsync(Mesh, ready.Token)
            )
                if (observed.Status.ReadyPeerCount >= 1)
                    break;

            // Only the source has rooms. Placement gives both Entry Spots the same weight, so repeat
            // the move until it selects the target.
            var room = await CreateRoomAsync(source);
            var moves = 0;
            while (probe.Count("target:entry-joined") == 0)
            {
                ready.Token.ThrowIfCancellationRequested();
                await JoinRoomAsync(source, actor, room);
                Assert.Equal("Accepted", await probe.NextCompletionAsync());
                Assert.Equal("ok", await LeaveAsync(source, actor, Move.JoinEntrySpot));
                Assert.Equal("Accepted", await probe.NextCompletionAsync());
                moves++;
            }

            Assert.Equal("entry:target", await WhereAsync(target, actor));
            while (probe.Count("source:room-left") < moves)
                await Task.Delay(5, ready.Token);
            Assert.Equal(1, probe.Count("target:entry-joined"));
            Assert.Equal(moves - 1, probe.Count("source:entry-joined"));
            probe.AssertFailures(moves);
        }
        finally
        {
            await target.StopAsync();
            await source.StopAsync();
        }
    }

    [Theory]
    [InlineData(Joined.EndsWithTheStop)]
    [InlineData(Joined.FailsDuringTheStop)]
    public async Task Stop_of_the_room_does_not_change_the_committed_join(Joined joined)
    {
        var probe = new JoinProbe { RoomJoined = joined };
        using var app = BuildHost(probe, "only");
        await app.StartAsync();
        probe.Observe(app);
        try
        {
            var actor = await CreateActorAsync(app);
            var room = await CreateRoomAsync(app);
            await JoinRoomAsync(app, actor, room);
            await probe.WaitForAsync("only:room-joined");
            Room(app, room).CancelActiveOperations();

            Assert.Equal("Accepted", await probe.NextCompletionAsync());
            await probe.CallbackEnded.Task.WaitAsync(Limit);
            await probe.WaitForAsync("only:entry-left");
            probe.AssertFailures(joined == Joined.FailsDuringTheStop ? 1 : 0);
        }
        finally
        {
            await app.StopAsync();
        }
    }

    [Theory]
    [InlineData(Joined.EndsWithTheStop)]
    [InlineData(Joined.FailsDuringTheStop)]
    public async Task Stop_of_the_entry_spot_does_not_change_the_committed_return(Joined joined)
    {
        var probe = new JoinProbe { EntryJoined = joined };
        using var app = BuildHost(probe, "only");
        await app.StartAsync();
        probe.Observe(app);
        try
        {
            var actor = await CreateActorAsync(app);
            await JoinRoomAsync(app, actor, await CreateRoomAsync(app));
            Assert.Equal("Accepted", await probe.NextCompletionAsync());

            var runtime = app.Services.GetRequiredService<ZLinkFrameworkRuntime>();
            var returning = runtime
                .JoinActorEntrySpotAsync(
                    runtime.GetOrCreateActorState(actor).Actor!,
                    ZLinkMessage.Empty,
                    operationId: null
                )
                .AsTask();
            await probe.WaitForAsync("only:entry-joined");
            runtime.GetMeshNodeRuntime(Mesh).EntrySpotActivation!.CancelActiveOperations();

            Assert.IsType<ZLinkActorJoinResult.Accepted>(await returning.WaitAsync(Limit));
            await probe.CallbackEnded.Task.WaitAsync(Limit);
            await probe.WaitForAsync("only:room-left");
            probe.AssertFailures(joined == Joined.FailsDuringTheStop ? 1 : 0);
        }
        finally
        {
            await app.StopAsync();
        }
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public async Task Room_callback_does_not_overlap_other_work_of_the_room(
        ZLinkUserSpotExecutionMode mode
    )
    {
        var probe = new JoinProbe();
        using var app = BuildHost(probe, "only", mode: mode);
        await app.StartAsync();
        try
        {
            var actor = await CreateActorAsync(app);
            var room = await CreateRoomAsync(app);
            var other = Task.CompletedTask;
            probe.DuringRoomJoined = async () =>
            {
                other = Room(app, room)
                    ._serial.ExecuteAsync(
                        (_, _) =>
                        {
                            probe.Record("other-work");
                            return ValueTask.CompletedTask;
                        },
                        CancellationToken.None
                    )
                    .AsTask();
                await Task.Delay(100);
                probe.Record("callback-ends");
            };
            await JoinRoomAsync(app, actor, room);
            Assert.Equal("Accepted", await probe.NextCompletionAsync());
            await other.WaitAsync(Limit);

            Assert.Equal(
                ["callback-ends", "other-work"],
                probe.Timeline.Where(static item => item is "callback-ends" or "other-work")
            );
        }
        finally
        {
            await app.StopAsync();
        }
    }

    private static ZLinkSpotActivation Room(IHost app, string room) =>
        app
            .Services.GetRequiredService<ZLinkFrameworkRuntime>()
            .GetMeshNodeRuntime(Mesh)
            .Spots.Single(item => item.SpotId == room);

    private static IHost BuildHost(
        JoinProbe probe,
        string name,
        IZLinkLocationStore? stores = null,
        IHost? peer = null,
        ZLinkUserSpotExecutionMode mode = ZLinkUserSpotExecutionMode.SpotWide,
        bool? registerRoom = null
    )
    {
        var locations = stores ?? new ZLinkInMemoryProviderLocationStore();
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Logging.AddProvider(probe);
        builder.Services.AddSingleton(probe);
        builder.Services.AddSingleton(new JoinHost(name));
        builder.Services.AddZLinkFramework(o =>
        {
            o.DisableImplicitHandlerAutoRegistration();
            o.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            o.AddLocationStore(locations);
            var mesh = o.AddRouteMesh(Mesh).Listen("tcp://127.0.0.1:0");
            if (peer is not null)
                mesh.PeerConnections.Connect(
                    peer.Services.GetRequiredService<IZLinkFrameworkRuntime>()
                        .GetListenerStatus(ZLinkListenerKind.RouteMesh, Mesh)
                        .Endpoint
                );
            var objects = mesh.Objects().Server();
            objects.AddEntrySpot<JEntry>();
            objects.AddActorFactory<JActor, JFactory>("actor", f => f.RecreateOnRelocation());
            if (registerRoom ?? (peer is null))
                objects.AddSpotFactory<JRoom>(
                    "room",
                    f => f.ExecutionMode(mode).RecreateOnRelocation()
                );
        });
        return builder.Build();
    }

    private static async Task<string> CreateActorAsync(IHost app)
    {
        var actor = "joined-actor:" + Guid.NewGuid();
        await app
            .Services.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(actor, "actor")
            .InMesh(Mesh)
            .Async();
        return actor;
    }

    private static async Task<string> CreateRoomAsync(IHost app)
    {
        var room = "joined-room:" + Guid.NewGuid();
        await app
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(room, "room")
            .InMesh(Mesh)
            .Async();
        return room;
    }

    private static Task JoinRoomAsync(IHost app, string actor, string room) =>
        app
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actor, new JJoin(room))
            .Async<JReply>()
            .AsTask()
            .WaitAsync(Limit);

    private static async Task<string> LeaveAsync(IHost app, string actor, Move move) =>
        (
            await app
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actor, new JLeave(move == Move.LeaveActor))
                .Async<JReply>()
                .AsTask()
                .WaitAsync(Limit)
        ).Text;

    private static async Task<string> WhereAsync(IHost app, string actor) =>
        (
            await app
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actor, new JWhere())
                .Async<JReply>()
                .AsTask()
                .WaitAsync(Limit)
        ).Text;
}

public sealed record JJoin(string Room);

public sealed record JLeave(bool LeaveActor);

public sealed record JWhere;

public sealed record JReply(string Text);

public sealed record JoinHost(string Name);

internal sealed class GatedWriteLocationStore(IZLinkLocationStore inner) : IZLinkLocationStore
{
    private Task? _nextWriteGate;

    public void ArmNextWrite(Task gate) => Volatile.Write(ref _nextWriteGate, gate);

    public ValueTask<ZLinkStoreReadResult> ReadAsync(
        ZLinkStoreKey key,
        CancellationToken cancellationToken = default
    ) => inner.ReadAsync(key, cancellationToken);

    public ValueTask<ZLinkStoreScanResult> ScanAsync(
        ZLinkStoreScanRequest request,
        CancellationToken cancellationToken = default
    ) => inner.ScanAsync(request, cancellationToken);

    public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
        ZLinkStoreWriteRequest request,
        CancellationToken cancellationToken = default
    )
    {
        if (Interlocked.Exchange(ref _nextWriteGate, null) is { } gate)
            await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        return await inner.WriteAsync(request, cancellationToken).ConfigureAwait(false);
    }
}

public sealed class JoinProbe : ILoggerProvider, ILogger
{
    private readonly SemaphoreSlim _completed = new(0);
    private readonly ConcurrentQueue<string> _completions = new();
    private readonly ConcurrentQueue<string> _logged = new();
    private readonly ConcurrentQueue<string> _reported = new();
    private readonly ConcurrentDictionary<string, TaskCompletionSource> _timelineSignals = new(
        StringComparer.Ordinal
    );

    public TimeSpan JoinTimeout { get; init; } = TimeSpan.FromSeconds(2);
    public CommittedJoinCallbackTests.Joined RoomJoined { get; init; }
    public CommittedJoinCallbackTests.Joined EntryJoined { get; init; }
    public Func<Task>? DuringRoomJoined { get; set; }
    public Func<Task>? BeforeRoomLeave { get; set; }
    public ConcurrentQueue<string> Timeline { get; } = new();

    /// <summary>Set when an OnJoinedActor that does not simply succeed has ended.</summary>
    public TaskCompletionSource CallbackEnded { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>
    /// Each failure reaches the log once as a dispatch error, and once the runtime's unhandled
    /// callback event. Every record counts, whatever its text.
    /// </summary>
    public void AssertFailures(int count)
    {
        MessageFlowDeliveryTests.WaitForDelivery();
        Assert.True(
            _logged.Count == count && _reported.Count == count,
            $"Expected {count} of each. Logged: [{string.Join(" | ", _logged)}]."
                + $" Reported: [{string.Join(" | ", _reported)}]."
        );
    }

    public void Observe(IHost host) =>
        host
            .Services.GetRequiredService<ZLinkFrameworkRuntime>()
            .ErrorSink.UnhandledCallbackException += error =>
            _reported.Enqueue($"{error.GetType().Name}: {error.Message}");

    public int Count(string item) => Timeline.Count(entry => entry == item);

    public async Task WaitForAsync(string item)
    {
        if (Count(item) != 0)
            return;
        var signal = _timelineSignals.GetOrAdd(
            item,
            static _ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        );
        if (Count(item) != 0)
            signal.TrySetResult();
        await signal.Task.WaitAsync(TimeSpan.FromSeconds(20));
    }

    public void Record(string item)
    {
        Timeline.Enqueue(item);
        if (_timelineSignals.TryGetValue(item, out var signal))
            signal.TrySetResult();
    }

    public void Complete(ZLinkActorJoinCompletion completion)
    {
        Record("completion");
        _completions.Enqueue(
            completion is ZLinkActorJoinCompletion.Failed failed
                ? $"Failed({failed.Kind})"
                : completion.GetType().Name
        );
        _completed.Release();
    }

    public async Task<string> NextCompletionAsync()
    {
        Assert.True(await _completed.WaitAsync(TimeSpan.FromSeconds(20)), "The Join did not end.");
        Assert.True(_completions.TryDequeue(out var completion));
        return completion!;
    }

    public async ValueTask RunJoinedAsync(
        CommittedJoinCallbackTests.Joined behavior,
        CancellationToken ct
    )
    {
        try
        {
            if (behavior == CommittedJoinCallbackTests.Joined.OutlivesTheJoinTimeout)
                await Task.Delay(TimeSpan.FromSeconds(3), ct);
            if (behavior == CommittedJoinCallbackTests.Joined.EndsWithTheStop)
                await Task.Delay(Timeout.Infinite, ct);
            if (behavior == CommittedJoinCallbackTests.Joined.FailsDuringTheStop)
                await Task.Delay(Timeout.Infinite, ct)
                    .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            if (
                behavior
                is CommittedJoinCallbackTests.Joined.Throws
                    or CommittedJoinCallbackTests.Joined.FailsDuringTheStop
            )
                throw new InvalidOperationException("Controlled OnJoinedActor failure.");
        }
        finally
        {
            if (behavior != CommittedJoinCallbackTests.Joined.Succeeds)
                CallbackEnded.TrySetResult();
        }
    }

    public ILogger CreateLogger(string categoryName) => this;

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(
        LogLevel logLevel,
        EventId eventId,
        TState state,
        Exception? exception,
        Func<TState, Exception?, string> formatter
    )
    {
        var text = formatter(state, exception);
        if (text.Contains("zlink.dispatch_error", StringComparison.Ordinal))
            _logged.Enqueue(text);
    }

    public void Dispose() { }
}

public sealed class JActor(IZLinkActorContext context, JoinProbe probe) : IZLinkActor
{
    public IZLinkActorContext Context { get; } = context;

    public ValueTask OnJoinCompletedAsync(ZLinkActorJoinCompletion completion, CancellationToken ct)
    {
        probe.Complete(completion);
        return ValueTask.CompletedTask;
    }
}

public sealed class JFactory(JoinProbe probe) : IZLinkActorFactory<JActor>
{
    public ValueTask<JActor> CreateAsync(
        IZLinkActorContext context,
        CancellationToken ct = default
    ) => ValueTask.FromResult(new JActor(context, probe));

    async ValueTask<IZLinkActor> IZLinkActorFactory.CreateAsync(
        IZLinkActorContext context,
        CancellationToken ct
    ) => await CreateAsync(context, ct);
}

public sealed class JEntry(IZLinkEntrySpotContext context, JoinProbe probe, JoinHost host)
    : IZLinkEntrySpot<JActor>
{
    public IZLinkEntrySpotContext Context { get; } = context;

    public string HostName { get; } = host.Name;

    public void Configure()
    {
        Context.Handlers.AddActorPacket<JJoinHandler, JActor>();
        Context.Handlers.AddActorPacket<JEntryWhereHandler, JActor>();
    }

    public ValueTask OnJoinedActorAsync(JActor actor, CancellationToken ct)
    {
        probe.Record(HostName + ":entry-joined");
        return probe.RunJoinedAsync(probe.EntryJoined, ct);
    }

    public ValueTask OnDisconnectActorAsync(JActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(JActor actor, CancellationToken ct)
    {
        probe.Record(HostName + ":entry-left");
        return ValueTask.CompletedTask;
    }
}

public sealed class JJoinHandler(JoinProbe probe)
    : IZLinkEntrySpotActorRequestHandler<JEntry, JActor, JJoin, JReply>
{
    public ValueTask<JReply> HandleAsync(
        JEntry spot,
        JActor actor,
        IZLinkMessageContext context,
        JJoin request,
        CancellationToken ct
    )
    {
        actor.Context.JoinSpot(request.Room).Timeout(probe.JoinTimeout).Defer();
        return ValueTask.FromResult(new JReply("ok"));
    }
}

public sealed class JEntryWhereHandler
    : IZLinkEntrySpotActorRequestHandler<JEntry, JActor, JWhere, JReply>
{
    public ValueTask<JReply> HandleAsync(
        JEntry spot,
        JActor actor,
        IZLinkMessageContext context,
        JWhere request,
        CancellationToken ct
    ) => ValueTask.FromResult(new JReply("entry:" + spot.HostName));
}

public sealed class JRoom(IZLinkSpotContext context, JoinProbe probe, JoinHost host)
    : IZLinkSpot<JActor>
{
    public IZLinkSpotContext Context { get; } = context;

    public void Configure()
    {
        Context.Handlers.AddActorPacket<JRoomWhereHandler, JActor>();
        Context.Handlers.AddActorPacket<JRoomLeaveHandler, JActor>();
    }

    public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actor,
        ZLinkMessage request,
        CancellationToken ct
    ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

    public async ValueTask OnJoinedActorAsync(JActor actor, CancellationToken ct)
    {
        probe.Record(host.Name + ":room-joined");
        if (probe.RoomJoined == CommittedJoinCallbackTests.Joined.Leave)
        {
            if (probe.BeforeRoomLeave is { } beforeLeave)
                await beforeLeave();
            await Task.Yield();
            await Context.LeaveActorAsync(actor, ct);
            probe.Record(host.Name + ":leave-ended");
            if (probe.DuringRoomJoined is { } afterLeave)
                await afterLeave();
            return;
        }
        if (probe.DuringRoomJoined is { } during)
            await during();
        await probe.RunJoinedAsync(probe.RoomJoined, ct);
    }

    public ValueTask OnDisconnectActorAsync(JActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(JActor actor, CancellationToken ct)
    {
        probe.Record(host.Name + ":room-left");
        return ValueTask.CompletedTask;
    }
}

public sealed class JRoomWhereHandler(JoinProbe probe, JoinHost host)
    : IZLinkSpotActorRequestHandler<JRoom, JActor, JWhere, JReply>
{
    public ValueTask<JReply> HandleAsync(
        JRoom spot,
        JActor actor,
        IZLinkMessageContext context,
        JWhere request,
        CancellationToken ct
    )
    {
        probe.Record(host.Name + ":room-where");
        return ValueTask.FromResult(new JReply("room"));
    }
}

public sealed class JRoomLeaveHandler : IZLinkSpotActorRequestHandler<JRoom, JActor, JLeave, JReply>
{
    public async ValueTask<JReply> HandleAsync(
        JRoom spot,
        JActor actor,
        IZLinkMessageContext context,
        JLeave request,
        CancellationToken ct
    )
    {
        if (request.LeaveActor)
            await spot.Context.LeaveActorAsync(actor, ct);
        else
            actor.Context.JoinEntrySpot(ZLinkMessage.Empty).Defer();
        return new JReply("ok");
    }
}
