using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Execution gate §2: OnLeaveActorAsync shares the SpotWide execution gate with Spot handlers and
/// timer callbacks, so none of them execute concurrently.
/// </summary>
public sealed class SourceLeaveTurnSerializationTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(15);
    private static readonly TimeSpan TimerPeriod = TimeSpan.FromMilliseconds(50);

    [Fact]
    public async Task Leave_callback_blocks_spot_handler_and_timer_until_it_exits()
    {
        await using var scene = await Scene.StartAsync();
        scene.Probe.HoldLeave();

        var leaveTask = scene.LeaveActorAsync();
        await scene.Probe.LeaveEntered.Task.WaitAsync(Wait);

        // Wait until the Spot handler is queued and has notified the occupied shared gate.
        var handlerPendingBefore = scene.Queue.ApplicationPendingCount;
        var notifiesBeforeHandler = scene.GateMonitor.NotifyCount;
        var handlerTask = scene.RequestSpotPingAsync("after-leave");
        await scene.GateMonitor.WaitForAsync(
            () =>
                scene.Queue.ApplicationPendingCount >= handlerPendingBefore + 1
                && scene.GateMonitor.NotifyCount >= notifiesBeforeHandler + 1,
            Wait
        );

        // Wait until the timer callback is also queued and has notified the occupied shared gate.
        var timerPendingBefore = scene.Queue.ApplicationPendingCount;
        var notifiesBeforeTimer = scene.GateMonitor.NotifyCount;
        scene.AdvanceTimer();
        await scene.GateMonitor.WaitForAsync(
            () =>
                scene.Queue.ApplicationPendingCount >= timerPendingBefore + 1
                && scene.GateMonitor.NotifyCount >= notifiesBeforeTimer + 1,
            Wait
        );

        Assert.False(handlerTask.IsCompleted);
        Assert.False(scene.Probe.HandlerEntered.Task.IsCompleted);
        Assert.False(scene.Probe.TimerEntered.Task.IsCompleted);
        Assert.Equal(0, scene.Probe.Overlaps);

        scene.Probe.ReleaseLeave.TrySetResult();

        await leaveTask.WaitAsync(Wait);
        Assert.Equal("after-leave", await handlerTask.WaitAsync(Wait));
        await scene.Probe.TimerExited.Task.WaitAsync(Wait);

        Assert.Equal(0, scene.Probe.Overlaps);
        Assert.Equal(1, scene.Probe.MaxConcurrency);
        AssertStrictOrder(scene.Probe.Events, "leave:exit", "handler:enter");
        AssertStrictOrder(scene.Probe.Events, "leave:exit", "timer:enter");
    }

    [Fact]
    public async Task Spot_handler_blocks_leave_callback_until_it_exits()
    {
        await using var scene = await Scene.StartAsync();
        scene.Probe.HoldHandler();

        var handlerTask = scene.RequestSpotPingAsync("hold-handler");
        await scene.Probe.HandlerEntered.Task.WaitAsync(Wait);

        // Wait until the leave callback is queued and has notified the occupied shared gate.
        var lifecyclePendingBefore = scene.Queue.LifecyclePendingCount;
        var notifiesBeforeLeave = scene.GateMonitor.NotifyCount;
        var leaveTask = scene.LeaveActorAsync();
        await scene.GateMonitor.WaitForAsync(
            () =>
                scene.Queue.LifecyclePendingCount >= lifecyclePendingBefore + 1
                && scene.GateMonitor.NotifyCount >= notifiesBeforeLeave + 1,
            Wait
        );

        Assert.False(scene.Probe.LeaveEntered.Task.IsCompleted);
        Assert.Equal(0, scene.Probe.Overlaps);

        scene.Probe.ReleaseHandler.TrySetResult();

        Assert.Equal("hold-handler", await handlerTask.WaitAsync(Wait));
        await leaveTask.WaitAsync(Wait);
        await scene.Probe.LeaveExited.Task.WaitAsync(Wait);

        Assert.Equal(0, scene.Probe.Overlaps);
        Assert.Equal(1, scene.Probe.MaxConcurrency);
        AssertStrictOrder(scene.Probe.Events, "handler:exit", "leave:enter");
    }

    [Fact]
    public async Task Spot_timer_blocks_leave_callback_until_it_exits()
    {
        await using var scene = await Scene.StartAsync();
        scene.Probe.HoldTimer();

        scene.AdvanceTimer();
        await scene.Probe.TimerEntered.Task.WaitAsync(Wait);

        // Wait until the leave callback is queued and has notified the occupied shared gate.
        var lifecyclePendingBefore = scene.Queue.LifecyclePendingCount;
        var notifiesBeforeLeave = scene.GateMonitor.NotifyCount;
        var leaveTask = scene.LeaveActorAsync();
        await scene.GateMonitor.WaitForAsync(
            () =>
                scene.Queue.LifecyclePendingCount >= lifecyclePendingBefore + 1
                && scene.GateMonitor.NotifyCount >= notifiesBeforeLeave + 1,
            Wait
        );

        Assert.False(scene.Probe.LeaveEntered.Task.IsCompleted);
        Assert.Equal(0, scene.Probe.Overlaps);

        scene.Probe.ReleaseTimer.TrySetResult();

        await leaveTask.WaitAsync(Wait);
        await scene.Probe.TimerExited.Task.WaitAsync(Wait);
        await scene.Probe.LeaveExited.Task.WaitAsync(Wait);

        Assert.Equal(0, scene.Probe.Overlaps);
        Assert.Equal(1, scene.Probe.MaxConcurrency);
        AssertStrictOrder(scene.Probe.Events, "timer:exit", "leave:enter");
    }

    private static void AssertStrictOrder(IReadOnlyList<string> events, string first, string second)
    {
        var firstIndex = IndexOf(events, first);
        var secondIndex = IndexOf(events, second);
        Assert.True(
            firstIndex >= 0 && secondIndex >= 0 && firstIndex < secondIndex,
            $"Expected '{first}' before '{second}', actual order: [{string.Join(", ", events)}]."
        );
    }

    private static int IndexOf(IReadOnlyList<string> events, string target)
    {
        for (var i = 0; i < events.Count; i++)
        {
            if (string.Equals(events[i], target, StringComparison.Ordinal))
                return i;
        }
        return -1;
    }

    private sealed class Scene : IAsyncDisposable
    {
        private readonly IHost _app;
        private readonly ControllableTimeProvider _time;
        private readonly string _roomId;

        private Scene(
            IHost app,
            ControllableTimeProvider time,
            SerializationProbe probe,
            string roomId,
            ZLinkSerialExecutionQueue queue,
            GateWaitMonitor gateMonitor
        )
        {
            _app = app;
            _time = time;
            Probe = probe;
            _roomId = roomId;
            Queue = queue;
            GateMonitor = gateMonitor;
        }

        internal SerializationProbe Probe { get; }
        internal ZLinkSerialExecutionQueue Queue { get; }
        internal GateWaitMonitor GateMonitor { get; }

        internal static async Task<Scene> StartAsync()
        {
            var time = new ControllableTimeProvider();
            var store = new ZLinkInMemoryProviderLocationStore(time);
            var probe = new SerializationProbe();
            var builder = Host.CreateApplicationBuilder();
            builder.Services.AddSingleton(probe);
            builder.Services.AddZLinkFramework(options =>
            {
                options.UseTestTimeProvider(time);
                options.DisableImplicitHandlerAutoRegistration();
                options.AddLocationStore(store);
                var objects = options
                    .AddRouteMesh("leave-serial")
                    .Listen("tcp://127.0.0.1:0")
                    .Objects()
                    .Server();
                objects.AddEntrySpot<SerializationEntrySpot>();
                objects.AddActorFactory<SerializationActor, SerializationActorFactory>(
                    "serial-actor",
                    static factory => factory.RecreateOnRelocation()
                );
                objects.AddSpotFactory<SerializationRoomSpot>(
                    "serial-room",
                    static factory =>
                        factory
                            .ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide)
                            .RecreateOnRelocation()
                );
            });
            var app = builder.Build();
            await app.StartAsync();
            var roomId = "serial-room:" + Guid.NewGuid().ToString("N");
            var actorId = "serial-actor:" + Guid.NewGuid().ToString("N");

            await app
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate(roomId, "serial-room")
                .InMesh("leave-serial")
                .Timeout(Wait)
                .Async();
            await app
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, "serial-actor")
                .InMesh("leave-serial")
                .Timeout(Wait)
                .Async();

            var joinReply = await app
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new SerialJoin(roomId))
                .Timeout(Wait)
                .Async<SerialPong>();
            Assert.Equal("joined", joinReply.Text);
            await probe.Joined.Task.WaitAsync(Wait);
            await probe.TimerRegistered.Task.WaitAsync(Wait);

            var roomActivation = app
                .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                .GetMeshNodeRuntime("leave-serial")
                .Spots.Single(spot => spot.SpotId == roomId);
            var queue =
                roomActivation._serial.ActorIngressOwner
                ?? throw new InvalidOperationException(
                    "Expected SpotWide room activation to expose a shared execution queue."
                );
            return new Scene(app, time, probe, roomId, queue, new GateWaitMonitor(queue));
        }

        internal void AdvanceTimer() => _time.Advance(TimerPeriod);

        internal Task LeaveActorAsync() =>
            Probe.Room!.Context.LeaveActorAsync(Probe.Actor!).AsTask();

        internal async Task<string> RequestSpotPingAsync(string value) =>
            (
                await _app
                    .Services.GetRequiredService<IZLinkSpotClient>()
                    .RequestToSpot(_roomId, new SerialPing(value))
                    .Timeout(Wait)
                    .Async<SerialPong>()
            ).Text;

        public async ValueTask DisposeAsync()
        {
            Probe.ReleaseAll();
            GateMonitor.Dispose();
            try
            {
                using var deadline = new CancellationTokenSource(Wait);
                await _time
                    .RunWithRealTimeAdvanceAsync(() => _app.StopAsync(deadline.Token))
                    .ConfigureAwait(false);
            }
            finally
            {
                _app.Dispose();
            }
        }
    }

    private sealed class GateWaitMonitor : IDisposable
    {
        private readonly ZLinkSerialExecutionQueue _queue;
        private readonly Action<ZLinkSerialGateOperation>? _previous;
        private int _notifyCount;
        private TaskCompletionSource _signal = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        internal GateWaitMonitor(ZLinkSerialExecutionQueue queue)
        {
            _queue = queue;
            _previous = queue.GateOperation;
            queue.GateOperation = OnGateOperation;
        }

        internal int NotifyCount => Volatile.Read(ref _notifyCount);

        internal async Task WaitForAsync(Func<bool> condition, TimeSpan timeout)
        {
            using var deadline = new CancellationTokenSource(timeout);
            while (true)
            {
                var currentSignal = Volatile.Read(ref _signal);
                if (condition())
                    return;
                await currentSignal.Task.WaitAsync(deadline.Token);
            }
        }

        private void OnGateOperation(ZLinkSerialGateOperation operation)
        {
            _previous?.Invoke(operation);
            if (operation == ZLinkSerialGateOperation.Notify)
            {
                Interlocked.Increment(ref _notifyCount);
                var completed = Interlocked.Exchange(
                    ref _signal,
                    new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
                );
                completed.TrySetResult();
            }
        }

        public void Dispose() => _queue.GateOperation = _previous;
    }

    private sealed record SerialJoin(string RoomId);

    private sealed record SerialPing(string Value);

    private sealed record SerialPong(string Text);

    private sealed class SerializationProbe
    {
        private readonly ConcurrentQueue<string> _events = new();
        private int _activeTurns;
        private int _maxConcurrency;
        private int _overlaps;
        private int _holdLeave;
        private int _holdHandler;
        private int _holdTimer;
        private int _timerOnce;

        internal SerializationActor? Actor { get; set; }
        internal SerializationRoomSpot? Room { get; set; }
        internal TaskCompletionSource Joined { get; } = Signal();
        internal TaskCompletionSource TimerRegistered { get; } = Signal();
        internal TaskCompletionSource LeaveEntered { get; } = Signal();
        internal TaskCompletionSource LeaveExited { get; } = Signal();
        internal TaskCompletionSource ReleaseLeave { get; } = Signal();
        internal TaskCompletionSource HandlerEntered { get; } = Signal();
        internal TaskCompletionSource ReleaseHandler { get; } = Signal();
        internal TaskCompletionSource TimerEntered { get; } = Signal();
        internal TaskCompletionSource TimerExited { get; } = Signal();
        internal TaskCompletionSource ReleaseTimer { get; } = Signal();

        internal int Overlaps => Volatile.Read(ref _overlaps);
        internal int MaxConcurrency => Volatile.Read(ref _maxConcurrency);
        internal IReadOnlyList<string> Events => _events.ToArray();

        internal void HoldLeave() => Volatile.Write(ref _holdLeave, 1);

        internal void HoldHandler() => Volatile.Write(ref _holdHandler, 1);

        internal void HoldTimer() => Volatile.Write(ref _holdTimer, 1);

        internal bool TryClaimTimerTick() => Interlocked.CompareExchange(ref _timerOnce, 1, 0) == 0;

        internal void ReleaseAll()
        {
            ReleaseLeave.TrySetResult();
            ReleaseHandler.TrySetResult();
            ReleaseTimer.TrySetResult();
        }

        internal async ValueTask RunLeaveAsync(CancellationToken cancellationToken)
        {
            Enter("leave");
            LeaveEntered.TrySetResult();
            try
            {
                if (Volatile.Read(ref _holdLeave) != 0)
                    await ReleaseLeave.Task.WaitAsync(cancellationToken);
            }
            finally
            {
                Exit("leave");
                LeaveExited.TrySetResult();
            }
        }

        internal async ValueTask RunHandlerAsync(CancellationToken cancellationToken)
        {
            Enter("handler");
            HandlerEntered.TrySetResult();
            try
            {
                if (Volatile.Read(ref _holdHandler) != 0)
                    await ReleaseHandler.Task.WaitAsync(cancellationToken);
            }
            finally
            {
                Exit("handler");
            }
        }

        internal async ValueTask RunTimerAsync(CancellationToken cancellationToken)
        {
            Enter("timer");
            TimerEntered.TrySetResult();
            try
            {
                if (Volatile.Read(ref _holdTimer) != 0)
                    await ReleaseTimer.Task.WaitAsync(cancellationToken);
            }
            finally
            {
                Exit("timer");
                TimerExited.TrySetResult();
            }
        }

        private void Enter(string name)
        {
            var concurrent = Interlocked.Increment(ref _activeTurns);
            if (concurrent > 1)
                Interlocked.Increment(ref _overlaps);
            int seen;
            while (
                concurrent > (seen = Volatile.Read(ref _maxConcurrency))
                && Interlocked.CompareExchange(ref _maxConcurrency, concurrent, seen) != seen
            ) { }
            _events.Enqueue($"{name}:enter");
        }

        private void Exit(string name)
        {
            _events.Enqueue($"{name}:exit");
            Interlocked.Decrement(ref _activeTurns);
        }

        private static TaskCompletionSource Signal() =>
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class SerializationActor(IZLinkActorContext context, SerializationProbe probe)
        : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;

        public ValueTask OnJoinCompletedAsync(
            ZLinkActorJoinCompletion completion,
            CancellationToken cancellationToken
        )
        {
            if (completion is ZLinkActorJoinCompletion.Accepted)
                probe.Joined.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class SerializationActorFactory(SerializationProbe probe)
        : IZLinkActorFactory<SerializationActor>
    {
        public ValueTask<SerializationActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken = default
        )
        {
            var actor = new SerializationActor(context, probe);
            probe.Actor = actor;
            return ValueTask.FromResult(actor);
        }

        async ValueTask<IZLinkActor> IZLinkActorFactory.CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken
        ) => await CreateAsync(context, cancellationToken);
    }

    private sealed class SerializationEntrySpot(IZLinkEntrySpotContext context)
        : IZLinkEntrySpot<SerializationActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure() =>
            Context.Handlers.AddActorPacket<SerialJoinHandler, SerializationActor>();

        public ValueTask OnJoinedActorAsync(
            SerializationActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnDisconnectActorAsync(
            SerializationActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(
            SerializationActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    private sealed class SerialJoinHandler
        : IZLinkEntrySpotActorRequestHandler<
            SerializationEntrySpot,
            SerializationActor,
            SerialJoin,
            SerialPong
        >
    {
        public ValueTask<SerialPong> HandleAsync(
            SerializationEntrySpot spot,
            SerializationActor actor,
            IZLinkMessageContext context,
            SerialJoin request,
            CancellationToken cancellationToken
        )
        {
            actor.Context.JoinSpot(request.RoomId).Defer();
            return ValueTask.FromResult(new SerialPong("joined"));
        }
    }

    private sealed class SerializationRoomSpot : IZLinkSpot<SerializationActor>
    {
        private readonly SerializationProbe _probe;

        public SerializationRoomSpot(IZLinkSpotContext context, SerializationProbe probe)
        {
            Context = context;
            _probe = probe;
            probe.Room = this;
        }

        public IZLinkSpotContext Context { get; }

        public void Configure() => Context.Handlers.AddPacket<SerialPingHandler>();

        public async ValueTask OnInitializeAsync(CancellationToken cancellationToken)
        {
            _ = await Context.AddTimer<SerialTimerHandler>(
                "tick",
                TimerPeriod,
                cancellationToken: cancellationToken
            );
            _probe.TimerRegistered.TrySetResult();
        }

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public ValueTask OnJoinedActorAsync(
            SerializationActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnDisconnectActorAsync(
            SerializationActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(
            SerializationActor actor,
            CancellationToken cancellationToken
        ) => _probe.RunLeaveAsync(cancellationToken);
    }

    private sealed class SerialPingHandler(SerializationProbe probe)
        : IZLinkSpotRequestHandler<SerializationRoomSpot, SerialPing, SerialPong>
    {
        public async ValueTask<SerialPong> HandleAsync(
            SerializationRoomSpot spot,
            IZLinkMessageContext context,
            SerialPing request,
            CancellationToken cancellationToken
        )
        {
            await probe.RunHandlerAsync(cancellationToken);
            return new SerialPong(request.Value);
        }
    }

    private sealed class SerialTimerHandler(SerializationProbe probe)
        : IZLinkSpotTimerHandler<SerializationRoomSpot>
    {
        public async ValueTask HandleAsync(
            SerializationRoomSpot spot,
            ZLinkTimerTick tick,
            CancellationToken cancellationToken
        )
        {
            if (!probe.TryClaimTimerTick())
                return;
            await probe.RunTimerAsync(cancellationToken);
        }
    }
}
