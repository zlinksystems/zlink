using System.Collections.Concurrent;
using Xunit;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.UnitTests.ActorDestroyAcceptance;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Handler turn §2: the Spot handlers, timers and lifecycle callbacks of an Entry Spot share its
/// Spot gate, and its Actors have their own gates.
/// </summary>
public sealed class EntrySpotGateTests
{
    private const string Created = "gate-created";

    public static TheoryData<string> SpotTurns => new() { "handler", "timer", "callback" };

    public static TheoryData<string, string> CallbacksInSpotTurns =>
        Combine("create", "joined", "disconnect", "initialize", "closing");

    public static TheoryData<string, string> MovesInSpotTurns => Combine("joined", "leave");

    [Theory]
    [MemberData(nameof(CallbacksInSpotTurns))]
    public async Task A_callback_called_in_an_Actor_handler_waits_for_the_Spot_gate(
        string holder,
        string callback
    )
    {
        await using var host = await StartAsync(callback);
        await AssertWaitsForGateAsync(
            host,
            holder,
            observe => host.RunInTurnAsync("other-actor", () => CallAsync(host, callback, observe))
        );
    }

    [Theory]
    [MemberData(nameof(SpotTurns))]
    public async Task A_creation_that_an_Actor_handler_does_not_await_waits_for_the_Spot_gate(
        string holder
    )
    {
        await using var host = await StartAsync("create");
        await AssertWaitsForGateAsync(
            host,
            holder,
            async observe =>
            {
                Task? creation = null;
                await host.RunInTurnAsync(
                    "other-actor",
                    () =>
                    {
                        creation = CallAsync(host, "create", observe);
                        return Task.CompletedTask;
                    }
                );
                await creation!;
            }
        );
    }

    /// <summary>A Join that the Actor's own handler defers starts after that handler.</summary>
    [Theory]
    [MemberData(nameof(MovesInSpotTurns))]
    public async Task A_callback_of_a_deferred_Join_waits_for_the_Spot_gate(
        string holder,
        string callback
    )
    {
        await using var host = await StartAsync(callback);
        await AssertWaitsForGateAsync(
            host,
            holder,
            observe =>
            {
                if (callback == "joined")
                    return host.LeaveRoomAsync(observe, () => Task.CompletedTask);
                host.Probe.OnLeave = observe;
                return host.EnterRoomAsync();
            }
        );
    }

    [Theory]
    [MemberData(nameof(SpotTurns))]
    public async Task Work_that_outlives_its_Spot_turn_waits_for_the_Spot_gate(string turn)
    {
        await using var host = await StartAsync("create");
        var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ZLinkSerialTurn? ended = null;
        Task? late = null;
        Func<Task>? observeLate = null;
        await Bounded(
            host.RunInTurnAsync(
                turn,
                () =>
                {
                    ended = CurrentTurn(host);
                    late = Task.Run(async () =>
                    {
                        await start.Task;
                        await CallAsync(host, "create", observeLate!);
                    });
                    return Task.CompletedTask;
                }
            )
        );
        await Bounded(ended!.Item.Completion);

        await AssertWaitsForGateAsync(
            host,
            "handler",
            observe =>
            {
                observeLate = observe;
                start.SetResult();
                return late!;
            }
        );
    }

    [Theory]
    [MemberData(nameof(CallbacksInSpotTurns))]
    public async Task A_callback_called_in_a_Spot_turn_runs_in_that_turn(
        string turn,
        string callback
    )
    {
        await using var host = await StartAsync(callback);
        await Bounded(
            host.RunInTurnAsync(
                turn,
                async () =>
                {
                    var current = CurrentTurn(host);
                    ZLinkSerialTurn? used = null;
                    await Bounded(
                        CallAsync(
                            host,
                            callback,
                            () =>
                            {
                                used = CurrentTurn(host);
                                return Task.CompletedTask;
                            }
                        )
                    );
                    Assert.NotNull(current);
                    Assert.Same(current, used);
                }
            )
        );
        Assert.Empty(host.Failures);
    }

    /// <summary>
    /// A Spot turn that waits for an Actor handler and the creation that this handler waits for
    /// need each other's end. The earlier deadline ends that, and the Spot runs its next work.
    /// </summary>
    [Theory]
    [InlineData("handler", true)]
    [InlineData("handler", false)]
    [InlineData("timer", true)]
    [InlineData("timer", false)]
    public async Task A_Spot_turn_and_a_creation_that_wait_for_each_other_end_at_the_deadline(
        string turn,
        bool requestEndsFirst
    )
    {
        await using var host = await StartAsync("create");
        // Only the short deadline can end the wait. A creation may use it up in any step, but a
        // request must reach its handler first, so a request gets more time.
        var brief = TimeSpan.FromMilliseconds(requestEndsFirst ? 2_000 : 300);
        var events = new ConcurrentQueue<string>();
        var creationEnded = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Exception? request = null;
        Exception? creation = null;
        host.Probe.OnCreate = () =>
        {
            events.Enqueue("callback started");
            return Task.CompletedTask;
        };

        await Bounded(
            host.RunInTurnAsync(
                turn,
                async () =>
                {
                    request = await Record.ExceptionAsync(() =>
                        host.RequestActorAsync(
                            DestroyHost.Other,
                            CreateAsync,
                            requestEndsFirst ? brief : DestroyHost.Limit
                        )
                    );
                    events.Enqueue("turn ended");
                }
            )
        );
        AssertDeadline(requestEndsFirst, request);
        await Bounded(creationEnded.Task);
        AssertDeadline(!requestEndsFirst, creation);
        string[] order = requestEndsFirst
            ? ["turn ended", "callback started", "creation ended"]
            : ["creation ended", "turn ended"];
        Assert.Equal(order, events.Take(order.Length));

        await Bounded(host.RunInTurnAsync("handler", () => Task.CompletedTask));
        var next = await host.GetOrCreateAsync(Created).WaitAsync(DestroyHost.Limit);
        Assert.Equal(requestEndsFirst, next is ZLinkActorCreateResult.Existing);
        Assert.Empty(host.Failures);

        async Task CreateAsync()
        {
            creation = await Record.ExceptionAsync(() =>
                host
                    .Actors.Create(Created, DestroyHost.ActorType)
                    .InMesh(DestroyHost.Mesh)
                    .Timeout(requestEndsFirst ? DestroyHost.Limit : brief)
                    .Async()
                    .AsTask()
            );
            events.Enqueue("creation ended");
            creationEnded.SetResult();
        }
    }

    [Fact]
    public async Task A_deadline_after_materialization_discards_the_actor_before_the_next_create()
    {
        var time = new AdjustableWallClockTimeProvider();
        var authorityKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(Created)
        );
        var store = new AbortGateStore(new ZLinkInMemoryProviderLocationStore(), authorityKey);
        await using var host = await StartAsync("create", store, time);
        var callbackEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        ZLinkActorRuntimeState? staleState = null;
        host.Probe.OnCreate = () =>
        {
            Assert.True(host.Runtime.TryGetActorState(Created, out var state));
            staleState = state;
            Assert.NotNull(state.Actor);
            callbackEntered.TrySetResult();
            time.Advance(TimeSpan.FromSeconds(1));
            return Task.CompletedTask;
        };

        var first = host
            .Actors.Create(Created, DestroyHost.ActorType)
            .InMesh(DestroyHost.Mesh)
            .Timeout(TimeSpan.FromMilliseconds(250))
            .Async()
            .AsTask();
        try
        {
            await Bounded(callbackEntered.Task);
            await Bounded(store.AbortApplied.Task);
            Assert.NotNull(staleState);
            Assert.Null(staleState.Actor);
            store.ReleaseAbort.TrySetResult();
            AssertDeadline(true, await Record.ExceptionAsync(() => first));

            var retry = host.CreateAsync(Created).WaitAsync(DestroyHost.Limit);
            var created = await retry;
            Assert.Equal(Created, created.ActorId);
            Assert.True(host.Runtime.TryGetCreatedActorState(Created, out var currentState));
            Assert.NotSame(staleState, currentState);
            Assert.IsType<ZLinkActorCreateResult.Existing>(await host.GetOrCreateAsync(Created));
            Assert.Empty(host.Failures);
        }
        finally
        {
            store.ReleaseAbort.TrySetResult();
        }
    }

    private static void AssertDeadline(bool expected, Exception? result)
    {
        var deadline =
            result is ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.DeadlineExceeded };
        Assert.True(
            expected ? deadline : result is null,
            $"Expected {(expected ? "DeadlineExceeded" : "success")}, but was: {result}"
        );
    }

    private static async Task<DestroyHost> StartAsync(
        string callback,
        IZLinkLocationStore? store = null,
        TimeProvider? timeProvider = null
    )
    {
        var host = await DestroyHost.StartAsync(store, timeProvider: timeProvider);
        try
        {
            await host.CreateAsync(DestroyHost.Target);
            await host.CreateAsync(DestroyHost.Other);
            if (callback == "joined")
                await host.EnterRoomAsync();
            return host;
        }
        catch
        {
            await host.DisposeAsync();
            throw;
        }
    }

    /// <summary>
    /// Runs <paramref name="call"/> while one Spot turn holds the gate. The callback that it
    /// calls has to start after that turn, in a turn of its own.
    /// </summary>
    private static async Task AssertWaitsForGateAsync(
        DestroyHost host,
        string holder,
        Func<Func<Task>, Task> call
    )
    {
        var events = new ConcurrentQueue<string>();
        var called = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ZLinkSerialTurn? held = null;
        ZLinkSerialTurn? used = null;
        Task? calling = null;

        await Bounded(
            host.RunInTurnAsync(
                holder,
                async () =>
                {
                    held = CurrentTurn(host);
                    var queued = Queued(host);
                    using (ExecutionContext.SuppressFlow())
                        calling = Task.Run(() => call(Observe));
                    // The callback either started or is in the queue of this Spot.
                    await DestroyHost.UntilAsync(() =>
                        Task.FromResult(
                            !events.IsEmpty || calling!.IsFaulted || Queued(host) > queued
                        )
                    );
                    events.Enqueue("turn ended");
                }
            )
        );

        await Bounded(calling!);
        await Bounded(called.Task);
        Assert.Equal(new[] { "turn ended", "callback started" }, events);
        Assert.NotNull(held);
        Assert.NotNull(used);
        Assert.NotSame(held, used);
        Assert.Empty(host.Failures);

        Task Observe()
        {
            used = CurrentTurn(host);
            events.Enqueue("callback started");
            called.SetResult();
            return Task.CompletedTask;
        }
    }

    /// <summary>Calls one lifecycle callback of the Entry Spot in the caller's own context.</summary>
    private static async Task CallAsync(DestroyHost host, string callback, Func<Task> observe)
    {
        switch (callback)
        {
            case "create":
                host.Probe.OnCreate = observe;
                await host.CreateAsync(Created);
                break;
            case "joined":
                host.Probe.OnJoined = observe;
                Assert.True(host.Runtime.TryGetActorState(DestroyHost.Target, out var state));
                await host.Runtime.JoinActorEntrySpotAsync(
                    host.Node.RoutingId,
                    state.Actor!,
                    ZLinkMessage.Empty
                );
                break;
            case "disconnect":
                host.Probe.OnDisconnect = observe;
                await host.Runtime.NotifyActorDisconnectedByIdAsync(DestroyHost.Target);
                break;
            case "initialize":
                host.Probe.OnInitialize = observe;
                await host.EntrySpot.InitializeAsync(CancellationToken.None);
                break;
            case "closing":
                host.Probe.OnClosing = observe;
                await host.EntrySpot.CloseAsync(
                    ZLinkSpotClosingDeadline.After(DestroyHost.Limit, TimeProvider.System)
                );
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(callback), callback, null);
        }
    }

    private static ZLinkSerialTurn? CurrentTurn(DestroyHost host) =>
        ZLinkEntrySpotActivation.CurrentTurnOf(host.Node.RoutingId);

    private static int Queued(DestroyHost host) =>
        host.EntrySpot._serial.ApplicationPendingCount
        + host.EntrySpot._serial.LifecyclePendingCount;

    private static Task Bounded(Task task) => task.WaitAsync(DestroyHost.Limit);

    private static TheoryData<string, string> Combine(params string[] callbacks)
    {
        var data = new TheoryData<string, string>();
        foreach (var turn in new[] { "handler", "timer", "callback" })
        foreach (var callback in callbacks)
            data.Add(turn, callback);
        return data;
    }

    private sealed class AbortGateStore(IZLinkLocationStore inner, ZLinkStoreKey authorityKey)
        : IZLinkLocationStore
    {
        internal TaskCompletionSource AbortApplied { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseAbort { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var abortsAuthority = request.Mutations.Any(mutation =>
                mutation is ZLinkStoreMutation.Delete delete && delete.Key == authorityKey
            );
            var result = await inner.WriteAsync(request, cancellationToken);
            if (abortsAuthority && result is ZLinkStoreWriteResult.Applied)
            {
                AbortApplied.TrySetResult();
                await ReleaseAbort.Task;
            }
            return result;
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    private sealed class AdjustableWallClockTimeProvider : TimeProvider
    {
        private long _offsetTicks;

        public override DateTimeOffset GetUtcNow() =>
            TimeProvider.System.GetUtcNow()
            + TimeSpan.FromTicks(Interlocked.Read(ref _offsetTicks));

        public override long GetTimestamp() => TimeProvider.System.GetTimestamp();

        public override long TimestampFrequency => TimeProvider.System.TimestampFrequency;

        public override ITimer CreateTimer(
            TimerCallback callback,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        ) => TimeProvider.System.CreateTimer(callback, state, dueTime, period);

        internal void Advance(TimeSpan amount) => Interlocked.Add(ref _offsetTicks, amount.Ticks);
    }
}
