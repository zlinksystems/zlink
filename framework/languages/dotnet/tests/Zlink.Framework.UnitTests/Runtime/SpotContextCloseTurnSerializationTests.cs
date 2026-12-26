using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using Xunit.Abstractions;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class SpotContextCloseTurnSerializationTests(ITestOutputHelper output)
{
    private const string MeshName = "context-close-turn-tests";
    private const string RoomType = "turn-room";
    private const string InstanceType = "turn-instance";
    private const string ActorType = "turn-actor";
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task JoinedSpot_UnawaitedContextClose_SerializesQueuedTurnAndRemainsOpen(
        bool asyncHold
    )
    {
        var state = new TurnTestState(asyncHold);
        await using var host = await StartHostAsync(state);
        var spots = host.Services.GetRequiredService<IZLinkSpotManager>();
        var actors = host.Services.GetRequiredService<IZLinkActorManager>();
        var actorClient = host.Services.GetRequiredService<IZLinkActorClient>();
        var spotClient = host.Services.GetRequiredService<IZLinkSpotClient>();

        var spotId = $"joined-{Guid.NewGuid():N}";
        var actorId = $"actor-{Guid.NewGuid():N}";
        await spots.GetOrCreate(spotId, RoomType).InMesh(MeshName).Async();
        Assert.IsType<ZLinkActorCreateResult.Created>(
            await actors.GetOrCreate(actorId, ActorType).InMesh(MeshName).Async()
        );

        await actorClient
            .RequestToActor(actorId, new JoinTargetSpot(spotId))
            .Timeout(Timeout)
            .Async<TurnReply>();
        await state.ActorJoined.Task.WaitAsync(Timeout);

        var msg1Task = SendAsync(spotClient, spotId, 1);
        await state.H1Entered.Task.WaitAsync(Timeout);
        var msg2Task = SendAsync(spotClient, spotId, 2);
        state.ReleaseMsg1WaitForQueue.TrySetResult();

        var replies = await Task.WhenAll(msg1Task, msg2Task).WaitAsync(Timeout);
        var closeResult = await (await state.CloseTaskSource.Task.WaitAsync(Timeout)).WaitAsync(
            Timeout
        );
        var msg3Reply = await spotClient
            .RequestToSpot(spotId, new TurnRequest(3))
            .Timeout(Timeout)
            .Async<TurnReply>();

        DumpLog(
            $"JoinedSpot(asyncHold={asyncHold})",
            state,
            $"msg1={replies[0].Status} msg2={replies[1].Status} msg3={msg3Reply.Status} closeResult={closeResult}"
        );

        Assert.True(state.JoinedActorCountBeforeClose > 0);
        Assert.True(state.PendingBeforeClose >= 2);
        Assert.False(state.TurnSuspendedAfterCloseCall);
        Assert.False(closeResult);
        Assert.False(state.OnClosingRan);
        Assert.True(state.H2Ran);
        Assert.Equal(1, state.MaxActive);
        Assert.False(state.H2EnteredBeforeH1Exited);
        Assert.False(state.H1SawH2Mutation);
        Assert.StartsWith("ok;", replies[0].Status);
        Assert.StartsWith("ok;h1Exited=True", replies[1].Status);
        Assert.StartsWith("ok;", msg3Reply.Status);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EmptyUserSpot_UnawaitedContextClose_SerializesTurnAndClosesAfterExit(
        bool asyncHold
    )
    {
        var state = new TurnTestState(asyncHold);
        await using var host = await StartHostAsync(state);
        var spots = host.Services.GetRequiredService<IZLinkSpotManager>();
        var spotClient = host.Services.GetRequiredService<IZLinkSpotClient>();

        var spotId = $"empty-{Guid.NewGuid():N}";
        await spots.GetOrCreate(spotId, RoomType).InMesh(MeshName).Async();

        var msg1Task = SendAsync(spotClient, spotId, 1);
        await state.H1Entered.Task.WaitAsync(Timeout);
        var msg2Task = SendAsync(spotClient, spotId, 2);
        state.ReleaseMsg1WaitForQueue.TrySetResult();

        var msg1Reply = await msg1Task.WaitAsync(Timeout);
        TurnReply? msg2Reply = null;
        ZLinkFrameworkException? msg2CloseError = null;
        try
        {
            msg2Reply = await msg2Task.WaitAsync(Timeout);
        }
        catch (ZLinkFrameworkException ex) when (ex.Kind == ZLinkFrameworkErrorKind.NotFound)
        {
            msg2CloseError = ex;
        }
        var closeResult = await (await state.CloseTaskSource.Task.WaitAsync(Timeout)).WaitAsync(
            Timeout
        );
        await state.OnClosingCompleted.Task.WaitAsync(Timeout);

        var msg2Summary = msg2CloseError is not null
            ? $"ex:{msg2CloseError.Kind}"
            : msg2Reply!.Status;
        DumpLog(
            $"EmptyUserSpot(asyncHold={asyncHold})",
            state,
            $"msg1={msg1Reply.Status} msg2={msg2Summary} closeResult={closeResult}"
        );

        Assert.Equal(0, state.JoinedActorCountBeforeClose);
        Assert.True(state.PendingBeforeClose >= 2);
        Assert.False(state.TurnSuspendedAfterCloseCall);
        Assert.True(closeResult);
        Assert.True(state.OnClosingRan);
        Assert.True(state.H1ExitedWhenOnClosingRan);
        Assert.Equal(1, state.MaxActive);
        Assert.False(state.H2EnteredBeforeH1Exited);
        Assert.False(state.H1SawH2Mutation);
        Assert.StartsWith("ok;", msg1Reply.Status);
        if (msg2CloseError is not null)
        {
            Assert.Equal(ZLinkFrameworkErrorKind.NotFound, msg2CloseError.Kind);
            Assert.False(state.H2Ran);
        }
        else
        {
            Assert.NotNull(msg2Reply);
            Assert.True(state.H2Ran);
            Assert.StartsWith("ok;h1Exited=True", msg2Reply.Status);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task InstanceSpot_UnawaitedContextClose_SerializesTurnAndClosesAfterExit(
        bool asyncHold
    )
    {
        var state = new TurnTestState(asyncHold);
        await using var host = await StartHostAsync(state);
        var spotClient = host.Services.GetRequiredService<IZLinkSpotClient>();

        var spotId = $"inst-{Guid.NewGuid():N}";

        var msg1Task = SendAsync(spotClient, spotId, 1, InstanceType);
        await state.H1Entered.Task.WaitAsync(Timeout);
        var msg2Task = SendAsync(spotClient, spotId, 2, InstanceType);
        state.ReleaseMsg1WaitForQueue.TrySetResult();

        var replies = await Task.WhenAll(msg1Task, msg2Task).WaitAsync(Timeout);
        var closeResult = await (await state.CloseTaskSource.Task.WaitAsync(Timeout)).WaitAsync(
            Timeout
        );
        await state.OnClosingCompleted.Task.WaitAsync(Timeout);

        DumpLog(
            $"InstanceSpot(asyncHold={asyncHold})",
            state,
            $"msg1={replies[0].Status} msg2={replies[1].Status} closeResult={closeResult}"
        );

        Assert.True(state.PendingBeforeClose >= 2);
        Assert.False(state.TurnSuspendedAfterCloseCall);
        Assert.True(closeResult);
        Assert.True(state.OnClosingRan);
        Assert.True(state.H1ExitedWhenOnClosingRan);
        Assert.True(state.H2Ran);
        Assert.Equal(1, state.MaxActive);
        Assert.False(state.H2EnteredBeforeH1Exited);
        Assert.False(state.H1SawH2Mutation);
        Assert.StartsWith("ok;", replies[0].Status);
        Assert.StartsWith("ok;h1Exited=True", replies[1].Status);
    }

    private void DumpLog(string label, TurnTestState state, string summary)
    {
        output.WriteLine(
            $"{label}: maxActive={state.MaxActive} h2BeforeH1Exit={state.H2EnteredBeforeH1Exited} "
                + $"h2Ran={state.H2Ran} h1SawH2Mutation={state.H1SawH2Mutation} "
                + $"turnSuspended={state.TurnSuspendedAfterCloseCall} "
                + $"joinedBeforeClose={state.JoinedActorCountBeforeClose} pendingBeforeClose={state.PendingBeforeClose} "
                + $"onClosingRan={state.OnClosingRan} h1ExitedWhenOnClosingRan={state.H1ExitedWhenOnClosingRan} | {summary}"
        );
        foreach (var entry in state.Events)
            output.WriteLine($"  {entry}");
    }

    private static async Task<TurnReply> SendAsync(
        IZLinkSpotClient client,
        string spotId,
        int id,
        string? instanceType = null
    )
    {
        var call = client.RequestToSpot(spotId, new TurnRequest(id));
        if (instanceType is not null)
            call = call.InstanceSpot(instanceType).InMesh(MeshName);
        return await call.Timeout(Timeout).Async<TurnReply>();
    }

    private static async Task<TestHost> StartHostAsync(TurnTestState state)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(state);
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.UseTestLocationStore();
            options.AddRelocationStore(new InMemoryRelocationStore());
            options.DefaultRequestTimeout = Timeout;
            options
                .AddRouteMesh(MeshName)
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server()
                .AddEntrySpot<TurnEntrySpot>()
                .AddSpotFactory<TurnRoomSpot>(
                    RoomType,
                    factory =>
                        factory
                            .ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide)
                            .DisableRelocation()
                )
                .AddInstanceSpotFactory<TurnInstanceSpot>(
                    InstanceType,
                    factory => factory.DisableRelocation()
                )
                .AddActorFactory<TurnActor, TurnActorFactory>(
                    ActorType,
                    factory => factory.DisableRelocation()
                );
        });
        var app = builder.Build();
        await app.StartAsync();
        return new TestHost(app);
    }

    private sealed class TestHost(IHost app) : IAsyncDisposable
    {
        public IServiceProvider Services => app.Services;

        public async ValueTask DisposeAsync()
        {
            await app.StopAsync();
            app.Dispose();
        }
    }

    private sealed record TurnRequest(int Id);

    private sealed record TurnReply(int Id, string Status);

    private sealed record JoinTargetSpot(string SpotId);

    private sealed class TurnTestState(bool asyncHold)
    {
        private readonly Stopwatch _clock = Stopwatch.StartNew();

        public bool AsyncHold { get; } = asyncHold;
        public ConcurrentQueue<string> Events { get; } = new();
        public TaskCompletionSource ActorJoined { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource H1Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseMsg1WaitForQueue { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<Task<bool>> CloseTaskSource { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource OnClosingCompleted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int Active;
        public int MaxActive;
        public int H1ExitedFlag;
        public bool H2EnteredBeforeH1Exited;
        public bool H2Ran;
        public bool H1SawH2Mutation;
        public int SpotOwnerTag;
        public int JoinedActorCountBeforeClose = -1;
        public int PendingBeforeClose = -1;
        public bool TurnSuspendedAfterCloseCall = true;
        public bool OnClosingRan;
        public bool H1ExitedWhenOnClosingRan;

        public void Log(string message) =>
            Events.Enqueue(
                $"t={_clock.Elapsed.TotalMilliseconds:F2}ms tid={Environment.CurrentManagedThreadId} active={Volatile.Read(ref Active)} {message}"
            );

        public void RecordMaxActive(int current)
        {
            while (true)
            {
                var observed = Volatile.Read(ref MaxActive);
                if (current <= observed)
                    return;
                if (Interlocked.CompareExchange(ref MaxActive, current, observed) == observed)
                    return;
            }
        }

        public async ValueTask<TurnReply> HandleAsync(
            ZLinkSpotActivation activation,
            Func<ValueTask<bool>> invokeClose,
            TurnRequest request,
            CancellationToken ct
        )
        {
            var active = Interlocked.Increment(ref Active);
            RecordMaxActive(active);
            try
            {
                if (request.Id == 1)
                {
                    Log($"H1_enter spot={activation.SpotId} joined={activation.JoinedActorCount}");
                    Volatile.Write(ref SpotOwnerTag, 1);
                    H1Entered.TrySetResult();

                    await ReleaseMsg1WaitForQueue.Task.WaitAsync(Timeout, ct);
                    var waitSw = Stopwatch.StartNew();
                    while (
                        activation._serial.PendingApplicationCount < 2 && waitSw.Elapsed < Timeout
                    )
                        await Task.Delay(5, ct);

                    JoinedActorCountBeforeClose = activation.JoinedActorCount;
                    PendingBeforeClose = activation._serial.PendingApplicationCount;
                    Log(
                        $"H1_before_close joined={JoinedActorCountBeforeClose} pending={PendingBeforeClose} asyncHold={AsyncHold}"
                    );

                    var turn = ZLinkSerialTurn.Current;
                    Assert.NotNull(turn);
                    var closeTask = invokeClose().AsTask();
                    TurnSuspendedAfterCloseCall = turn.Suspended.IsCompleted;
                    CloseTaskSource.TrySetResult(closeTask);
                    Log(
                        $"H1_after_close_call completed={closeTask.IsCompleted} status={closeTask.Status} turnSuspended={TurnSuspendedAfterCloseCall}"
                    );

                    if (AsyncHold)
                    {
                        Log("H1_hold_async_start");
                        await Task.Delay(150);
                        Log("H1_hold_async_end");
                    }
                    else
                    {
                        Log("H1_hold_sync_start");
                        Thread.Sleep(150);
                        Log("H1_hold_sync_end");
                    }

                    var tagAfterHold = Volatile.Read(ref SpotOwnerTag);
                    H1SawH2Mutation = tagAfterHold != 1;
                    Volatile.Write(ref SpotOwnerTag, 100);
                    Log($"H1_after_hold observedTag={tagAfterHold}");
                    return new TurnReply(1, $"ok;sawH2Mutation={H1SawH2Mutation}");
                }

                if (request.Id == 2)
                {
                    H2Ran = true;
                    var h1Exited = Volatile.Read(ref H1ExitedFlag) != 0;
                    if (!h1Exited)
                        H2EnteredBeforeH1Exited = true;
                    var beforeTag = Volatile.Read(ref SpotOwnerTag);
                    Volatile.Write(ref SpotOwnerTag, 2);
                    Log($"H2_enter h1Exited={h1Exited} active={active} beforeTag={beforeTag}");
                    return new TurnReply(2, $"ok;h1Exited={h1Exited};beforeTag={beforeTag}");
                }

                Log($"H{request.Id}_enter active={active}");
                return new TurnReply(request.Id, $"ok;id={request.Id}");
            }
            finally
            {
                if (request.Id == 1)
                    Volatile.Write(ref H1ExitedFlag, 1);
                var after = Interlocked.Decrement(ref Active);
                Log($"H{request.Id}_exit activeAfter={after}");
            }
        }
    }

    private sealed class TurnEntrySpot(IZLinkEntrySpotContext context) : IZLinkEntrySpot<TurnActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure() =>
            Context.Handlers.AddActorPacket<JoinTargetSpotHandler, TurnActor>();

        public ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
            TurnActor actor,
            ZLinkMessage createRequest,
            CancellationToken ct
        ) => ValueTask.FromResult(ZLinkActorCreateResponse.Accept());

        public ValueTask OnJoinedActorAsync(TurnActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(TurnActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectActorAsync(TurnActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    private sealed class TurnActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    private sealed class TurnActorFactory : IZLinkActorFactory<TurnActor>
    {
        public ValueTask<TurnActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken ct = default
        ) => ValueTask.FromResult(new TurnActor(context));
    }

    private sealed class JoinTargetSpotHandler
        : IZLinkEntrySpotActorRequestHandler<TurnEntrySpot, TurnActor, JoinTargetSpot, TurnReply>
    {
        public ValueTask<TurnReply> HandleAsync(
            TurnEntrySpot spot,
            TurnActor actor,
            IZLinkMessageContext context,
            JoinTargetSpot request,
            CancellationToken ct
        )
        {
            actor.Context.JoinSpot(request.SpotId).Defer();
            return ValueTask.FromResult(new TurnReply(0, "joining"));
        }
    }

    private sealed class TurnRoomSpot(IZLinkSpotContext context, TurnTestState state)
        : IZLinkSpot<TurnActor>
    {
        public IZLinkSpotContext Context { get; } = context;

        public void Configure() => Context.Handlers.AddPacket<TurnRoomRequestHandler>();

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken ct
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public ValueTask OnJoinedActorAsync(TurnActor actor, CancellationToken ct)
        {
            state.ActorJoined.TrySetResult();
            return ValueTask.CompletedTask;
        }

        public ValueTask OnLeaveActorAsync(TurnActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnClosingAsync(
            ZLinkSpotClosingContext closingContext,
            CancellationToken cleanupCancellationToken
        )
        {
            state.OnClosingRan = true;
            state.H1ExitedWhenOnClosingRan = Volatile.Read(ref state.H1ExitedFlag) != 0;
            state.Log(
                $"OnClosingAsync reason={closingContext.Reason} h1Exited={state.H1ExitedWhenOnClosingRan}"
            );
            state.OnClosingCompleted.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class TurnRoomRequestHandler(TurnTestState state)
        : IZLinkSpotRequestHandler<TurnRoomSpot, TurnRequest, TurnReply>
    {
        public ValueTask<TurnReply> HandleAsync(
            TurnRoomSpot spot,
            IZLinkMessageContext context,
            TurnRequest request,
            CancellationToken ct
        ) =>
            state.HandleAsync(
                (ZLinkSpotActivation)spot.Context,
                () => spot.Context.CloseAsync(CancellationToken.None),
                request,
                ct
            );
    }

    private sealed class TurnInstanceSpot(IZLinkInstanceSpotContext context, TurnTestState state)
        : IZLinkInstanceSpot
    {
        public IZLinkInstanceSpotContext Context { get; } = context;

        public void Configure() => Context.Handlers.AddPacket<TurnInstanceRequestHandler>();

        public ValueTask OnClosingAsync(
            ZLinkSpotClosingContext closingContext,
            CancellationToken cleanupCancellationToken
        )
        {
            state.OnClosingRan = true;
            state.H1ExitedWhenOnClosingRan = Volatile.Read(ref state.H1ExitedFlag) != 0;
            state.Log(
                $"OnClosingAsync reason={closingContext.Reason} h1Exited={state.H1ExitedWhenOnClosingRan}"
            );
            state.OnClosingCompleted.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class TurnInstanceRequestHandler(TurnTestState state)
        : IZLinkSpotRequestHandler<TurnInstanceSpot, TurnRequest, TurnReply>
    {
        public ValueTask<TurnReply> HandleAsync(
            TurnInstanceSpot spot,
            IZLinkMessageContext context,
            TurnRequest request,
            CancellationToken ct
        ) =>
            state.HandleAsync(
                (ZLinkSpotActivation)spot.Context,
                () => spot.Context.CloseAsync(CancellationToken.None),
                request,
                ct
            );
    }
}
