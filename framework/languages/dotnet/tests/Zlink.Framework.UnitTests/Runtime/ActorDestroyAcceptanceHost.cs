using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Channels;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Timers;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests.ActorDestroyAcceptance;

/// <summary>One host whose Spot and Actor handlers run the work that a test gives them.</summary>
internal sealed class DestroyHost : IAsyncDisposable
{
    internal const string Mesh = "destroy";
    internal const string ActorType = "actor";
    internal const string RoomType = "room";
    internal const string Topic = "work";
    internal const string Target = "destroy-target";
    internal const string Other = "destroy-other";
    internal static readonly TimeSpan Limit = TimeSpan.FromSeconds(10);
    private readonly IHost _app;

    private DestroyHost(IHost app, DestroyStore store)
    {
        _app = app;
        Store = store;
        Runtime = app.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        Probe = app.Services.GetRequiredService<DestroyProbe>();
        Actors = app.Services.GetRequiredService<IZLinkActorManager>();
        Spots = app.Services.GetRequiredService<IZLinkSpotManager>();
        Repository = new ZLinkProviderLocationRepository(store.Inner);
        Runtime.ErrorSink.UnhandledCallbackException += Failures.Enqueue;
    }

    internal ZLinkFrameworkRuntime Runtime { get; }
    internal DestroyProbe Probe { get; }
    internal DestroyStore Store { get; }
    internal IZLinkActorManager Actors { get; }
    internal IZLinkSpotManager Spots { get; }

    /// <summary>Reads the shared records without the steps that a test put on the host's store.</summary>
    internal ZLinkProviderLocationRepository Repository { get; }

    internal ConcurrentQueue<Exception> Failures { get; } = new();
    internal IZLinkBackendSpotNode Node => Runtime.GetSpotNodeRuntime(Mesh).Node;
    internal ZLinkEntrySpotActivation EntrySpot =>
        Runtime.GetSpotNodeRuntime(Mesh).EntrySpotActivation!;

    internal static async Task<DestroyHost> StartAsync(
        IZLinkLocationStore? store = null,
        bool client = false,
        TimeSpan? requestTimeout = null,
        TimeSpan? pollingInterval = null
    )
    {
        var own = new DestroyStore(store ?? new ZLinkInMemoryProviderLocationStore());
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<DestroyProbe>();
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(own);
            options.ConfigureLocations().PollingInterval =
                pollingInterval ?? TimeSpan.FromMilliseconds(10);
            options.DefaultRequestTimeout = requestTimeout ?? Limit;
            var mesh = options.AddRouteMesh(Mesh).Listen("tcp://127.0.0.1:0");
            if (client)
            {
                mesh.Objects().Client();
                return;
            }
            mesh.Channel(Mesh).Server();
            mesh.Objects()
                .Server()
                .AddEntrySpot<DestroyEntry>()
                .AddSpotFactory<DestroyRoom>(RoomType, factory => factory.DisableRelocation())
                .AddActorFactory<DestroyActor, DestroyActorFactory>(
                    ActorType,
                    factory => factory.DisableRelocation()
                );
        });
        var app = builder.Build();
        try
        {
            await app.StartAsync();
            return new DestroyHost(app, own);
        }
        catch (Exception failure)
        {
            var failures = new ZLinkFailureCollector(failure);
            failures.Capture(own.Reset);
            await failures.CaptureAsync(() => DisposeAppAsync(app));
            failures.ThrowIfAny();
            throw;
        }
    }

    internal async Task<ActorRef> CreateAsync(string actorId) =>
        Assert.IsType<ZLinkActorCreateResult.Created>(await GetOrCreateAsync(actorId)).Actor;

    internal Task<ZLinkActorCreateResult> GetOrCreateAsync(string actorId = Target) =>
        Actors.GetOrCreate(actorId, ActorType).InMesh(Mesh).Async().AsTask();

    internal Task<ZLinkActorCreateResult> CreateOnlyAsync(string actorId = Target) =>
        Actors.Create(actorId, ActorType).InMesh(Mesh).Async().AsTask();

    /// <summary>Destroys the Actor with one of the two public functions.</summary>
    internal async Task DestroyAsync(string api, ActorRef actor)
    {
        if (api == "context")
        {
            Assert.True(Runtime.TryGetActorState(actor.ActorId, out var state));
            await Probe.Entry.Context.DestroyActorAsync(state.Actor!);
        }
        else
            Assert.True(await Actors.DestroyAsync(actor));
    }

    /// <summary>Runs <paramref name="work"/> in one turn and returns after that turn.</summary>
    internal async Task RunInTurnAsync(string turn, Func<Task> work)
    {
        ExceptionDispatchInfo? failure = null;
        await RunTurnAsync(
            turn,
            async () =>
            {
                try
                {
                    await work();
                }
                catch (Exception exception)
                {
                    // The turn ends normally, so the test and not the handler reports this.
                    failure = ExceptionDispatchInfo.Capture(exception);
                }
            }
        );
        failure?.Throw();
    }

    private async Task RunTurnAsync(string turn, Func<Task> work)
    {
        switch (turn)
        {
            case "closing":
                Probe.OnClosing = work;
                await EntrySpot.CloseAsync(
                    ZLinkSpotClosingDeadline.After(Limit, TimeProvider.System)
                );
                break;
            case "callback":
                Probe.OnCreate = work;
                await CreateAsync($"destroy-callback-{Guid.NewGuid():N}");
                break;
            case "handler":
                // A caller cannot address an Entry Spot, so its handler is a subscription.
                await _app
                    .Services.GetRequiredService<IZLinkSpotPublisherClient>()
                    .Publish(Mesh, Topic, new DestroyWork(Probe.Add(work, out var handled)))
                    .Async();
                await handled;
                break;
            case "timer":
                Probe.OnTick = Probe.Add(work, out var ticked);
                await using (
                    await Probe.Entry.Context.AddTimer<DestroyTimerHandler>(
                        "destroy",
                        TimeSpan.FromMilliseconds(10)
                    )
                )
                    await ticked;
                break;
            case "own":
                await RequestActorAsync(Target, work);
                break;
            case "other-actor":
                await RequestActorAsync(Other, work);
                break;
            case "room":
                await RequestSpotAsync(await CreateRoomAsync(), work);
                break;
            case "outside":
                await Task.Run(work);
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(turn), turn, null);
        }
    }

    private async Task<string> CreateRoomAsync() =>
        (
            await _app
                .Services.GetRequiredService<IZLinkSpotManager>()
                .Create(RoomType)
                .InMesh(Mesh)
                .Async()
        )
            .Spot
            .SpotId;

    /// <summary>
    /// Moves the target to a User Spot and back. Its Entry Spot runs <paramref name="joined"/>
    /// and then the Actor runs <paramref name="completed"/>, both in the turn of that Join.
    /// </summary>
    internal async Task ReturnToEntrySpotAsync(Func<Task> joined, Func<Task> completed)
    {
        await EnterRoomAsync();
        await LeaveRoomAsync(joined, completed);
    }

    /// <summary>Moves the target from its User Spot to its Entry Spot.</summary>
    internal async Task LeaveRoomAsync(Func<Task> joined, Func<Task> completed)
    {
        var ended = Probe.Add(joined, out var callback);
        Probe.OnJoined = async () => await Probe.RunAsync(new DestroyWork(ended));
        await JoinAsync(context => context.JoinEntrySpot().Defer(), completed);
        await callback;
    }

    /// <summary>Moves the target from its Entry Spot to a new User Spot.</summary>
    internal async Task EnterRoomAsync()
    {
        var room = await CreateRoomAsync();
        await JoinAsync(context => context.JoinSpot(room).Defer(), () => Task.CompletedTask);
    }

    private async Task JoinAsync(Action<IZLinkActorContext> join, Func<Task> completed)
    {
        Assert.True(Runtime.TryGetActorState(Target, out var state));
        var id = Probe.Add(completed, out var done);
        Probe.OnJoinCompleted = async () => await Probe.RunAsync(new DestroyWork(id));
        await RequestActorAsync(
            Target,
            () =>
            {
                join(state.Actor!.Context);
                return Task.CompletedTask;
            }
        );
        await done;
    }

    internal async Task RequestActorAsync(
        string actorId,
        Func<Task>? work = null,
        TimeSpan? timeout = null
    ) =>
        await _app
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new DestroyWork(Probe.Add(work, out _)))
            .Timeout(timeout ?? Runtime.Registration.DefaultRequestTimeout)
            .Async<DestroyWorkDone>();

    private async Task RequestSpotAsync(string spotId, Func<Task> work) =>
        await _app
            .Services.GetRequiredService<IZLinkSpotClient>()
            .RequestToSpot(spotId, new DestroyWork(Probe.Add(work, out _)))
            .Async<DestroyWorkDone>();

    /// <summary>
    /// Ends the Actor's session while an Entry Spot turn runs, and returns once the callback is
    /// in the queue of that Spot.
    /// </summary>
    internal async Task<Task> DisconnectAsync(string actorId)
    {
        var queue = EntrySpot._serial;
        var before = queue.ApplicationPendingCount;
        Task disconnected;
        using (ExecutionContext.SuppressFlow())
            disconnected = Task.Run(async () =>
                await Runtime.NotifyActorDisconnectedByIdAsync(actorId)
            );
        await UntilAsync(() =>
            Task.FromResult(disconnected.IsFaulted || queue.ApplicationPendingCount > before)
        );
        return disconnected;
    }

    internal async Task<string> AuthorityAsync(string actorId = Target)
    {
        if (await ReadAsync(actorId) is not { } snapshot)
            return "missing";
        if (ZLinkActorAuthorityPayloadCodec.IsClosing(snapshot))
            return "closing";
        return ZLinkActorAuthorityPayloadCodec.IsSteadyReady(snapshot.Payload.Span)
            ? "ready"
            : "sealed";
    }

    internal async Task<ZLinkAuthoritySnapshot?> ReadAsync(string actorId = Target) =>
        await Repository.ReadAuthorityAsync(ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId))
            is ZLinkAuthorityReadResult.Found found
            ? found.Snapshot
            : null;

    internal Task WaitForDestroyEndAsync(string actorId = Target) =>
        ActorDestroyTerminal.WaitAsync(Runtime, actorId);

    /// <summary>A destroy command to another node needs an established connection.</summary>
    internal async Task WaitForRouteAsync(DestroyHost owner)
    {
        using var deadline = new CancellationTokenSource(Limit);
        var target = owner.Node.RoutingId;
        var route = Node.ObservePeerRoute(target);
        while (route.ReadyGeneration == 0)
        {
            await route.Changed.WaitAsync(deadline.Token);
            route = Node.ObservePeerRoute(target);
        }
    }

    internal static async Task UntilAsync(Func<Task<bool>> condition)
    {
        using var deadline = new CancellationTokenSource(Limit);
        while (!await condition())
            await Task.Delay(1, deadline.Token);
    }

    public async ValueTask DisposeAsync()
    {
        Store.Reset();
        using var deadline = new CancellationTokenSource(Limit);
        var failures = new ZLinkFailureCollector();
        await failures.CaptureAsync(() => new ValueTask(_app.StopAsync(deadline.Token)));
        await failures.CaptureAsync(() => DisposeAppAsync(_app));
        failures.ThrowIfAny();
    }

    private static ValueTask DisposeAppAsync(IHost app)
    {
        if (app is IAsyncDisposable disposable)
            return disposable.DisposeAsync();
        app.Dispose();
        return ValueTask.CompletedTask;
    }
}

/// <summary>Puts one step before the writes and reads of the target's authority.</summary>
internal sealed class DestroyStore(IZLinkLocationStore inner) : IZLinkLocationStore
{
    private static readonly ZLinkStoreKey TargetKey =
        ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(DestroyHost.Target)
        );
    private int _reads;

    internal IZLinkLocationStore Inner => inner;

    /// <summary>Runs before a write that keeps the record, which for a destroy is Closing.</summary>
    internal StoreStep? Closing { get; set; }

    /// <summary>Runs before the write that deletes the record, the last step of a destroy.</summary>
    internal StoreStep? Delete { get; set; }

    /// <summary>Runs before the second and later reads that follow its assignment.</summary>
    internal StoreStep? LaterReads
    {
        get => Volatile.Read(ref _laterReads);
        set
        {
            Volatile.Write(ref _reads, 0);
            Volatile.Write(ref _laterReads, value);
        }
    }

    /// <summary>What the second and later reads that follow LaterReads' assignment return.</summary>
    internal ZLinkStoreReadResult? LaterResult { get; set; }

    private StoreStep? _laterReads;

    internal int Reads => Volatile.Read(ref _reads);

    internal void Reset()
    {
        foreach (var step in new[] { Closing, Delete, LaterReads })
            step?.Release.TrySetResult();
        Closing = Delete = LaterReads = null;
        LaterResult = null;
    }

    public async ValueTask<ZLinkStoreReadResult> ReadAsync(
        ZLinkStoreKey key,
        CancellationToken cancellationToken = default
    )
    {
        if (key == TargetKey && Interlocked.Increment(ref _reads) > 1 && LaterReads is { } step)
            await step.RunAsync(cancellationToken);
        if (key == TargetKey && Reads > 1 && LaterResult is { } result)
            return result;
        return await inner.ReadAsync(key, cancellationToken);
    }

    internal ValueTask<ZLinkStoreReadResult> ReadTargetRecordAsync() => inner.ReadAsync(TargetKey);

    public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
        ZLinkStoreWriteRequest request,
        CancellationToken cancellationToken = default
    )
    {
        if (
            Closing is { } closing
            && request.Mutations.Any(mutation =>
                mutation is ZLinkStoreMutation.Put put && put.Key == TargetKey
            )
        )
            await closing.RunAsync(cancellationToken);
        if (
            Delete is { } delete
            && request.Mutations.Any(mutation =>
                mutation is ZLinkStoreMutation.Delete removed && removed.Key == TargetKey
            )
        )
            await delete.RunAsync(cancellationToken);
        return await inner.WriteAsync(request, cancellationToken);
    }

    public ValueTask<ZLinkStoreScanResult> ScanAsync(
        ZLinkStoreScanRequest request,
        CancellationToken cancellationToken = default
    ) => inner.ScanAsync(request, cancellationToken);
}

/// <summary>Holds a Store call until the test releases it, and can make it fail.</summary>
internal sealed class StoreStep(Exception? failure = null)
{
    internal TaskCompletionSource Started { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal TaskCompletionSource Release { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal async Task RunAsync(CancellationToken cancellationToken)
    {
        Started.TrySetResult();
        await Release.Task.WaitAsync(cancellationToken);
        if (failure is not null)
            throw failure;
    }
}

public sealed record DestroyWork(int Id);

public sealed record DestroyWorkDone;

public sealed class DestroyProbe
{
    private readonly ConcurrentDictionary<
        int,
        (Func<Task>? Work, TaskCompletionSource Done)
    > _work = new();
    private int _nextWork;

    internal DestroyEntry Entry { get; set; } = null!;
    internal Func<Task>? OnCreate;
    internal int OnTick;
    internal Func<Task>? OnInitialize;
    internal Func<Task>? OnClosing;
    internal Func<Task>? OnJoined;
    internal Func<Task>? OnLeave;
    internal Func<Task>? OnDisconnect;
    internal Func<Task>? OnJoinCompleted;
    internal ConcurrentQueue<string> Disconnected { get; } = new();
    internal int Created;

    /// <summary>Runs the work that a test gave one callback, once.</summary>
    internal static ValueTask RunOnceAsync(ref Func<Task>? callback) =>
        Interlocked.Exchange(ref callback, null) is { } work
            ? new ValueTask(work())
            : ValueTask.CompletedTask;

    /// <summary><paramref name="done"/> completes when a handler has run the work.</summary>
    internal int Add(Func<Task>? work, out Task done)
    {
        var id = Interlocked.Increment(ref _nextWork);
        var completion = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        _work[id] = (work, completion);
        done = completion.Task;
        return id;
    }

    internal async ValueTask<DestroyWorkDone> RunAsync(DestroyWork request)
    {
        Assert.True(_work.TryRemove(request.Id, out var work));
        if (work.Work is { } run)
            await run();
        work.Done.SetResult();
        return new DestroyWorkDone();
    }
}

public sealed class DestroyActor(IZLinkActorContext context, DestroyProbe probe) : IZLinkActor
{
    public IZLinkActorContext Context { get; } = context;

    public ValueTask OnJoinCompletedAsync(
        ZLinkActorJoinCompletion completion,
        CancellationToken ct
    ) => DestroyProbe.RunOnceAsync(ref probe.OnJoinCompleted);
}

public sealed class DestroyActorFactory(DestroyProbe probe) : IZLinkActorFactory<DestroyActor>
{
    public ValueTask<DestroyActor> CreateAsync(
        IZLinkActorContext context,
        CancellationToken ct = default
    )
    {
        Interlocked.Increment(ref probe.Created);
        return ValueTask.FromResult(new DestroyActor(context, probe));
    }
}

public sealed class DestroyEntry : IZLinkEntrySpot<DestroyActor>
{
    private readonly DestroyProbe _probe;

    public DestroyEntry(IZLinkEntrySpotContext context, DestroyProbe probe)
    {
        Context = context;
        _probe = probe;
        probe.Entry = this;
    }

    public IZLinkEntrySpotContext Context { get; }

    public void Configure()
    {
        Context.Handlers.AddSubscribe<DestroyEntryHandler>(Context.MeshName, DestroyHost.Topic);
        Context.Handlers.AddActorPacket<DestroyActorHandler, DestroyActor>();
    }

    public ValueTask OnInitializeAsync(CancellationToken ct) =>
        DestroyProbe.RunOnceAsync(ref _probe.OnInitialize);

    public ValueTask OnClosingAsync(ZLinkSpotClosingContext context, CancellationToken ct) =>
        DestroyProbe.RunOnceAsync(ref _probe.OnClosing);

    public async ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
        DestroyActor actor,
        ZLinkMessage createRequest,
        CancellationToken ct
    )
    {
        await DestroyProbe.RunOnceAsync(ref _probe.OnCreate);
        return ZLinkActorCreateResponse.Accept();
    }

    public ValueTask OnJoinedActorAsync(DestroyActor actor, CancellationToken ct) =>
        DestroyProbe.RunOnceAsync(ref _probe.OnJoined);

    public ValueTask OnLeaveActorAsync(DestroyActor actor, CancellationToken ct) =>
        DestroyProbe.RunOnceAsync(ref _probe.OnLeave);

    public ValueTask OnDisconnectActorAsync(DestroyActor actor, CancellationToken ct)
    {
        _probe.Disconnected.Enqueue(actor.Context.ActorId);
        return DestroyProbe.RunOnceAsync(ref _probe.OnDisconnect);
    }
}

public sealed class DestroyRoom(IZLinkSpotContext context) : IZLinkSpot<DestroyActor>
{
    public IZLinkSpotContext Context { get; } = context;

    public void Configure()
    {
        Context.Handlers.AddPacket<DestroyRoomHandler>();
        Context.Handlers.AddActorPacket<DestroyRoomActorHandler, DestroyActor>();
    }

    public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actorId,
        ZLinkMessage request,
        CancellationToken ct
    ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

    public ValueTask OnJoinedActorAsync(DestroyActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(DestroyActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;
}

public sealed class DestroyEntryHandler(DestroyProbe probe)
    : IZLinkSpotSubscriptionHandler<DestroyEntry, DestroyWork>
{
    public async ValueTask HandleAsync(
        DestroyEntry spot,
        DestroyWork request,
        ZLinkPublishMessageContext context,
        CancellationToken ct
    ) => await probe.RunAsync(request);
}

public sealed class DestroyRoomHandler(DestroyProbe probe)
    : IZLinkSpotRequestHandler<DestroyRoom, DestroyWork, DestroyWorkDone>
{
    public ValueTask<DestroyWorkDone> HandleAsync(
        DestroyRoom spot,
        IZLinkMessageContext context,
        DestroyWork request,
        CancellationToken ct
    ) => probe.RunAsync(request);
}

public sealed class DestroyRoomActorHandler(DestroyProbe probe)
    : IZLinkSpotActorRequestHandler<DestroyRoom, DestroyActor, DestroyWork, DestroyWorkDone>
{
    public ValueTask<DestroyWorkDone> HandleAsync(
        DestroyRoom spot,
        DestroyActor actor,
        IZLinkMessageContext context,
        DestroyWork request,
        CancellationToken ct
    ) => probe.RunAsync(request);
}

public sealed class DestroyActorHandler(DestroyProbe probe)
    : IZLinkEntrySpotActorRequestHandler<DestroyEntry, DestroyActor, DestroyWork, DestroyWorkDone>
{
    public ValueTask<DestroyWorkDone> HandleAsync(
        DestroyEntry spot,
        DestroyActor actor,
        IZLinkMessageContext context,
        DestroyWork request,
        CancellationToken ct
    ) => probe.RunAsync(request);
}

public sealed class DestroyTimerHandler(DestroyProbe probe) : IZLinkSpotTimerHandler<DestroyEntry>
{
    public async ValueTask HandleAsync(DestroyEntry spot, ZLinkTimerTick tick, CancellationToken ct)
    {
        if (Interlocked.Exchange(ref probe.OnTick, 0) is not 0 and var work)
            await probe.RunAsync(new DestroyWork(work));
    }
}
