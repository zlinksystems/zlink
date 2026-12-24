using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests.SessionDisconnectDuringStop;

/// <summary>
/// The host of an Actor stops normally while the host of its STREAM session keeps running, and the
/// client leaves (#783). The stopping host answers a notification that its closing Spot refuses with
/// ShuttingDown, so the session host records the stop and not a handler failure.
/// </summary>
public sealed class SessionDisconnectDuringStopTests
{
    private const string Mesh = "stop";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(20);

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public async Task Notification_that_a_closing_room_refuses_is_recorded_as_the_stop(
        ZLinkUserSpotExecutionMode mode
    )
    {
        var probe = new StopProbe();
        var locations = new ZLinkInMemoryProviderLocationStore();
        using var actorHost = BuildActorHost(probe, locations, mode);
        await actorHost.StartAsync();
        using var sessionHost = await StartSessionHostAsync(probe, locations, actorHost);
        try
        {
            var actors = actorHost.Services.GetRequiredService<IZLinkActorClient>();
            var framework = actorHost.Services.GetRequiredService<IZLinkFrameworkRuntime>();
            var room = "stop-room:" + Guid.NewGuid();
            await actorHost
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate(room, "room")
                .InMesh(Mesh)
                .Async();
            await using var first = await LoginAsync(sessionHost, actors, "first", room);
            await using var second = await LoginAsync(sessionHost, actors, "second", room);
            await using var busy = await LoginAsync(sessionHost, actors, "busy", room: null);

            // The stop waits for this accepted request, so the first notification arrives after the
            // stop began and is still in its callback when the room starts to close.
            var held = actors.RequestToActor("busy", new THold()).Async<TPong>().AsTask();
            await probe.HandlerEntered.Task.WaitAsync(Limit);
            var stop = framework.ShutdownAsync(Limit).AsTask();
            Assert.Equal(ZLinkFrameworkRuntimeState.Draining, framework.Status.State);
            await first.DisposeAsync();
            await probe.CallbackEntered.Task.WaitAsync(Limit);
            var activation = actorHost
                .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                .GetMeshNodeRuntime(Mesh)
                .Spots.Single(item => item.SpotId == room);
            // In a SpotWide room the second notification waits for the turn that the first callback
            // holds, and the room closes before it gets the turn.
            if (mode == ZLinkUserSpotExecutionMode.SpotWide)
            {
                var waiting = activation._serial.PendingApplicationCount;
                await second.DisposeAsync();
                await WaitUntilAsync(() => activation._serial.PendingApplicationCount > waiting);
            }
            probe.ReleaseHandler.TrySetResult();
            await held.WaitAsync(Limit);
            await WaitUntilAsync(() => activation.HasClosingSeal);
            // A PerActor room has no such turn. It refuses the notification that arrives now.
            if (mode == ZLinkUserSpotExecutionMode.PerActor)
            {
                await second.DisposeAsync();
                await WaitUntilAsync(() => probe.Sessions["second"].Actors.Bound.Count == 0);
            }
            probe.ReleaseCallback.TrySetResult();
            var result = await stop.WaitAsync(Limit);

            Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
            Assert.Equal(1, probe.CallbackCount);
            MessageFlowDeliveryTests.WaitForDelivery();
            var (level, text) = Assert.Single(probe.DispatchErrors);
            Assert.Contains(" actor=second ", text);
            Assert.Contains(" reason=shutdown ", text);
            Assert.Equal(LogLevel.Warning, level);
        }
        finally
        {
            probe.ReleaseHandler.TrySetResult();
            probe.ReleaseCallback.TrySetResult();
            await sessionHost.StopAsync();
            await actorHost.StopAsync();
        }
    }

    // FIX2-DIAG-BEGIN
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Fix2Diag_spotwide(bool afterSeal)
    {
        var probe = new StopProbe();
        var locations = new ZLinkInMemoryProviderLocationStore();
        using var actorHost = BuildActorHost(probe, locations, ZLinkUserSpotExecutionMode.SpotWide);
        await actorHost.StartAsync();
        using var sessionHost = await StartSessionHostAsync(probe, locations, actorHost);
        var actors = actorHost.Services.GetRequiredService<IZLinkActorClient>();
        var framework = actorHost.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var room = "stop-room:" + Guid.NewGuid();
        await actorHost
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(room, "room")
            .InMesh(Mesh)
            .Async();
        await using var first = await LoginAsync(sessionHost, actors, "first", room);
        await using var second = await LoginAsync(sessionHost, actors, "second", room);
        await using var busy = await LoginAsync(sessionHost, actors, "busy", room: null);
        var runtime = actorHost.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        var activation = runtime.GetMeshNodeRuntime(Mesh).Spots.Single(i => i.SpotId == room);
        var log = new List<string>();
        void Note(string at) =>
            log.Add(
                $"{at}: spot={activation._serial.PendingApplicationCount}"
                    + $" lifecycle2={runtime.GetOrCreateActorState("second").PendingLifecycleCount}"
                    + $" bound={probe.Sessions["second"].Actors.Bound.Count}"
                    + $" seal={activation.HasClosingSeal} errors={probe.DispatchErrors.Count}"
            );
        var held = actors.RequestToActor("busy", new THold()).Async<TPong>().AsTask();
        await probe.HandlerEntered.Task.WaitAsync(Limit);
        var stop = framework.ShutdownAsync(Limit).AsTask();
        await first.DisposeAsync();
        await probe.CallbackEntered.Task.WaitAsync(Limit);
        Note("first");
        if (!afterSeal)
        {
            await second.DisposeAsync();
            await Task.Delay(500);
            Note("second-before-seal");
        }
        probe.ReleaseHandler.TrySetResult();
        await held.WaitAsync(Limit);
        await WaitUntilAsync(() => activation.HasClosingSeal);
        Note("seal");
        if (afterSeal)
        {
            await second.DisposeAsync();
            await Task.Delay(500);
            Note("second-after-seal");
        }
        probe.ReleaseCallback.TrySetResult();
        var result = await stop.WaitAsync(Limit);
        await Task.Delay(500);
        log.Add(
            $"end: {result.Outcome} callbacks={probe.CallbackCount}"
                + $" bound={probe.Sessions["second"].Actors.Bound.Count}"
        );
        log.AddRange(probe.DispatchErrors.Select(e => $"{e.Level} {e.Text}"));
        await sessionHost.StopAsync();
        await actorHost.StopAsync();
        Assert.Fail(
            $"@@V afterSeal={afterSeal} | " + string.Join(" | ", log).ReplaceLineEndings(" ")
        );
    }

    // FIX2-DIAG-END

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var limit = new CancellationTokenSource(Limit);
        while (!condition())
            await Task.Delay(5, limit.Token);
    }

    private static HostApplicationBuilder CreateBuilder(StopProbe probe)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Logging.ClearProviders();
        builder.Logging.AddProvider(probe);
        return builder;
    }

    private static IHost BuildActorHost(
        StopProbe probe,
        ZLinkInMemoryProviderLocationStore locations,
        ZLinkUserSpotExecutionMode mode
    )
    {
        var builder = CreateBuilder(probe);
        builder.Services.AddZLinkFramework(o =>
        {
            o.DisableImplicitHandlerAutoRegistration();
            o.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            o.AddLocationStore(locations);
            o.AddRelocationStore(new SynchronizedRelocationStore());
            var objects = o.AddRouteMesh(Mesh).Listen("tcp://127.0.0.1:0").Objects().Server();
            objects.AddEntrySpot<TEntry>();
            objects.AddActorFactory<TActor, TFactory>("actor", f => f.RecreateOnRelocation());
            objects.AddSpotFactory<TRoom>(
                "room",
                f => f.ExecutionMode(mode).RecreateOnRelocation()
            );
        });
        return builder.Build();
    }

    private static async Task<IHost> StartSessionHostAsync(
        StopProbe probe,
        ZLinkInMemoryProviderLocationStore locations,
        IHost actorHost
    )
    {
        var builder = CreateBuilder(probe);
        builder.Services.AddZLinkFramework(o =>
        {
            o.DisableImplicitHandlerAutoRegistration();
            o.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            o.AddLocationStore(locations);
            var mesh = o.AddRouteMesh(Mesh).Listen("tcp://127.0.0.1:0");
            mesh.Objects().Client();
            mesh.PeerConnections.Connect(
                actorHost
                    .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                    .GetListenerStatus(ZLinkListenerKind.RouteMesh, Mesh)
                    .Endpoint
            );
            o.AddStreamNode("clients")
                .Bind("tcp://127.0.0.1:0")
                .EnableActorDispatch()
                .AddSession<TSession>();
        });
        var host = builder.Build();
        await host.StartAsync();
        using var ready = new CancellationTokenSource(Limit);
        await foreach (
            var observed in host
                .Services.GetRequiredService<IZLinkRouteMeshRuntime>()
                .ObserveAsync(Mesh, ready.Token)
        )
            if (observed.Status.ReadyPeerCount >= 1)
                break;
        return host;
    }

    private static async Task<IZlinkStreamConnector> LoginAsync(
        IHost sessionHost,
        IZLinkActorClient actors,
        string actor,
        string? room
    )
    {
        var client = ZlinkStreamConnectorFactory.Create(
            new()
            {
                Endpoint = new Uri(
                    sessionHost
                        .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                        .GetListenerStatus(ZLinkListenerKind.Stream, "clients")
                        .Endpoint
                ),
                DispatchMode = ZlinkStreamDispatchMode.Immediate,
                Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
            }
        );
        await client.Connect.Async();
        await client.Request(new TLogin(actor)).Async<TPong>();
        if (room is null)
            return client;
        await actors.RequestToActor(actor, new TMove(room)).Async<TPong>();
        // Handled in the room, so the move has completed.
        await actors.RequestToActor(actor, new TInRoom()).Async<TPong>();
        return client;
    }
}

public sealed record TLogin(string Actor);

public sealed record THold;

public sealed record TMove(string Room);

public sealed record TInRoom;

public sealed record TPong;

public sealed class StopProbe : ILoggerProvider, ILogger
{
    public ConcurrentDictionary<string, IZLinkSessionContext> Sessions { get; } = new();
    public ConcurrentQueue<(LogLevel Level, string Text)> DispatchErrors { get; } = new();
    public TaskCompletionSource HandlerEntered { get; } = Signal();
    public TaskCompletionSource ReleaseHandler { get; } = Signal();
    public TaskCompletionSource CallbackEntered { get; } = Signal();
    public TaskCompletionSource ReleaseCallback { get; } = Signal();
    public int CallbackCount;

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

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
            DispatchErrors.Enqueue((logLevel, text));
    }

    public void Dispose() { }
}

public sealed class TActor(IZLinkActorContext context) : IZLinkActor
{
    public IZLinkActorContext Context { get; } = context;
}

public sealed class TFactory : IZLinkActorFactory<TActor>
{
    public ValueTask<TActor> CreateAsync(
        IZLinkActorContext context,
        CancellationToken ct = default
    ) => ValueTask.FromResult(new TActor(context));

    async ValueTask<IZLinkActor> IZLinkActorFactory.CreateAsync(
        IZLinkActorContext context,
        CancellationToken ct
    ) => await CreateAsync(context, ct);
}

public sealed class TSession(
    IZLinkSessionContext context,
    IZLinkActorManager actors,
    StopProbe probe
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
        var actorId = message.Decode<TLogin>().Actor;
        var result = await actors.GetOrCreate(actorId, "actor").InMesh("stop").Async(ct);
        var actor = result switch
        {
            ZLinkActorCreateResult.Created created => created.Actor,
            ZLinkActorCreateResult.Existing existing => existing.Actor,
            _ => throw new InvalidOperationException("Actor creation failed."),
        };
        await Context.Actors.BindAsync(actor, ct);
        probe.Sessions[actorId] = Context;
        await Context.Client.Reply(new TPong()).Async();
    }
}

public sealed class TEntry(IZLinkEntrySpotContext context) : IZLinkEntrySpot<TActor>
{
    public IZLinkEntrySpotContext Context { get; } = context;

    public void Configure()
    {
        Context.Handlers.AddActorPacket<THoldHandler, TActor>();
        Context.Handlers.AddActorPacket<TMoveHandler, TActor>();
    }

    public ValueTask OnJoinedActorAsync(TActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnDisconnectActorAsync(TActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(TActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;
}

public sealed class THoldHandler(StopProbe probe)
    : IZLinkEntrySpotActorRequestHandler<TEntry, TActor, THold, TPong>
{
    public async ValueTask<TPong> HandleAsync(
        TEntry spot,
        TActor actor,
        IZLinkMessageContext context,
        THold request,
        CancellationToken ct
    )
    {
        probe.HandlerEntered.TrySetResult();
        await probe.ReleaseHandler.Task;
        return new TPong();
    }
}

public sealed class TMoveHandler : IZLinkEntrySpotActorRequestHandler<TEntry, TActor, TMove, TPong>
{
    public ValueTask<TPong> HandleAsync(
        TEntry spot,
        TActor actor,
        IZLinkMessageContext context,
        TMove request,
        CancellationToken ct
    )
    {
        actor.Context.JoinSpot(request.Room).Defer();
        return ValueTask.FromResult(new TPong());
    }
}

public sealed class TRoom(IZLinkSpotContext context, StopProbe probe) : IZLinkSpot<TActor>
{
    public IZLinkSpotContext Context { get; } = context;

    public void Configure() => Context.Handlers.AddActorPacket<TInRoomHandler, TActor>();

    public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actor,
        ZLinkMessage request,
        CancellationToken ct
    ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

    public ValueTask OnJoinedActorAsync(TActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public async ValueTask OnDisconnectActorAsync(TActor actor, CancellationToken ct)
    {
        Interlocked.Increment(ref probe.CallbackCount);
        probe.CallbackEntered.TrySetResult();
        await probe.ReleaseCallback.Task;
    }

    public ValueTask OnLeaveActorAsync(TActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;
}

public sealed class TInRoomHandler : IZLinkSpotActorRequestHandler<TRoom, TActor, TInRoom, TPong>
{
    public ValueTask<TPong> HandleAsync(
        TRoom spot,
        TActor actor,
        IZLinkMessageContext context,
        TInRoom request,
        CancellationToken ct
    ) => ValueTask.FromResult(new TPong());
}
