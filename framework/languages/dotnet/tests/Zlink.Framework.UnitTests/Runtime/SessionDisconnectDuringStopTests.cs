using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;
using Xunit.Abstractions;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.SessionDisconnectDuringStop;

/// <summary>
/// A client leaves its bound STREAM session while a host stops normally (#783). The stop must not
/// leave a dispatch error behind, and the Actor must still end the binding of the session.
/// </summary>
public sealed class SessionDisconnectDuringStopTests(ITestOutputHelper output)
{
    public enum Stopping
    {
        /// <summary>One host owns the session and the Actor.</summary>
        SharedOwner,

        /// <summary>The Actor owner stops; the session owner keeps running.</summary>
        ActorOwner,

        /// <summary>The session owner stops; the Actor owner keeps running.</summary>
        SessionOwner,
    }

    public enum Hold
    {
        /// <summary>The Spot callback waits on the token it receives.</summary>
        CallbackUntilCanceled,

        /// <summary>The Spot callback ends 300 ms after the stop starts.</summary>
        CallbackUntilReleased,

        /// <summary>An Actor handler that waits on its token keeps the notification queued.</summary>
        HandlerUntilCanceled,

        /// <summary>An Actor handler that ends 300 ms after the stop starts.</summary>
        HandlerUntilReleased,
    }

    public static IEnumerable<object[]> Cases() =>
        from stopping in Enum.GetValues<Stopping>()
        from hold in Enum.GetValues<Hold>()
        select new object[] { stopping, hold };

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task Client_that_left_before_the_stop_leaves_no_dispatch_error(
        Stopping stopping,
        Hold hold
    )
    {
        await using var scene = await Scene.StartAsync(stopping != Stopping.SharedOwner);
        await using var client = await scene.LoginAsync();
        var probe = scene.Probe;
        probe.Hold = hold;
        Task held = Task.CompletedTask;
        if (hold is Hold.HandlerUntilCanceled or Hold.HandlerUntilReleased)
        {
            held = scene.HoldActorAsync();
            await probe.HandlerEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }
        await client.DisposeAsync();
        if (hold is Hold.CallbackUntilCanceled or Hold.CallbackUntilReleased)
            await probe.CallbackEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        else
            await Task.Delay(200);

        var stop = scene.ShutdownAsync(stopping, TimeSpan.FromSeconds(4));
        await Task.Delay(300);
        probe.Release.TrySetResult();
        var result = await stop.WaitAsync(TimeSpan.FromSeconds(20));
        try
        {
            await held.WaitAsync(TimeSpan.FromSeconds(5));
        }
        catch (Exception error)
        {
            probe.Timeline.Enqueue("held:" + error.GetType().Name);
        }
        await Task.Delay(200);
        Check($"{stopping}/{hold}", scene, result);
    }

    [Theory]
    [InlineData(Stopping.SharedOwner)]
    [InlineData(Stopping.ActorOwner)]
    [InlineData(Stopping.SessionOwner)]
    public async Task Clients_that_leave_while_the_host_stops_leave_no_dispatch_error(
        Stopping stopping
    )
    {
        var rounds = int.Parse(Environment.GetEnvironmentVariable("DREP_ROUNDS") ?? "5");
        var failures = new List<string>();
        for (var round = 0; round < rounds; round++)
        {
            await using var scene = await Scene.StartAsync(stopping != Stopping.SharedOwner);
            var clients = await Task.WhenAll(
                Enumerable.Range(0, 8).Select(_ => scene.LoginAsync(room: round % 2 == 1))
            );
            var leaving = Task.WhenAll(
                clients.Select(
                    async (client, index) =>
                    {
                        await Task.Delay(index);
                        await client.DisposeAsync();
                    }
                )
            );
            await Task.Delay(round % 10);
            var result = await scene
                .ShutdownAsync(stopping, TimeSpan.FromSeconds(4))
                .WaitAsync(TimeSpan.FromSeconds(20));
            await leaving;
            await Task.Delay(50);
            try
            {
                Check($"{stopping}/race round={round}", scene, result, onlyErrors: true);
            }
            catch (Exception error)
            {
                failures.Add(error.Message);
            }
        }
        Report($"@@783 {stopping}/race rounds={rounds} failedRounds={failures.Count}");
        Assert.Empty(failures);
    }

    public static IEnumerable<object[]> StopSteps() =>
        from room in new[] { false, true }
        from hold in new[] { "hold:inbound", "hold:turn" }
        from step in new[]
        {
            "step:1-wait-operations",
            "step:2-drain-streams",
            "step:3-drain-spots",
            "step:4-freeze",
            "step:5-spots-canceled",
            "step:6-reset-actors",
            "step:7-stop-token",
        }
        select new object[] { room, hold, step };

    /// <summary>
    /// The Actor owner accepted the notification and reaches the callback only at the given step
    /// of its own normal stop.
    /// </summary>
    [Theory]
    [MemberData(nameof(StopSteps))]
    public async Task Notification_held_until_a_stop_step_leaves_no_dispatch_error(
        bool room,
        string hold,
        string step
    )
    {
        await using var scene = await Scene.StartAsync(remote: true);
        await using var client = await scene.LoginAsync(room);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releasedBy = "nothing";
        DrepHook.Current = async site =>
        {
            if (site == hold)
            {
                entered.TrySetResult();
                await release.Task;
            }
            else if (site == step)
            {
                releasedBy = step;
                release.TrySetResult();
                await Task.Delay(150);
            }
        };
        try
        {
            await client.DisposeAsync();
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var result = await scene
                .ShutdownAsync(Stopping.ActorOwner, TimeSpan.FromSeconds(4))
                .WaitAsync(TimeSpan.FromSeconds(20));
            await Task.Delay(200);
            Check($"held room={room} {hold} released={releasedBy}", scene, result);
        }
        finally
        {
            release.TrySetResult();
            DrepHook.Current = null;
        }
    }

    /// <summary>
    /// The Actor owner stops normally and its User Spot is in OnClosingAsync when the client
    /// leaves, so the notification reaches a Spot that is closing.
    /// </summary>
    [Fact]
    public async Task Client_that_leaves_while_the_room_is_closing_leaves_no_dispatch_error()
    {
        await using var scene = await Scene.StartAsync(remote: true);
        await using var client = await scene.LoginAsync(room: true);
        scene.Probe.HoldClosing = true;
        var stop = scene.ShutdownAsync(Stopping.ActorOwner, TimeSpan.FromSeconds(6));
        await scene.Probe.ClosingEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await client.DisposeAsync();
        await Task.Delay(300);
        scene.Probe.Release.TrySetResult();
        var result = await stop.WaitAsync(TimeSpan.FromSeconds(20));
        await Task.Delay(200);
        Check("closing room", scene, result);
    }

    /// <summary>
    /// Two clients of one SpotWide room leave after the stop has counted the accepted work. The
    /// first notification is in its callback while the room starts to close; the second waits
    /// behind it.
    /// </summary>
    [Theory]
    [InlineData("step:2-drain-streams")]
    [InlineData("step:3-drain-spots")]
    public async Task Notification_queued_in_a_room_that_closes_leaves_no_dispatch_error(
        string leave
    )
    {
        await using var scene = await Scene.StartAsync(remote: true);
        var room = "stop-room:" + Guid.NewGuid();
        await using var first = await scene.LoginAsync(room: true, room);
        await using var second = await scene.LoginAsync(room: true, room);
        scene.Probe.Hold = Hold.CallbackUntilReleased;
        DrepHook.Current = async site =>
        {
            if (site != leave)
                return;
            await first.DisposeAsync();
            await scene.Probe.CallbackEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await second.DisposeAsync();
            await Task.Delay(300);
            _ = Task.Delay(500).ContinueWith(_ => scene.Probe.Release.TrySetResult());
        };
        try
        {
            var result = await scene
                .ShutdownAsync(Stopping.ActorOwner, TimeSpan.FromSeconds(6))
                .WaitAsync(TimeSpan.FromSeconds(20));
            await Task.Delay(200);
            Check($"queued in room leave={leave}", scene, result);
        }
        finally
        {
            scene.Probe.Release.TrySetResult();
            DrepHook.Current = null;
        }
    }

    /// <summary>
    /// The notification waits behind another turn of the same Actor when the normal stop ends the
    /// Actor generation, so it is canceled before it starts.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Notification_queued_in_the_actor_when_its_generation_ends_leaves_no_dispatch_error(
        bool room
    )
    {
        await using var scene = await Scene.StartAsync(remote: true);
        await using var client = await scene.LoginAsync(room);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var occupied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var occupying = Task.CompletedTask;
        DrepHook.Current = async site =>
        {
            if (site == "step:4-freeze")
            {
                occupying = scene.OccupyActorAsync(occupied, release.Task);
                await occupied.Task.WaitAsync(TimeSpan.FromSeconds(5));
                await client.DisposeAsync();
                await Task.Delay(300);
            }
            else if (site == "step:6-reset-actors")
                _ = Task.Delay(500).ContinueWith(_ => release.TrySetResult());
        };
        try
        {
            var result = await scene
                .ShutdownAsync(Stopping.ActorOwner, TimeSpan.FromSeconds(6))
                .WaitAsync(TimeSpan.FromSeconds(20));
            await Task.Delay(200);
            Check($"queued in actor room={room} occupying={occupying.Status}", scene, result);
        }
        finally
        {
            release.TrySetResult();
            DrepHook.Current = null;
        }
    }

    private static readonly string[] Steps =
    [
        "step:1-wait-operations",
        "step:2-drain-streams",
        "step:3-drain-spots",
        "step:4-freeze",
        "step:5-spots-canceled",
        "step:6-reset-actors",
        "step:7-stop-token",
    ];

    public static IEnumerable<object[]> LeaveSteps()
    {
        foreach (var room in new[] { false, true })
        {
            foreach (var stopping in new[] { Stopping.SharedOwner, Stopping.SessionOwner })
            foreach (var leave in Steps.Take(2))
                yield return [stopping, room, leave, "none"];
            for (var leave = 0; leave < Steps.Length; leave++)
            {
                yield return [Stopping.ActorOwner, room, Steps[leave], "none"];
                for (
                    var release = leave + 1;
                    leave is > 0 and < 5 && release < Steps.Length;
                    release++
                )
                    yield return [Stopping.ActorOwner, room, Steps[leave], Steps[release]];
            }
        }
    }

    /// <summary>
    /// The client leaves when the stop reaches one step, and the Actor turn that carries the
    /// notification goes on when the stop reaches another.
    /// </summary>
    [Theory]
    [MemberData(nameof(LeaveSteps))]
    public async Task Client_that_leaves_at_a_stop_step_leaves_no_dispatch_error(
        Stopping stopping,
        bool room,
        string leave,
        string releaseAt
    )
    {
        await using var scene = await Scene.StartAsync(stopping != Stopping.SharedOwner);
        await using var client = await scene.LoginAsync(room);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reached = new ConcurrentQueue<string>();
        DrepHook.Current = async site =>
        {
            if (site.StartsWith("hold:", StringComparison.Ordinal))
            {
                reached.Enqueue(site);
                if (site == "hold:turn" && releaseAt != "none")
                    await release.Task.WaitAsync(TimeSpan.FromSeconds(3));
                return;
            }
            reached.Enqueue(site[..6]);
            if (site == leave)
            {
                await client.DisposeAsync();
                await Task.Delay(300);
            }
            if (site == releaseAt)
            {
                release.TrySetResult();
                await Task.Delay(150);
            }
        };
        try
        {
            var result = await scene
                .ShutdownAsync(stopping, TimeSpan.FromSeconds(6))
                .WaitAsync(TimeSpan.FromSeconds(25));
            await Task.Delay(200);
            Check(
                $"leaves {stopping} room={room} at={leave[..6]} release={releaseAt} reached=[{string.Join(",", reached)}]",
                scene,
                result
            );
        }
        finally
        {
            release.TrySetResult();
            DrepHook.Current = null;
        }
    }

    private void Check(
        string label,
        Scene scene,
        ZLinkFrameworkTerminationResult result,
        bool onlyErrors = false
    )
    {
        var problems = scene
            .Log.Entries.Where(static item =>
                item.Level >= LogLevel.Warning
                || item.Text.Contains("dispatch_error", StringComparison.Ordinal)
            )
            .ToArray();
        if (!onlyErrors || problems.Length != 0)
            Report(
                $"@@783 {label} outcome={result.Outcome} reason={result.Reason} callbacks={scene.Probe.CallbackCount} canceledCallbacks={scene.Probe.CanceledCallbacks} actorBinding=[{scene.DescribeBindings()}] sessionBindings=[{string.Join(",", scene.Probe.Sessions.Select(static item => item.Actors.Bound.Count))}] timeline=[{string.Join(", ", scene.Probe.Timeline)}] problems={problems.Length}"
                    + string.Concat(
                        problems
                            .Take(6)
                            .Select(static item =>
                                $"\n    {item.Host} {item.Level} {item.Category}: {item.Text}\n      {Shorten(item.Error)}"
                            )
                    )
            );
        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
        Assert.DoesNotContain(
            problems,
            static item => item.Text.Contains("zlink.dispatch_error", StringComparison.Ordinal)
        );
    }

    private static string Shorten(Exception? error)
    {
        var text = error?.ToString() ?? "";
        return text.Length > 1500 ? text[..1500] : text;
    }

    private void Report(string text)
    {
        output.WriteLine(text);
        if (Environment.GetEnvironmentVariable("DREP_OUT") is { Length: > 0 } path)
            File.AppendAllText(path, text + "\n");
    }

    private sealed class Scene : IAsyncDisposable
    {
        private readonly IHost _owner;
        private readonly IHost? _gateway;

        private Scene(IHost owner, IHost? gateway, StopProbe probe, StopLog log)
        {
            _owner = owner;
            _gateway = gateway;
            Probe = probe;
            Log = log;
        }

        public StopProbe Probe { get; }

        public StopLog Log { get; }

        public static async Task<Scene> StartAsync(bool remote)
        {
            var locations = new ZLinkInMemoryProviderLocationStore();
            var probe = new StopProbe();
            var log = new StopLog();
            var builder = CreateBuilder("actor-owner");
            builder.Services.AddZLinkFramework(o =>
            {
                Configure(o);
                var objects = o.AddRouteMesh("stop").Listen("tcp://127.0.0.1:0").Objects().Server();
                objects.AddEntrySpot<TEntry>();
                objects.AddActorFactory<TActor, TFactory>("actor", f => f.DisableRelocation());
                objects.AddSpotFactory<TRoom>(
                    "room",
                    f => f.ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide).DisableRelocation()
                );
                if (!remote)
                    AddStream(o);
            });
            var owner = builder.Build();
            await owner.StartAsync();
            if (!remote)
                return new Scene(owner, null, probe, log);

            var peer = owner
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .GetListenerStatus(ZLinkListenerKind.RouteMesh, "stop")
                .Endpoint;
            builder = CreateBuilder("session-owner");
            builder.Services.AddZLinkFramework(o =>
            {
                Configure(o);
                var mesh = o.AddRouteMesh("stop").Listen("tcp://127.0.0.1:0");
                mesh.Objects().Client();
                mesh.PeerConnections.Connect(peer);
                AddStream(o);
            });
            var gateway = builder.Build();
            await gateway.StartAsync();
            using var ready = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await foreach (
                var observed in gateway
                    .Services.GetRequiredService<IZLinkRouteMeshRuntime>()
                    .ObserveAsync("stop", ready.Token)
            )
                if (observed.Status.ReadyPeerCount >= 1)
                    break;
            return new Scene(owner, gateway, probe, log);

            HostApplicationBuilder CreateBuilder(string name)
            {
                var created = Host.CreateApplicationBuilder();
                created.Services.AddSingleton(probe);
                created.Logging.ClearProviders();
                created.Logging.AddProvider(log.For(name));
                return created;
            }

            void Configure(IZLinkFrameworkOptions o)
            {
                o.DisableImplicitHandlerAutoRegistration();
                o.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
                o.AddLocationStore(locations);
            }

            static void AddStream(IZLinkFrameworkOptions o) =>
                o.AddStreamNode("clients")
                    .Bind("tcp://127.0.0.1:0")
                    .EnableActorDispatch()
                    .AddSession<TSession>();
        }

        public async Task<IZlinkStreamConnector> LoginAsync(
            bool room = false,
            string? roomId = null
        )
        {
            var endpoint = (_gateway ?? _owner)
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .GetListenerStatus(ZLinkListenerKind.Stream, "clients")
                .Endpoint;
            var client = ZlinkStreamConnectorFactory.Create(
                new()
                {
                    Endpoint = new Uri(endpoint),
                    DispatchMode = ZlinkStreamDispatchMode.Immediate,
                    Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                }
            );
            await client.Connect.Async();
            var actor = "stop-actor:" + Guid.NewGuid();
            await client.Request(new TLogin(actor)).Async<TPong>();
            if (!room)
                return client;
            roomId ??= "stop-room:" + Guid.NewGuid();
            await _owner
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate(roomId, "room")
                .InMesh("stop")
                .Async();
            var actors = _owner.Services.GetRequiredService<IZLinkActorClient>();
            await actors.RequestToActor(actor, new TMove(roomId)).Async<TPong>();
            await actors.RequestToActor(actor, new TWhere()).Async<TPong>();
            Assert.Equal(roomId, Probe.Actors[actor].SpotId);
            return client;
        }

        /// <summary>Holds one turn of the only Actor until <paramref name="release"/> ends.</summary>
        public Task OccupyActorAsync(TaskCompletionSource entered, Task release)
        {
            var runtime = _owner.Services.GetRequiredService<ZLinkFrameworkRuntime>();
            Assert.True(runtime.TryGetActorState(Probe.Actors.Keys.Single(), out var state));
            return state
                .ExecuteSessionDisconnectAsync(
                    async _ =>
                    {
                        entered.TrySetResult();
                        await release;
                    },
                    CancellationToken.None
                )
                .AsTask();
        }

        public Task HoldActorAsync() =>
            _owner
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(Probe.Actors.Keys.Single(), new THold())
                .Async<TPong>()
                .AsTask();

        public Task<ZLinkFrameworkTerminationResult> ShutdownAsync(
            Stopping stopping,
            TimeSpan deadline
        ) =>
            (stopping == Stopping.SessionOwner ? _gateway! : _owner)
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .ShutdownAsync(deadline)
                .AsTask();

        /// <summary>What the Actor owner still knows about the session after the stop.</summary>
        public string DescribeBindings()
        {
            var runtime = _owner.Services.GetRequiredService<ZLinkFrameworkRuntime>();
            return string.Join(
                ", ",
                Probe
                    .Actors.Keys.Select(actorId =>
                        !runtime.TryGetActorState(actorId, out var state) ? "no-state"
                        : state.TryGetBoundSession(out _) ? "bound"
                        : "unbound"
                    )
                    .Distinct()
            );
        }

        public async ValueTask DisposeAsync()
        {
            Probe.Release.TrySetResult();
            foreach (var host in new[] { _gateway, _owner })
            {
                if (host is null)
                    continue;
                await host.StopAsync();
                host.Dispose();
            }
        }
    }

    public sealed record StopEntry(
        string Host,
        LogLevel Level,
        string Category,
        string Text,
        Exception? Error
    );

    public sealed class StopLog
    {
        public ConcurrentQueue<StopEntry> Entries { get; } = new();

        public ILoggerProvider For(string host) => new Provider(this, host);

        private sealed class Provider(StopLog log, string host) : ILoggerProvider
        {
            public ILogger CreateLogger(string categoryName) => new Logger(log, host, categoryName);

            public void Dispose() { }
        }

        private sealed class Logger(StopLog log, string host, string category) : ILogger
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
            ) =>
                log.Entries.Enqueue(
                    new StopEntry(host, logLevel, category, formatter(state, exception), exception)
                );
        }
    }
}

public sealed record TLogin(string Actor);

public sealed record THold;

public sealed record TMove(string Room);

public sealed record TWhere;

public sealed record TPong;

public sealed class StopProbe
{
    public SessionDisconnectDuringStopTests.Hold? Hold { get; set; }
    public ConcurrentDictionary<string, IZLinkActorContext> Actors { get; } = new();
    public ConcurrentQueue<string> Timeline { get; } = new();
    public ConcurrentQueue<IZLinkSessionContext> Sessions { get; } = new();
    public bool HoldClosing { get; set; }
    public TaskCompletionSource ClosingEntered { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource CallbackEntered { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource HandlerEntered { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource Release { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public int CallbackCount;
    public int CanceledCallbacks;
}

public sealed class TActor(IZLinkActorContext context) : IZLinkActor
{
    public IZLinkActorContext Context { get; } = context;
}

public sealed class TFactory(StopProbe probe) : IZLinkActorFactory<TActor>
{
    public ValueTask<TActor> CreateAsync(IZLinkActorContext context, CancellationToken ct = default)
    {
        probe.Actors[context.ActorId] = context;
        return ValueTask.FromResult(new TActor(context));
    }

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
        var result = await actors
            .GetOrCreate(message.Decode<TLogin>().Actor, "actor")
            .InMesh("stop")
            .Async(ct);
        var actor = result switch
        {
            ZLinkActorCreateResult.Created created => created.Actor,
            ZLinkActorCreateResult.Existing existing => existing.Actor,
            _ => throw new InvalidOperationException("Actor creation failed."),
        };
        await Context.Actors.BindAsync(actor, ct);
        probe.Sessions.Enqueue(Context);
        await Context.Client.Reply(new TPong()).Async();
    }
}

public sealed class TEntry(IZLinkEntrySpotContext context, StopProbe probe)
    : IZLinkEntrySpot<TActor>
{
    public IZLinkEntrySpotContext Context { get; } = context;

    public void Configure()
    {
        Context.Handlers.AddActorPacket<THoldHandler, TActor>();
        Context.Handlers.AddActorPacket<TMoveHandler, TActor>();
    }

    public ValueTask OnJoinedActorAsync(TActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public async ValueTask OnDisconnectActorAsync(TActor actor, CancellationToken ct)
    {
        Interlocked.Increment(ref probe.CallbackCount);
        probe.CallbackEntered.TrySetResult();
        try
        {
            if (probe.Hold == SessionDisconnectDuringStopTests.Hold.CallbackUntilCanceled)
                await Task.Delay(TimeSpan.FromSeconds(15), ct);
            else if (probe.Hold == SessionDisconnectDuringStopTests.Hold.CallbackUntilReleased)
                await probe.Release.Task;
        }
        catch (OperationCanceledException)
        {
            Interlocked.Increment(ref probe.CanceledCallbacks);
            probe.Timeline.Enqueue("callback-canceled");
            throw;
        }
    }

    public ValueTask OnLeaveActorAsync(TActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;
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

    public void Configure() => Context.Handlers.AddActorPacket<TWhereHandler, TActor>();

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
        if (probe.Hold == SessionDisconnectDuringStopTests.Hold.CallbackUntilReleased)
            await probe.Release.Task;
    }

    public async ValueTask OnClosingAsync(ZLinkSpotClosingContext context, CancellationToken ct)
    {
        probe.ClosingEntered.TrySetResult();
        if (probe.HoldClosing)
            await probe.Release.Task;
    }

    public ValueTask OnLeaveActorAsync(TActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;
}

public sealed class TWhereHandler : IZLinkSpotActorRequestHandler<TRoom, TActor, TWhere, TPong>
{
    public ValueTask<TPong> HandleAsync(
        TRoom spot,
        TActor actor,
        IZLinkMessageContext context,
        TWhere request,
        CancellationToken ct
    ) => ValueTask.FromResult(new TPong());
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
        try
        {
            if (probe.Hold == SessionDisconnectDuringStopTests.Hold.HandlerUntilCanceled)
                await Task.Delay(TimeSpan.FromSeconds(15), ct);
            else
                await probe.Release.Task;
        }
        catch (OperationCanceledException)
        {
            probe.Timeline.Enqueue("handler-canceled");
            throw;
        }
        return new TPong();
    }
}
