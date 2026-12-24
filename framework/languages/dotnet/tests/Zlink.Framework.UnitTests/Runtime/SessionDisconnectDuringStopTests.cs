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
                Enumerable.Range(0, 8).Select(_ => scene.LoginAsync())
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
                $"@@783 {label} outcome={result.Outcome} reason={result.Reason} callbacks={scene.Probe.CallbackCount} canceledCallbacks={scene.Probe.CanceledCallbacks} boundAfter=[{scene.DescribeBindings()}] timeline=[{string.Join(", ", scene.Probe.Timeline)}] problems={problems.Length}"
                    + string.Concat(
                        problems
                            .Take(4)
                            .Select(static item =>
                                $"\n    {item.Host} {item.Level} {item.Category}: {item.Text}\n      {item.Error?.ToString().Replace("\n", "\n      ", StringComparison.Ordinal)}"
                            )
                    )
            );
        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
        Assert.DoesNotContain(
            problems,
            static item => item.Text.Contains("zlink.dispatch_error", StringComparison.Ordinal)
        );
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

        public async Task<IZlinkStreamConnector> LoginAsync()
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
            await client.Request(new TLogin("stop-actor:" + Guid.NewGuid())).Async<TPong>();
            return client;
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

public sealed record TPong;

public sealed class StopProbe
{
    public SessionDisconnectDuringStopTests.Hold? Hold { get; set; }
    public ConcurrentDictionary<string, IZLinkActorContext> Actors { get; } = new();
    public ConcurrentQueue<string> Timeline { get; } = new();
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

public sealed class TSession(IZLinkSessionContext context, IZLinkActorManager actors)
    : IZLinkSession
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
        await Context.Client.Reply(new TPong()).Async();
    }
}

public sealed class TEntry(IZLinkEntrySpotContext context, StopProbe probe)
    : IZLinkEntrySpot<TActor>
{
    public IZLinkEntrySpotContext Context { get; } = context;

    public void Configure() => Context.Handlers.AddActorPacket<THoldHandler, TActor>();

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
