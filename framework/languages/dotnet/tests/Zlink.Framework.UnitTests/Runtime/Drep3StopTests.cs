using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit.Abstractions;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Channels;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Host relocation flow §14: a handler that ignores its cancellation does not keep the host
/// past its Shutdown deadline, and the next host can use the same address.
/// </summary>
public sealed class Drep3StopTests(ITestOutputHelper output)
{
    private const string Mesh = "drep3-mesh";
    private const string Channel = "drep3-channel";
    private const string TypeName = "drep3-object";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(20);
    private static readonly TimeSpan Deadline = TimeSpan.FromMilliseconds(500);
    private static readonly TimeSpan AfterDeadline = TimeSpan.FromSeconds(8);

    public enum Work
    {
        ClientServer,
        Fanout,
        MeshNode,
        MeshChannel,
        SpotLocal,
        SpotRemote,
        ActorLocal,
        ActorRemote,
    }

    [Theory]
    [InlineData(Work.ClientServer)]
    [InlineData(Work.Fanout)]
    [InlineData(Work.MeshNode)]
    [InlineData(Work.MeshChannel)]
    [InlineData(Work.SpotLocal)]
    [InlineData(Work.SpotRemote)]
    [InlineData(Work.ActorLocal)]
    [InlineData(Work.ActorRemote)]
    public async Task Shutdown_returns_at_its_deadline(Work work)
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var probe = new Probe();
        var port = FreePort();
        using var server = Build(store, probe, work, port);
        await server.StartAsync();
        using var caller = work is Work.Fanout or Work.SpotLocal or Work.ActorLocal
            ? null
            : BuildCaller(store, work, port);
        if (caller is not null)
            await caller.StartAsync();
        var runtime = server.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        Task<ZLinkFrameworkTerminationResult>? shutdown = null;
        var facts = "";
        var returned = false;
        try
        {
            if (work is Work.SpotLocal or Work.SpotRemote)
                await server
                    .Services.GetRequiredService<IZLinkSpotManager>()
                    .GetOrCreate("held-spot", TypeName)
                    .InMesh(Mesh)
                    .Request(ZLinkMessage.Empty)
                    .Timeout(Limit)
                    .Async();
            if (work is Work.ActorLocal or Work.ActorRemote)
                Assert.IsType<ZLinkActorCreateResult.Created>(
                    await server
                        .Services.GetRequiredService<IZLinkActorManager>()
                        .GetOrCreate("held-actor", TypeName)
                        .InMesh(Mesh)
                        .Request(ZLinkMessage.Empty)
                        .Timeout(Limit)
                        .Async()
                );
            var clock = Stopwatch.StartNew();
            string? lastError = null;
            while (!probe.Entered.Task.IsCompleted)
            {
                Assert.True(clock.Elapsed < Limit, $"setup: no handler ran. {lastError}");
                var call = SendAsync((caller ?? server).Services);
                _ = call.ContinueWith(
                    task => lastError = task.Exception!.InnerException!.Message,
                    TaskContinuationOptions.OnlyOnFaulted
                );
                await Task.WhenAny(probe.Entered.Task, Task.Delay(1000));
            }

            clock.Restart();
            shutdown = runtime.ShutdownAsync(Deadline).AsTask();
            await Task.WhenAny(shutdown, Task.Delay(Deadline + AfterDeadline));
            returned = shutdown.IsCompleted;
            facts = returned
                ? $"returned at {clock.ElapsedMilliseconds} ms: {await ResultAsync(shutdown)}"
                : $"pending at {clock.ElapsedMilliseconds} ms";
            facts += $", handlers entered={probe.EnteredCount} canceled={probe.CanceledCount} ended={probe.EndedCount}";
            if (returned)
                facts += $", same address: {await RestartAsync()}";
        }
        finally
        {
            var clock = Stopwatch.StartNew();
            probe.Release.TrySetResult();
            if (shutdown is not null)
            {
                await Task.WhenAny(shutdown, Task.Delay(Limit));
                if (!returned)
                    facts +=
                        $", after the handler ended: {(shutdown.IsCompleted ? $"returned in {clock.ElapsedMilliseconds} ms: {await ResultAsync(shutdown)}" : "pending")}, same address: {await RestartAsync()}";
            }
            if (caller is not null)
                await caller.StopAsync();
            await server.StopAsync();
        }
        output.WriteLine($"@@FACT {work} {facts}");
        Assert.True(returned, facts);
        var result = await shutdown!;
        Assert.True(
            result.Outcome == ZLinkFrameworkTerminationOutcome.ForceStopped
                && result.Reason == ZLinkFrameworkTerminationReason.DeadlineExceeded
                && facts.Contains("same address: started"),
            facts
        );

        async Task<string> RestartAsync()
        {
            using var next = Build(new ZLinkInMemoryProviderLocationStore(), new Probe(), work, port);
            try
            {
                await next.StartAsync().WaitAsync(Limit);
                await next.StopAsync().WaitAsync(Limit);
                return "started";
            }
            catch (Exception error)
            {
                return $"{error.GetType().Name}: {error.Message}";
            }
        }

        async Task SendAsync(IServiceProvider services)
        {
            var message = new Hold("hold");
            switch (work)
            {
                case Work.ClientServer:
                case Work.MeshChannel:
                    await services
                        .GetRequiredService<IZLinkRouteClient>()
                        .RequestToChannel(Channel, message)
                        .Timeout(Limit)
                        .Async<Held>();
                    break;
                case Work.MeshNode:
                    await services
                        .GetRequiredService<IZLinkRouteClient>()
                        .RequestToNode(
                            Mesh,
                            server
                                .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                                .GetMeshNodeRuntime(Mesh)
                                .Node.RoutingId,
                            message
                        )
                        .Timeout(Limit)
                        .Async<Held>();
                    break;
                case Work.Fanout:
                    await services
                        .GetRequiredService<IZLinkFanoutClient>()
                        .Publish(Channel, message)
                        .Async();
                    break;
                case Work.SpotLocal:
                case Work.SpotRemote:
                    await services
                        .GetRequiredService<IZLinkSpotClient>()
                        .RequestToSpot("held-spot", message)
                        .Timeout(Limit)
                        .Async<Held>();
                    break;
                default:
                    await services
                        .GetRequiredService<IZLinkActorClient>()
                        .RequestToActor("held-actor", message)
                        .Timeout(Limit)
                        .Async<Held>();
                    break;
            }
        }
    }

    private static async Task<string> ResultAsync(Task<ZLinkFrameworkTerminationResult> shutdown)
    {
        try
        {
            var result = await shutdown;
            return $"{result.Outcome}/{result.Reason}";
        }
        catch (Exception error)
        {
            return $"{error.GetType().Name}: {error.Message}";
        }
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static IHost Build(
        ZLinkInMemoryProviderLocationStore store,
        Probe probe,
        Work work,
        int port
    )
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton(probe);
        builder.Services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(store);
            if (work == Work.ClientServer)
            {
                options
                    .AddClientServerChannel(Channel)
                    .Server()
                    .Listen(port)
                    .AddRequestHandler<HoldHandler, Hold, Held>();
                return;
            }
            if (work == Work.Fanout)
            {
                options
                    .AddFanoutChannel(Channel)
                    .EnablePublisher(port)
                    .EnableSubscriber()
                    .AddHandler<HoldHandler, Hold>();
                return;
            }
            options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(20);
            var mesh = options.AddRouteMesh(Mesh).Listen($"tcp://127.0.0.1:{port}");
            if (work == Work.MeshNode)
                mesh.AddRouteRequestHandler<HoldHandler, Hold, Held>();
            else if (work == Work.MeshChannel)
                mesh.Channel(Channel).Server().AddRequestHandler<HoldHandler, Hold, Held>();
            else if (work is Work.SpotLocal or Work.SpotRemote)
                mesh.Objects()
                    .Server()
                    .AddSpotFactory<HoldSpot>(TypeName, factory => factory.DisableRelocation());
            else
                mesh.Objects()
                    .Server()
                    .AddEntrySpot<HoldEntrySpot>()
                    .AddActorFactory<HoldActor, HoldActorFactory>(
                        TypeName,
                        factory => factory.DisableRelocation()
                    );
        });
        return builder.Build();
    }

    private static IHost BuildCaller(
        ZLinkInMemoryProviderLocationStore store,
        Work work,
        int port
    )
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(store);
            if (work == Work.ClientServer)
            {
                options.AddClientServerChannel(Channel).Client().Connect($"tcp://127.0.0.1:{port}");
                return;
            }
            options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(20);
            var mesh = options.AddRouteMesh(Mesh).Listen("tcp://127.0.0.1:0");
            if (work == Work.MeshChannel)
                mesh.Channel(Channel).Client();
            else if (work != Work.MeshNode)
                mesh.Objects().Client();
        });
        return builder.Build();
    }

    public sealed record Hold(string Value);

    public sealed record Held(string Value);

    public sealed class Probe
    {
        private int _entered;
        private int _canceled;
        private int _ended;

        internal TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal int EnteredCount => Volatile.Read(ref _entered);
        internal int CanceledCount => Volatile.Read(ref _canceled);
        internal int EndedCount => Volatile.Read(ref _ended);

        internal async ValueTask<Held> RunAsync(CancellationToken cancellationToken)
        {
            using var registration = cancellationToken.Register(() =>
                Interlocked.Increment(ref _canceled)
            );
            Interlocked.Increment(ref _entered);
            Entered.TrySetResult();
            await Release.Task;
            Interlocked.Increment(ref _ended);
            return new Held("held");
        }
    }

    public sealed class HoldHandler(Probe probe)
        : IZLinkRequestHandler<Hold, Held>,
            IZLinkRouteRequestHandler<Hold, Held>,
            IZLinkFanoutHandler<Hold>
    {
        public ValueTask<Held> HandleAsync(
            Hold request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => probe.RunAsync(cancellationToken);

        ValueTask<Held> IZLinkRouteRequestHandler<Hold, Held>.HandleAsync(
            Hold request,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        ) => probe.RunAsync(cancellationToken);

        async ValueTask IZLinkFanoutHandler<Hold>.HandleAsync(
            Hold message,
            ZLinkPublishMessageContext context,
            CancellationToken cancellationToken
        ) => await probe.RunAsync(cancellationToken);
    }

    public sealed class HoldSpot(IZLinkSpotContext context) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;

        public void Configure() => Context.Handlers.AddPacket<HoldSpotHandler>();

        public ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkSpotCreateResponse.Accept());
    }

    public sealed class HoldSpotHandler(Probe probe)
        : IZLinkSpotRequestHandler<HoldSpot, Hold, Held>
    {
        public ValueTask<Held> HandleAsync(
            HoldSpot spot,
            IZLinkMessageContext context,
            Hold request,
            CancellationToken cancellationToken
        ) => probe.RunAsync(cancellationToken);
    }

    public sealed class HoldActor(IZLinkActorContext context) : IZLinkActor
    {
        public string ActorId => Context.ActorId;
        public IZLinkActorContext Context { get; } = context;
    }

    public sealed class HoldActorFactory : IZLinkActorFactory<HoldActor>
    {
        public ValueTask<HoldActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken = default
        ) => ValueTask.FromResult(new HoldActor(context));
    }

    public sealed class HoldEntrySpot(IZLinkEntrySpotContext context) : IZLinkEntrySpot<HoldActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure() =>
            Context.Handlers.AddActorPacket<HoldActorHandler, HoldActor>(nameof(Hold));

        public ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
            HoldActor actor,
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkActorCreateResponse.Accept());

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept(request));

        public ValueTask OnJoinedActorAsync(HoldActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(HoldActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }

    public sealed class HoldActorHandler(Probe probe)
        : IZLinkEntrySpotActorRequestHandler<HoldEntrySpot, HoldActor, Hold, Held>
    {
        public ValueTask<Held> HandleAsync(
            HoldEntrySpot spot,
            HoldActor actor,
            IZLinkMessageContext context,
            Hold request,
            CancellationToken cancellationToken
        ) => probe.RunAsync(cancellationToken);
    }
}
