using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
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
public sealed class ShutdownHeldHandlerTests
{
    private const string Mesh = "held-handler-mesh";
    private const string Channel = "held-handler-channel";
    private const string TypeName = "held-handler-object";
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

    /// <summary>What the handler does when it ends after its host.</summary>
    public enum Late
    {
        Reply,
        Throw,
        UseClient,
    }

    [Theory]
    [InlineData(Work.ClientServer, Late.Reply)]
    [InlineData(Work.Fanout, Late.Reply)]
    [InlineData(Work.MeshNode, Late.Reply)]
    [InlineData(Work.MeshChannel, Late.Reply)]
    [InlineData(Work.SpotLocal, Late.Reply)]
    [InlineData(Work.SpotRemote, Late.Reply)]
    [InlineData(Work.ActorLocal, Late.Reply)]
    [InlineData(Work.ActorRemote, Late.Reply)]
    [InlineData(Work.ClientServer, Late.Throw)]
    [InlineData(Work.MeshNode, Late.Throw)]
    [InlineData(Work.MeshChannel, Late.Throw)]
    [InlineData(Work.ClientServer, Late.UseClient)]
    [InlineData(Work.MeshNode, Late.UseClient)]
    [InlineData(Work.MeshChannel, Late.UseClient)]
    public async Task Shutdown_returns_at_its_deadline_while_a_handler_ignores_cancellation(
        Work work,
        Late late
    )
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var probe = new Probe { Late = late };
        using var server = Build(store, probe, work, 0);
        await server.StartAsync();
        var port = BoundPort(server, work);
        var serverRid = work == Work.MeshNode ? NodeRid(server) : default;
        using var caller = work is Work.Fanout or Work.SpotLocal or Work.ActorLocal
            ? null
            : BuildCaller(store, work, BoundPort(server, work));
        if (caller is not null)
            await caller.StartAsync();
        var runtime = server.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        Task<ZLinkFrameworkTerminationResult>? shutdown = null;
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

            probe.UseClientAsync = () => SendAsync(server.Services);
            shutdown = runtime.ShutdownAsync(Deadline).AsTask();
            var result = await shutdown.WaitAsync(Deadline + AfterDeadline);

            AssertForcedAtDeadline(server, result);
            Assert.False(probe.Ended.Task.IsCompleted);
            await AssertAddressIsFreeAsync();

            // The handler ends after its host. What it submits then is refused, not sent.
            probe.Release.TrySetResult();
            var refusal = await probe.Ended.Task.WaitAsync(Limit);
            if (late == Late.UseClient)
                Assert.True(
                    refusal
                        is ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.ShuttingDown }
                            // The operation of a handler belongs to the generation that stopped.
                            or InvalidOperationException,
                    refusal?.ToString()
                );
            else
                Assert.Null(refusal);
        }
        finally
        {
            probe.Release.TrySetResult();
            if (shutdown is not null)
                await ((Task)shutdown.WaitAsync(Limit)).ConfigureAwait(
                    ConfigureAwaitOptions.SuppressThrowing
                );
            if (caller is not null)
                await caller.StopAsync();
            await server.StopAsync();
        }

        async Task AssertAddressIsFreeAsync()
        {
            using var next = Build(
                new ZLinkInMemoryProviderLocationStore(),
                new Probe(),
                work,
                port
            );
            await next.StartAsync().WaitAsync(Limit);
            await next.StopAsync().WaitAsync(Limit);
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
                        .RequestToNode(Mesh, serverRid, message)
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

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Dispose_after_route_mesh_listener_bind_failure_is_safe(bool asynchronous)
    {
        using var blocker = new TcpListener(IPAddress.Loopback, 0);
        blocker.Start();
        var port = ((IPEndPoint)blocker.LocalEndpoint).Port;
        var server = Build(
            new ZLinkInMemoryProviderLocationStore(),
            new Probe(),
            Work.SpotLocal,
            port
        );

        var startFailure = await Record.ExceptionAsync(() => server.StartAsync());
        Assert.NotNull(startFailure);
        IEnumerable<Exception> startFailures = startFailure is AggregateException aggregate
            ? aggregate.Flatten().InnerExceptions
            : [startFailure];
        Assert.True(
            startFailures.All(static failure => failure is not ObjectDisposedException),
            startFailure.ToString()
        );
        Assert.Contains(
            startFailures,
            static failure => failure is Systems.Zlink.ZlinkBindException
        );

        if (asynchronous)
            await ((IAsyncDisposable)server).DisposeAsync();
        else
            server.Dispose();
    }

    /// <summary>
    /// The host that stops also ends the request its own handler waits on, so a handler that only
    /// waits for a peer does not need its cancellation.
    /// </summary>
    [Fact]
    public async Task Shutdown_ends_the_request_that_a_handler_waits_on()
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var probe = new Probe();
        var peerProbe = new Probe();
        using var server = Build(store, probe, Work.MeshNode, 0);
        using var peer = Build(store, peerProbe, Work.MeshNode, 0);
        await server.StartAsync();
        await peer.StartAsync();
        try
        {
            await WaitForPeerAsync(server);
            await WaitForPeerAsync(peer);
            probe.WaitOnPeerAsync = () => RequestAsync(server, NodeRid(peer));
            var request = RequestAsync(peer, NodeRid(server));
            await peerProbe.Entered.Task.WaitAsync(Limit);

            var result = await server
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .ShutdownAsync(Deadline)
                .AsTask()
                .WaitAsync(Deadline + AfterDeadline);

            AssertForcedAtDeadline(server, result);
            Assert.False(probe.Release.Task.IsCompleted);
            var error = await probe.Waited.Task.WaitAsync(Limit);
            Assert.Contains(
                Assert.IsType<ZLinkFrameworkException>(error).Kind,
                new[] { ZLinkFrameworkErrorKind.ShuttingDown, ZLinkFrameworkErrorKind.Unavailable }
            );
            peerProbe.Release.TrySetResult();
            await Assert.ThrowsAsync<ZLinkFrameworkException>(() => request.WaitAsync(Limit));
        }
        finally
        {
            probe.Release.TrySetResult();
            peerProbe.Release.TrySetResult();
            await server.StopAsync();
            await peer.StopAsync();
        }

        static Task<Held> RequestAsync(IHost host, RoutingId target) =>
            host
                .Services.GetRequiredService<IZLinkRouteClient>()
                .RequestToNode(Mesh, target, new Hold("hold"))
                .Timeout(Limit)
                .Async<Held>()
                .AsTask();

        static async Task WaitForPeerAsync(IHost host)
        {
            var topology = host.Services.GetRequiredService<IZLinkRouteMeshRuntime>();
            var clock = Stopwatch.StartNew();
            while (
                !topology
                    .GetStatus(Mesh)
                    .Peers.Any(static peer => peer.State == ZLinkPeerState.Ready)
            )
            {
                Assert.True(clock.Elapsed < Limit, "setup: the peer is not ready");
                await Task.Delay(10);
            }
        }
    }

    // A Store call that is still pending at the deadline is handed to its lifetime owner, and the
    // stop then ends as TeardownFailed (host relocation flow §14). Discovery polls the Store all
    // the time, so either reason is right only together with that fact.
    private static void AssertForcedAtDeadline(IHost host, ZLinkFrameworkTerminationResult result)
    {
        var handedOff = host
            .Services.GetRequiredService<ZLinkFrameworkRuntime>()
            .Registration.Locations.HandedOffStoreCalls;
        Assert.Equal(
            new ZLinkFrameworkTerminationResult(
                ZLinkFrameworkTerminationOutcome.ForceStopped,
                handedOff
                    ? ZLinkFrameworkTerminationReason.TeardownFailed
                    : ZLinkFrameworkTerminationReason.DeadlineExceeded
            ),
            result
        );
    }

    private static RoutingId NodeRid(IHost host) =>
        host
            .Services.GetRequiredService<ZLinkFrameworkRuntime>()
            .GetMeshNodeRuntime(Mesh)
            .Node.RoutingId;

    private static int BoundPort(IHost host, Work work)
    {
        var (kind, name) = work switch
        {
            Work.ClientServer => (ZLinkListenerKind.ClientServer, Channel),
            Work.Fanout => (ZLinkListenerKind.Fanout, Channel),
            _ => (ZLinkListenerKind.RouteMesh, Mesh),
        };
        var endpoint = host
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .GetListenerStatus(kind, name)
            .Endpoint;
        return new Uri(endpoint).Port;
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

    private static IHost BuildCaller(ZLinkInMemoryProviderLocationStore store, Work work, int port)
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
        internal Late Late { get; init; }
        internal Func<Task>? UseClientAsync { get; set; }
        internal Func<Task>? WaitOnPeerAsync { get; set; }
        internal TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource<Exception?> Waited { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource<Exception?> Ended { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        // The token is ignored on purpose.
        internal async ValueTask<Held> RunAsync()
        {
            Entered.TrySetResult();
            if (WaitOnPeerAsync is { } waitOnPeer)
                Waited.TrySetResult(await Record.ExceptionAsync(waitOnPeer));
            await Release.Task;
            Ended.TrySetResult(
                Late == Late.UseClient && UseClientAsync is { } useClient
                    ? await Record.ExceptionAsync(useClient)
                    : null
            );
            if (Late == Late.Throw)
                throw new InvalidOperationException("The late handler failed.");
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
        ) => probe.RunAsync();

        ValueTask<Held> IZLinkRouteRequestHandler<Hold, Held>.HandleAsync(
            Hold request,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        ) => probe.RunAsync();

        async ValueTask IZLinkFanoutHandler<Hold>.HandleAsync(
            Hold message,
            ZLinkPublishMessageContext context,
            CancellationToken cancellationToken
        ) => await probe.RunAsync();
    }

    public sealed class HoldSpot(IZLinkSpotContext context) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;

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
        ) => probe.RunAsync();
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
        ) => probe.RunAsync();
    }
}
