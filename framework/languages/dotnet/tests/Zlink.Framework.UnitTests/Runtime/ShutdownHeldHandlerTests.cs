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
/// Host relocation flow §14.
/// </summary>
public sealed class ShutdownHeldHandlerTests
{
    private const string Mesh = "held-handler-mesh";
    private const string Channel = "held-handler-channel";
    private const string TypeName = "held-handler-object";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(20);
    private static readonly TimeSpan Deadline = TimeSpan.FromMilliseconds(500);
    private static readonly TimeSpan AfterDeadline = TimeSpan.FromSeconds(8);

    [Fact]
    public async Task Host_relocation_section_14_renewal()
    {
        using var deadline = new CancellationTokenSource();
        var lifetime = new ZLinkStoreLifetime(new object());
        lifetime.BindDeadline(deadline.Token);
        var held = new TaskCompletionSource<int>();
        ValueTask<int> active;
        using (ZLinkStoreLifetime.EnterRenewal())
            active = lifetime.Submit<object, int, int>(
                42,
                (_, _, token) =>
                {
                    token.Register(() => held.TrySetCanceled());
                    return new(held.Task);
                },
                CancellationToken.None
            );
        deadline.Cancel();
        Assert.False(lifetime.HandedOff);
        Assert.False(active.IsCompleted);
        held.SetResult(42);
        Assert.Equal(42, await active);
        ValueTask<int> Read() =>
            lifetime.Submit<object, int, int>(
                42,
                static (_, value, _) => ValueTask.FromResult(value),
                CancellationToken.None
            );
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Read().AsTask());
        using (ZLinkStoreLifetime.EnterRenewal())
            Assert.Equal(42, await Read());
        lifetime.StopRenewals();
        using (ZLinkStoreLifetime.EnterRenewal())
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Read().AsTask());
        await lifetime.CloseAsync();
    }

    [Fact]
    public async Task Host_relocation_section_14_store_cleanup()
    {
        using var deadline = new CancellationTokenSource();
        var lifetime = new ZLinkStoreLifetime(new object());
        lifetime.BindDeadline(deadline.Token);
        var held = new TaskCompletionSource<int>();
        var cancelled = new TaskCompletionSource();
        ValueTask<int> pending;
        using (ZLinkStoreLifetime.EnterRenewal())
            pending = lifetime.Submit<object, int, int>(
                42,
                (_, _, token) =>
                {
                    token.Register(() => cancelled.TrySetResult());
                    return new(held.Task);
                },
                CancellationToken.None
            );
        deadline.Cancel();
        Assert.False(lifetime.HandedOff);
        lifetime.StopRenewals();
        await cancelled.Task.WaitAsync(Limit);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending.AsTask());
        Assert.True(lifetime.HandedOff);
        await lifetime.CloseAsync().WaitAsync(Limit);
        held.SetResult(42);
    }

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

    /// <summary>What the handler does when it ends after cancellation.</summary>
    public enum Late
    {
        Reply,
        FilterReply,
        Throw,
        UseClient,
        CpuWorker,
        IoWorker,
    }

    [Theory]
    [InlineData(Work.ClientServer, Late.Reply)]
    [InlineData(Work.ClientServer, Late.FilterReply)]
    [InlineData(Work.Fanout, Late.Reply)]
    [InlineData(Work.MeshNode, Late.Reply)]
    [InlineData(Work.MeshChannel, Late.Reply)]
    [InlineData(Work.SpotLocal, Late.Reply)]
    [InlineData(Work.SpotLocal, Late.CpuWorker)]
    [InlineData(Work.SpotLocal, Late.IoWorker)]
    [InlineData(Work.SpotRemote, Late.Reply)]
    [InlineData(Work.ActorLocal, Late.Reply)]
    [InlineData(Work.ActorRemote, Late.Reply)]
    [InlineData(Work.ClientServer, Late.Throw)]
    [InlineData(Work.MeshNode, Late.Throw)]
    [InlineData(Work.MeshChannel, Late.Throw)]
    [InlineData(Work.ClientServer, Late.UseClient)]
    [InlineData(Work.MeshNode, Late.UseClient)]
    [InlineData(Work.MeshChannel, Late.UseClient)]
    public async Task Host_relocation_section_14_handler_order(Work work, Late late)
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var probe = new Probe { Late = late };
        using var server = Build(store, probe, work, 0);
        await server.StartAsync();
        var runtime = server.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var listener = work switch
        {
            Work.ClientServer => runtime.GetListenerStatus(ZLinkListenerKind.ClientServer, Channel),
            Work.Fanout => runtime.GetListenerStatus(ZLinkListenerKind.Fanout, Channel),
            _ => runtime.GetListenerStatus(ZLinkListenerKind.RouteMesh, Mesh),
        };
        var serverEndpoint = listener.Endpoint ?? throw new InvalidOperationException();
        var port = new Uri(serverEndpoint).Port;
        var serverRid = work == Work.MeshNode ? NodeRid(server) : default;
        using var caller = work is Work.Fanout or Work.SpotLocal or Work.ActorLocal
            ? null
            : BuildCaller(store, work, serverEndpoint);
        if (caller is not null)
            await caller.StartAsync();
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
            if (late is Late.CpuWorker or Late.IoWorker)
                await server
                    .Services.GetRequiredService<IZLinkSpotManager>()
                    .GetOrCreate("other-spot", TypeName)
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
            if (work is Work.MeshNode or Work.MeshChannel or Work.SpotRemote or Work.ActorRemote)
                await WaitForPeerAsync(caller!);
            var observeLateReply = caller is not null && late is Late.Reply or Late.FilterReply;
            Task? keepOpen = null;
            if (observeLateReply)
            {
                if (work is Work.SpotRemote or Work.ActorRemote)
                    probe.HoldClosingForReply = true;
                else
                    keepOpen = await StartKeepOpenAsync(
                        () => SendKeepOpenAsync(caller!.Services),
                        probe
                    );
            }
            var clock = Stopwatch.StartNew();
            string? lastError = null;
            var calls = new Dictionary<string, Task>();
            while (!probe.Entered.Task.IsCompleted)
            {
                Assert.True(clock.Elapsed < Limit, $"setup: no handler ran. {lastError}");
                // A retry can queue behind the handler that signals entry.
                var attempt = calls.Count.ToString(
                    System.Globalization.CultureInfo.InvariantCulture
                );
                var call = SendAsync((caller ?? server).Services, attempt);
                calls.Add(attempt, call);
                _ = call.ContinueWith(
                    task => lastError = task.Exception!.InnerException!.Message,
                    TaskContinuationOptions.OnlyOnFaulted
                );
                if (work == Work.Fanout)
                {
                    await Task.WhenAny(probe.Entered.Task, Task.Delay(50));
                    continue;
                }
                // A pending request can still enter the handler and own the late reply.
                // Retry only a failed submission while discovery catches up.
                await Task.WhenAny(probe.Entered.Task, call).WaitAsync(Limit);
                if (probe.Entered.Task.IsCompleted)
                    break;
                if (call.IsCompletedSuccessfully)
                    await probe.Entered.Task.WaitAsync(Limit);
                else
                    await Task.WhenAny(probe.Entered.Task, Task.Delay(20));
            }

            probe.UseClientAsync = () => SendAsync(server.Services);
            shutdown = runtime.ShutdownAsync(Deadline).AsTask();
            await probe.Cancelled.Task.WaitAsync(Deadline + AfterDeadline);
            if (late is Late.CpuWorker or Late.IoWorker)
            {
                await probe.OtherClosed.Task.WaitAsync(Limit);
                Assert.True(probe.Ended.Task.IsCompleted);
                Assert.Equal(0, probe.HeldClosing);
                Assert.Equal(1, probe.OtherClosing);
            }
            Assert.False(shutdown.IsCompleted);
            if (late == Late.FilterReply)
                Assert.False(probe.Ended.Task.IsCompleted);
            probe.Release.TrySetResult();
            if (observeLateReply)
            {
                // Observe the late reply while another held handler or closing callback
                // keeps ForceStop from closing the socket with zero linger (Host relocation §14).
                await calls[await probe.Entered.Task].WaitAsync(Limit);
                Assert.False(shutdown.IsCompleted);
                probe.ReleaseKeepOpen.TrySetResult();
            }
            var result = await shutdown.WaitAsync(Limit);
            AssertForcedAtDeadline(server, result);
            if (late is Late.CpuWorker or Late.IoWorker)
            {
                Assert.Equal(1, probe.HeldClosing);
                Assert.Equal(1, probe.OtherClosing);
            }
            Assert.True(probe.Ended.Task.IsCompleted);
            if (keepOpen is not null)
                await keepOpen
                    .WaitAsync(Limit)
                    .ConfigureAwait(
                        ConfigureAwaitOptions.SuppressThrowing
                            | ConfigureAwaitOptions.ContinueOnCapturedContext
                    );
            await AssertAddressIsFreeAsync();

            var refusal = await probe.Ended.Task.WaitAsync(Limit);
            if (late == Late.UseClient)
                Assert.True(
                    refusal
                        is ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.ShuttingDown },
                    refusal?.ToString()
                );
            else
                Assert.Null(refusal);
        }
        finally
        {
            probe.Release.TrySetResult();
            probe.ReleaseKeepOpen.TrySetResult();
            if (shutdown is not null)
                await ((Task)shutdown.WaitAsync(Limit)).ConfigureAwait(
                    ConfigureAwaitOptions.SuppressThrowing
                        | ConfigureAwaitOptions.ContinueOnCapturedContext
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

        async Task SendAsync(IServiceProvider services, string attempt = "late")
        {
            var message = new Hold(attempt);
            switch (work)
            {
                case Work.ClientServer:
                case Work.MeshChannel:
                    await services
                        .GetRequiredService<IZLinkRouteClient>()
                        .RequestToChannel(Channel, message)
                        .Metadata("attempt", attempt)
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

        async Task SendKeepOpenAsync(IServiceProvider services)
        {
            var message = new KeepOpen();
            switch (work)
            {
                case Work.ClientServer:
                case Work.MeshChannel:
                    await services
                        .GetRequiredService<IZLinkRouteClient>()
                        .RequestToChannel(Channel, message)
                        .Timeout(Limit)
                        .Async<KeptOpen>();
                    break;
                case Work.MeshNode:
                    await services
                        .GetRequiredService<IZLinkRouteClient>()
                        .RequestToNode(Mesh, serverRid, message)
                        .Timeout(Limit)
                        .Async<KeptOpen>();
                    break;
                default:
                    throw new InvalidOperationException($"Unexpected keep-open work: {work}");
            }
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Dispose_after_route_mesh_listener_bind_failure_is_safe(bool asynchronous)
    {
        using var blocker = new TcpListener(IPAddress.Loopback, 0);
        blocker.Server.ExclusiveAddressUse = true;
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
        Task? keepOpen = null;
        try
        {
            await WaitForPeerAsync(server);
            await WaitForPeerAsync(peer);
            keepOpen = await StartKeepOpenAsync(
                () =>
                    peer
                        .Services.GetRequiredService<IZLinkRouteClient>()
                        .RequestToNode(Mesh, NodeRid(server), new KeepOpen())
                        .Timeout(Limit)
                        .Async<KeptOpen>()
                        .AsTask(),
                probe
            );
            probe.WaitOnPeerAsync = () => RequestAsync(server, NodeRid(peer));
            var request = RequestAsync(peer, NodeRid(server));
            await peerProbe.Entered.Task.WaitAsync(Limit);

            var shutdown = server
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .ShutdownAsync(Deadline)
                .AsTask();
            Assert.False(probe.Release.Task.IsCompleted);
            var error = await probe.Waited.Task.WaitAsync(Limit);
            Assert.Contains(
                Assert.IsType<ZLinkFrameworkException>(error).Kind,
                new[] { ZLinkFrameworkErrorKind.ShuttingDown, ZLinkFrameworkErrorKind.Unavailable }
            );
            Assert.False(shutdown.IsCompleted);
            probe.Release.TrySetResult();
            Assert.Equal(new Held("held"), await request.WaitAsync(Limit));
            Assert.False(shutdown.IsCompleted);
            probe.ReleaseKeepOpen.TrySetResult();
            AssertForcedAtDeadline(server, await shutdown.WaitAsync(Limit));
            peerProbe.Release.TrySetResult();
            await keepOpen
                .WaitAsync(Limit)
                .ConfigureAwait(
                    ConfigureAwaitOptions.SuppressThrowing
                        | ConfigureAwaitOptions.ContinueOnCapturedContext
                );
        }
        finally
        {
            probe.Release.TrySetResult();
            probe.ReleaseKeepOpen.TrySetResult();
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
    }

    private static async Task WaitForPeerAsync(IHost host)
    {
        var topology = host.Services.GetRequiredService<IZLinkRouteMeshRuntime>();
        var clock = Stopwatch.StartNew();
        while (
            !topology.GetStatus(Mesh).Peers.Any(static peer => peer.State == ZLinkPeerState.Ready)
        )
        {
            Assert.True(clock.Elapsed < Limit, "setup: the peer is not ready");
            await Task.Delay(10);
        }
    }

    private static async Task<Task> StartKeepOpenAsync(Func<Task> send, Probe probe)
    {
        var clock = Stopwatch.StartNew();
        string? lastError = null;
        while (!probe.KeepOpenEntered.Task.IsCompleted)
        {
            Assert.True(
                clock.Elapsed < Limit,
                $"setup: keep-open handler did not run. {lastError}"
            );
            var call = send();
            _ = call.ContinueWith(
                task => lastError = task.Exception!.InnerException!.Message,
                TaskContinuationOptions.OnlyOnFaulted
            );
            await Task.WhenAny(probe.KeepOpenEntered.Task, call).WaitAsync(Limit);
            if (probe.KeepOpenEntered.Task.IsCompleted)
                return call;
            if (call.IsCompletedSuccessfully)
                await probe.KeepOpenEntered.Task.WaitAsync(Limit);
            else
                await Task.WhenAny(probe.KeepOpenEntered.Task, Task.Delay(20));
        }
        return Task.CompletedTask;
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

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HostShutdown_EntryAndOtherSpotCanCloseWhileOneWorkerIsHeld(bool fails)
    {
        var probe = new Probe { FailClosing = fails };
        using var server = new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(probe);
                services.AddZLinkFramework(options =>
                {
                    options.UseTestLocationStore();
                    options
                        .AddRouteMesh(Mesh)
                        .Listen("tcp://127.0.0.1:0")
                        .Objects()
                        .Server()
                        .AddEntrySpot<WorkerEntry>()
                        .AddSpotFactory<HoldSpot>(TypeName, factory => factory.DisableRelocation());
                });
            })
            .Build();
        await server.StartAsync();
        var manager = server.Services.GetRequiredService<IZLinkSpotManager>();
        var runtime = server.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        try
        {
            foreach (var id in new[] { "held-spot", "other-spot" })
                await manager
                    .GetOrCreate(id, TypeName)
                    .InMesh(Mesh)
                    .Request(ZLinkMessage.Empty)
                    .Timeout(Limit)
                    .Async();
            var held = probe
                .HeldContext!.RunIoWorker<int>(async _ =>
                {
                    await probe.Release.Task;
                    return 42;
                })
                .Async()
                .AsTask();
            var shutdown = runtime.ShutdownAsync(Limit).AsTask();
            await probe.Entered.Task.WaitAsync(AfterDeadline);
            if (fails)
            {
                var failure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    probe.OtherClosed.Task.WaitAsync(AfterDeadline)
                );
                Assert.Equal("closing failed", failure.Message);
            }
            else
                await probe.OtherClosed.Task.WaitAsync(AfterDeadline);
            Assert.Equal(0, probe.HeldClosing);
            Assert.Equal(1, probe.OtherClosing);
            probe.Release.TrySetResult();
            Assert.Equal(42, await held.WaitAsync(AfterDeadline));
            await probe.HeldClosed.Task.WaitAsync(AfterDeadline);
            Assert.False(shutdown.IsCompleted);
            if (fails)
                await Assert.ThrowsAsync<TimeoutException>(() =>
                    probe.FromClosing!.WaitAsync(TimeSpan.FromMilliseconds(300))
                );
            Assert.False(probe.FromClosing!.IsCompleted);
            probe.ReleaseClosing.TrySetResult();
            var result = await shutdown.WaitAsync(Limit);
            Assert.Equal(
                fails
                    ? ZLinkFrameworkTerminationOutcome.ForceStopped
                    : ZLinkFrameworkTerminationOutcome.Stopped,
                result.Outcome
            );
            Assert.Equal(
                fails
                    ? ZLinkFrameworkTerminationReason.TeardownFailed
                    : ZLinkFrameworkTerminationReason.None,
                result.Reason
            );
            Assert.Equal(1, probe.HeldClosing);
            Assert.Equal(44, await probe.FromClosing!.WaitAsync(AfterDeadline));
        }
        finally
        {
            probe.Release.TrySetResult();
            probe.ReleaseClosing.TrySetResult();
            await server.StopAsync();
        }
    }

    public sealed class WorkerEntry(IZLinkEntrySpotContext context, Probe probe) : IZLinkEntrySpot
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public async ValueTask OnClosingAsync(
            ZLinkSpotClosingContext closing,
            CancellationToken token
        )
        {
            var cpu = await Context.RunCpuWorker(_ => 42).Async();
            var io = await Context.RunIoWorker<int>(_ => new ValueTask<int>(cpu + 1)).Async();
            probe.FromClosing = Context
                .RunIoWorker<int>(async cancellation =>
                {
                    await probe.ReleaseClosing.Task.WaitAsync(cancellation);
                    return io + 1;
                })
                .Async()
                .AsTask();
            probe.Entered.TrySetResult("closing");
        }
    }

    private static RoutingId NodeRid(IHost host) =>
        host
            .Services.GetRequiredService<ZLinkFrameworkRuntime>()
            .GetMeshNodeRuntime(Mesh)
            .Node.RoutingId;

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
                if (probe.Late == Late.FilterReply)
                    options.UseFilter<HeldFilter>();
                options
                    .AddClientServerChannel(Channel)
                    .Server()
                    .Listen(port)
                    .AddRequestHandler<HoldHandler, Hold, Held>()
                    .AddRequestHandler<KeepOpenHandler, KeepOpen, KeptOpen>();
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
                mesh.AddRouteRequestHandler<HoldHandler, Hold, Held>()
                    .AddRouteRequestHandler<KeepOpenHandler, KeepOpen, KeptOpen>();
            else if (work == Work.MeshChannel)
                mesh.Channel(Channel)
                    .Server()
                    .AddRequestHandler<HoldHandler, Hold, Held>()
                    .AddRequestHandler<KeepOpenHandler, KeepOpen, KeptOpen>();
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
        string? serverEndpoint
    )
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(store);
            if (work == Work.ClientServer)
            {
                options.AddClientServerChannel(Channel).Client().Connect(serverEndpoint!);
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

    public sealed record KeepOpen;

    public sealed record KeptOpen;

    public sealed class Probe
    {
        internal Late Late { get; init; }
        internal IZLinkSpotContext? HeldContext;
        internal Task<int>? FromClosing;
        internal bool HoldClosingForReply;
        internal TaskCompletionSource KeepOpenEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseKeepOpen { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseClosing { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource HeldClosed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal bool FailClosing;
        internal int OtherClosing;
        internal int HeldClosing;
        internal TaskCompletionSource OtherClosed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal async ValueTask<Held> RunWorker(
            string attempt,
            IZLinkSpotContext context,
            CancellationToken token
        )
        {
            var call =
                Late == Late.CpuWorker
                    ? context.RunCpuWorker(_ =>
                    {
                        Entered.TrySetResult(attempt);
                        Release.Task.GetAwaiter().GetResult();
                        return 42;
                    })
                    : context.RunIoWorker<int>(async _ =>
                    {
                        Entered.TrySetResult(attempt);
                        await Release.Task;
                        return 42;
                    });
            var error = await Record.ExceptionAsync(() => call.Async(token).AsTask());
            Ended.TrySetResult(
                error
                    is OperationCanceledException
                        or ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.ShuttingDown }
                    ? null
                    : error ?? new InvalidOperationException("Worker was not cancelled")
            );
            Cancelled.TrySetResult();
            return new Held("held");
        }

        internal Func<Task>? UseClientAsync { get; set; }
        internal Func<Task>? WaitOnPeerAsync { get; set; }
        internal TaskCompletionSource<string> Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource<Exception?> Waited { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource<Exception?> Ended { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource Cancelled { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal async ValueTask<Held> RunAsync(Hold request, CancellationToken cancellationToken)
        {
            using var registration = cancellationToken.Register(() => Cancelled.TrySetResult());
            Entered.TrySetResult(request.Value);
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

    public sealed class HeldFilter(Probe probe) : IZLinkHandlerFilter
    {
        public async ValueTask InvokeAsync(
            IZLinkHandlerFilterContext context,
            ZLinkHandlerFilterNext next,
            CancellationToken cancellationToken
        )
        {
            if (context.PacketName.EndsWith(nameof(KeepOpen), StringComparison.Ordinal))
            {
                await next();
                return;
            }
            using var registration = cancellationToken.Register(() =>
                probe.Cancelled.TrySetResult()
            );
            probe.Entered.TrySetResult(context.Metadata.Values["attempt"]);
            await probe.Release.Task;
            Assert.True(cancellationToken.IsCancellationRequested);
            await next();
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
        ) => probe.RunAsync(request, cancellationToken);

        ValueTask<Held> IZLinkRouteRequestHandler<Hold, Held>.HandleAsync(
            Hold request,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        ) => probe.RunAsync(request, cancellationToken);

        async ValueTask IZLinkFanoutHandler<Hold>.HandleAsync(
            Hold message,
            ZLinkPublishMessageContext context,
            CancellationToken cancellationToken
        ) => await probe.RunAsync(message, cancellationToken);
    }

    public sealed class KeepOpenHandler(Probe probe)
        : IZLinkRequestHandler<KeepOpen, KeptOpen>,
            IZLinkRouteRequestHandler<KeepOpen, KeptOpen>
    {
        public async ValueTask<KeptOpen> HandleAsync(
            KeepOpen request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.KeepOpenEntered.TrySetResult();
            await probe.ReleaseKeepOpen.Task;
            return new KeptOpen();
        }

        async ValueTask<KeptOpen> IZLinkRouteRequestHandler<KeepOpen, KeptOpen>.HandleAsync(
            KeepOpen request,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.KeepOpenEntered.TrySetResult();
            await probe.ReleaseKeepOpen.Task;
            return new KeptOpen();
        }
    }

    public sealed class HoldSpot(IZLinkSpotContext context, Probe probe) : IZLinkSpot
    {
        public ValueTask OnClosingAsync(ZLinkSpotClosingContext closing, CancellationToken token)
        {
            if (Context.SpotId == "held-spot")
            {
                Interlocked.Increment(ref probe.HeldClosing);
                probe.HeldClosed.TrySetResult();
                if (probe.HoldClosingForReply)
                    return new ValueTask(probe.ReleaseKeepOpen.Task);
            }
            else
            {
                Interlocked.Increment(ref probe.OtherClosing);
                // Observe the very same terminal that the framework receives.
                if (probe.FailClosing)
                    probe.OtherClosed.TrySetException(
                        new InvalidOperationException("closing failed")
                    );
                else
                    probe.OtherClosed.TrySetResult();
                return new ValueTask(probe.OtherClosed.Task);
            }
            return ValueTask.CompletedTask;
        }

        public IZLinkSpotContext Context { get; } = context;

        public ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            if (Context.SpotId == "held-spot")
                probe.HeldContext = Context;
            return ValueTask.FromResult(ZLinkSpotCreateResponse.Accept());
        }
    }

    public sealed class HoldSpotHandler(Probe probe)
        : IZLinkSpotRequestHandler<HoldSpot, Hold, Held>
    {
        public ValueTask<Held> HandleAsync(
            HoldSpot spot,
            IZLinkMessageContext context,
            Hold request,
            CancellationToken cancellationToken
        ) =>
            probe.Late is Late.CpuWorker or Late.IoWorker
                ? probe.RunWorker(request.Value, spot.Context, cancellationToken)
                : probe.RunAsync(request, cancellationToken);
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

    public sealed class HoldEntrySpot(IZLinkEntrySpotContext context, Probe probe)
        : IZLinkEntrySpot<HoldActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public ValueTask OnClosingAsync(ZLinkSpotClosingContext closing, CancellationToken token) =>
            probe.HoldClosingForReply
                ? new ValueTask(probe.ReleaseKeepOpen.Task)
                : ValueTask.CompletedTask;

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
        ) => probe.RunAsync(request, cancellationToken);
    }
}
