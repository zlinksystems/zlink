using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

// ClientServer sources share the process receive role and retain socket ownership
// (#1769, #1745). The default ThreadPool settings stay unchanged here.
public sealed class ClientServerLoopOwnershipTests
{
    private static readonly string[] Channels =
    [
        "matching",
        "money",
        "results",
        "fairness",
        "table-cleanup",
        "consent",
        "profile",
    ];

    // Every host serves each channel and connects to every host's server, so each process
    // holds hosts x channels x hosts client connections. A connection that keeps a ThreadPool
    // worker blocked in its native wait starves startup and the first requests.
    [Fact]
    public async Task Five_hosts_with_client_server_channels_start_and_answer_in_one_process()
    {
        const int hostCount = 5;
        var store = new ZLinkInMemoryProviderLocationStore();
        var hosts = Enumerable.Range(0, hostCount).Select(index => CreateHost(store)).ToArray();
        try
        {
            await Task.WhenAll(hosts.Select(host => host.StartAsync()))
                .WaitAsync(TimeSpan.FromSeconds(60));
            await Task.WhenAll(
                    hosts.SelectMany(
                        (host, index) =>
                            Channels.Select(async channel =>
                            {
                                var reply = await host
                                    .Services.GetRequiredService<IZLinkRouteClient>()
                                    .RequestToChannel(channel, new Ping(index, channel))
                                    .Timeout(TimeSpan.FromSeconds(10))
                                    .Async<Pong>();
                                Assert.Equal(new Pong(index, channel), reply);
                            })
                    )
                )
                .WaitAsync(TimeSpan.FromSeconds(60));
        }
        finally
        {
            await Task.WhenAll(hosts.Select(host => host.StopAsync()))
                .WaitAsync(TimeSpan.FromSeconds(60));
            foreach (var host in hosts)
                host.Dispose();
        }
    }

    // ClientServer channel section 6, steps 3 and 4: a server that stops still runs the
    // request handler it has accepted and delivers that request's reply before it closes the
    // listener. A listener that closes while the handler runs is the EBUSY window of #1745.
    [Fact]
    public async Task Stopping_server_delivers_the_reply_of_its_accepted_request()
    {
        var gate = new HandlerGate();
        var serverServices = new ServiceCollection();
        serverServices.AddSingleton(gate);
        serverServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .AddRequestHandler<GatedHandler, GatedRequest, GatedReply>();
        });
        await using var server = serverServices.BuildServiceProvider();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        var endpoint = serverRuntime
            .GetListenerStatus(ZLinkListenerKind.ClientServer, "work")
            .Endpoint;
        Assert.NotNull(endpoint);

        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(endpoint!)
        );
        await using var client = clientServices.BuildServiceProvider();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        Task? stop = null;
        try
        {
            var request = client
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new GatedRequest("held"))
                .Timeout(TimeSpan.FromSeconds(30))
                .Async<GatedReply>()
                .AsTask();
            await gate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            stop = serverRuntime.StopAsync(CancellationToken.None).AsTask();
            gate.Release();

            Assert.Equal(new GatedReply("held"), await request.WaitAsync(TimeSpan.FromSeconds(30)));
            await stop.WaitAsync(TimeSpan.FromSeconds(30));
        }
        finally
        {
            gate.Release();
            await clientRuntime.StopAsync(CancellationToken.None);
            if (stop is null)
                await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task StoppingOneHostContextLeavesAnotherHostsChannelsReceiving()
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var first = CreateHost(store);
        using var second = CreateHost(store);
        Task? firstStop = null;
        try
        {
            await Task.WhenAll(first.StartAsync(), second.StartAsync())
                .WaitAsync(TimeSpan.FromSeconds(60));
            var monitoring = second.Services.GetRequiredService<IZLinkClientServerRuntime>();
            await WaitForReadyTargetsAsync(monitoring, 2);
            var client = second.Services.GetRequiredService<IZLinkRouteClient>();
            var before = await client
                .RequestToChannel(Channels[0], new Ping(1, Channels[0]))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async<Pong>();
            Assert.Equal(new Pong(1, Channels[0]), before);
            firstStop = first.StopAsync();
            await firstStop.WaitAsync(TimeSpan.FromSeconds(60));
            first.Dispose();
            await WaitForReadyTargetsAsync(monitoring, 1);
            var after = await client
                .RequestToChannel(Channels[0], new Ping(2, Channels[0]))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async<Pong>();
            Assert.Equal(new Pong(2, Channels[0]), after);
        }
        finally
        {
            await Task.WhenAll(firstStop ?? first.StopAsync(), second.StopAsync())
                .WaitAsync(TimeSpan.FromSeconds(60));
            first.Dispose();
        }
    }

    private static async Task WaitForReadyTargetsAsync(
        IZLinkClientServerRuntime monitoring,
        int expectedCount
    )
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await foreach (var observed in monitoring.ObserveAsync(Channels[0], deadline.Token))
        {
            if (observed.Status.ReadyTargetCount == expectedCount)
                return;
        }
        throw new InvalidOperationException(
            "ClientServer observation ended before targets were ready."
        );
    }

    private static IHost CreateHost(ZLinkInMemoryProviderLocationStore store)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(store);
            options.AddRouteMesh("loop-ownership").Listen("tcp://127.0.0.1:*");
            foreach (var channel in Channels)
            {
                options
                    .AddClientServerChannel(channel)
                    .Server()
                    .Listen(0)
                    .SetBindHost("127.0.0.1")
                    .SetAdvertiseHost("127.0.0.1")
                    .AddRequestHandler<PingHandler, Ping, Pong>();
                options.AddClientServerChannel(channel).Client();
            }
        });
        return builder.Build();
    }

    private sealed record Ping(int Host, string Channel);

    private sealed record Pong(int Host, string Channel);

    private sealed class PingHandler : IZLinkRequestHandler<Ping, Pong>
    {
        public ValueTask<Pong> HandleAsync(
            Ping request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new Pong(request.Host, request.Channel));
    }

    private sealed record GatedRequest(string Value);

    private sealed record GatedReply(string Value);

    private sealed class HandlerGate
    {
        private readonly TaskCompletionSource _released = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        public TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Release() => _released.TrySetResult();

        // The handler ignores cancellation so that it stays accepted until the test
        // releases it.
        public async ValueTask HoldAsync()
        {
            Entered.TrySetResult();
            await _released.Task.ConfigureAwait(false);
        }
    }

    private sealed class GatedHandler(HandlerGate gate)
        : IZLinkRequestHandler<GatedRequest, GatedReply>
    {
        public async ValueTask<GatedReply> HandleAsync(
            GatedRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            await gate.HoldAsync().ConfigureAwait(false);
            return new GatedReply(request.Value);
        }
    }

    [Fact]
    public async Task Fatal_pool_failure_ends_server_source_and_is_reported_once()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ClientServerLoopOwnershipTests),
                nameof(Fatal_pool_failure_ends_server_source_and_is_reported_once)
            )
        )
            return;
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = context.CreateRouterSocket();
        var failure = new InvalidOperationException("fatal server pool");
        var poller = new MeshReceiveWakeTests.ControlledReceivePoller
        {
            BeforeWait = () => throw failure,
        };
        var source = ZLinkProcessExecutionPool.CreateReceiveSource(() => poller);
        using var stop = new CancellationTokenSource();
        using var errors = new ZLinkRuntimeErrorSink();
        var reports = 0;
        Exception? reported = null;
        errors.UnhandledCallbackException += exception =>
        {
            reported = exception;
            Interlocked.Increment(ref reports);
        };
        var runner = new ZLinkRuntimeTaskRunner(errors, stop.Token);
        using var queue = new ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                int.MaxValue,
                1
            )
        );
        var identity = new ZLinkClientServerServerIdentity(
            "work",
            RoutingId.From("fatal-server"),
            1,
            "plaintext",
            1,
            "inproc://fatal-server"
        );
        var loop = new ZLinkChannelReceiveLoop(null!, null!);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ended = runner.Run(
            "server-fatal-test",
            token =>
            {
                var receiving = loop.RunClientServerLoop(
                    "work",
                    router,
                    identity,
                    queue,
                    errors,
                    new ZLinkChannelReplyGate(),
                    token,
                    token
                );
                started.TrySetResult();
                return receiving;
            }
        );
        try
        {
            await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await poller.FirstWait.Task.WaitAsync(TimeSpan.FromSeconds(5));
            poller.AllowWait();
            await ended.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(1, Volatile.Read(ref reports));
            Assert.Same(failure, reported);
        }
        finally
        {
            await stop.CancelAsync();
            poller.ReleaseWait();
            await ended.WaitAsync(TimeSpan.FromSeconds(5));
            await runner.StopAsync();
            Assert.Same(failure, await Record.ExceptionAsync(() => source.DisposeAsync().AsTask()));
        }
    }
}
