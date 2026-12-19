using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed class SingleDealerServerTests
{
    public sealed record PingRequest(string Value);

    public sealed record PingReply(string Value);

    public sealed record OneWayNotice(string Value);

    public sealed class PingHandler : IZLinkRequestHandler<PingRequest, PingReply>
    {
        public ValueTask<PingReply> HandleAsync(
            PingRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new PingReply(request.Value));
    }

    [Fact]
    public async Task ServerSocket_AppliesClientServerTcpLivenessAndInitialAndDynamicWeight()
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .SetWeight(250)
                .AddRequestHandler<PingHandler, PingRequest, PingReply>();
        });

        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
            var bundle = await state.RunStateAsync(() => state.ClientServerServerBundles["work"]);
            var router = Assert.IsAssignableFrom<IRouterSocket>(bundle.Socket);
            var identity = bundle.ClientServerServer!;

            Assert.Equal(1, router.Options.TcpKeepAlive);
            Assert.Equal(5, router.Options.TcpKeepAliveIdleSeconds);
            Assert.Equal(5, router.Options.TcpKeepAliveIntervalSeconds);
            Assert.Equal(2, router.Options.TcpKeepAliveCount);
            Assert.Equal(15_000, router.Options.TcpMaxRetransmitTimeout);
            Assert.Equal(250, router.Options.PeerWeight);

            await identity.SetWeightAsync(10_000);
            Assert.Equal(10_000, router.Options.PeerWeight);

            await identity.SetWeightAsync(0);
            Assert.Equal(0, router.Options.PeerWeight);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class HandlerGate
    {
        private readonly TaskCompletionSource _released = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        public TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Release() => _released.TrySetResult();

        public async ValueTask HoldAsync()
        {
            Entered.TrySetResult();
            await _released.Task.ConfigureAwait(false);
        }
    }

    private sealed class GatedPingHandler(HandlerGate gate)
        : IZLinkRequestHandler<PingRequest, PingReply>
    {
        public async ValueTask<PingReply> HandleAsync(
            PingRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            await gate.HoldAsync().ConfigureAwait(false);
            return new PingReply(request.Value);
        }
    }

    [Fact]
    public async Task ManualServerShutdown_SetsRouterWeightZero_AndWaitsForAcceptedHandler()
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
                .SetBindHost("127.0.0.1")
                .SetWeight(200)
                .AddRequestHandler<GatedPingHandler, PingRequest, PingReply>();
        });

        await using var server = serverServices.BuildServiceProvider();
        var hosted = server
            .GetServices<IHostedService>()
            .Single(static s => s is ZLinkFrameworkHostedService);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await hosted.StartAsync(CancellationToken.None);

        var endpoint = serverRuntime
            .GetListenerStatus(ZLinkListenerKind.ClientServer, "work")
            .Endpoint!;
        var state = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
        var bundle = await state.RunStateAsync(() => state.ClientServerServerBundles["work"]);
        var router = Assert.IsAssignableFrom<IRouterSocket>(bundle.Socket);

        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(endpoint)
        );
        await using var client = clientServices.BuildServiceProvider();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);

        Task? stopTask = null;
        try
        {
            var request = client
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new PingRequest("held-manual"))
                .Timeout(TimeSpan.FromSeconds(15))
                .Async<PingReply>()
                .AsTask();
            await gate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            stopTask = hosted.StopAsync(CancellationToken.None);

            // Manual server drain must set ROUTER PeerWeight to 0 while handler is still running.
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (router.Options.PeerWeight != 0 && DateTime.UtcNow < deadline)
                await Task.Delay(10);
            Assert.Equal(0, router.Options.PeerWeight);
            Assert.False(stopTask.IsCompleted);

            gate.Release();
            var reply = await request.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal("held-manual", reply.Value);
            await stopTask.WaitAsync(TimeSpan.FromSeconds(10));
        }
        finally
        {
            gate.Release();
            await clientRuntime.StopAsync(CancellationToken.None);
            if (stopTask is null)
                await hosted.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task StoreServerShutdown_KeepsDrainingDescriptorUntilAcceptedHandlerReplies()
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var gate = new HandlerGate();
        var serverServices = new ServiceCollection();
        serverServices.AddSingleton(gate);
        serverServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(store);
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .SetAdvertiseHost("127.0.0.1")
                .SetWeight(150)
                .AddRequestHandler<GatedPingHandler, PingRequest, PingReply>();
        });

        await using var server = serverServices.BuildServiceProvider();
        var hosted = server
            .GetServices<IHostedService>()
            .Single(static s => s is ZLinkFrameworkHostedService);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        var repository = server.GetRequiredService<IZLinkLocationRepository>();
        await hosted.StartAsync(CancellationToken.None);

        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
        {
            options.AddLocationStore(store);
            options.AddClientServerChannel("work").Client();
        });
        await using var client = clientServices.BuildServiceProvider();
        var clientHosted = client
            .GetServices<IHostedService>()
            .Single(static s => s is ZLinkFrameworkHostedService);
        await clientHosted.StartAsync(CancellationToken.None);

        Task? stopTask = null;
        try
        {
            var request = client
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new PingRequest("held-store"))
                .Timeout(TimeSpan.FromSeconds(15))
                .Async<PingReply>()
                .AsTask();
            await gate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            stopTask = hosted.StopAsync(CancellationToken.None);

            // Wait until the draining descriptor is visible in the Store.
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            ZLinkClientServerServerDescriptor? draining = null;
            while (DateTime.UtcNow < deadline)
            {
                var page = await repository.ListClientServersAsync("work", new ZLinkPageRequest(10));
                if (page.Items.Count == 1 && page.Items[0].State == ZLinkFrameworkRuntimeState.Draining)
                {
                    draining = page.Items[0];
                    break;
                }
                await Task.Delay(10);
            }
            Assert.NotNull(draining);
            Assert.Equal(0, draining!.Weight);

            // Descriptor must remain published while the accepted handler is still running.
            await Task.Delay(150);
            var stillPresent = await repository.ListClientServersAsync("work", new ZLinkPageRequest(10));
            Assert.Single(stillPresent.Items);
            Assert.Equal(ZLinkFrameworkRuntimeState.Draining, stillPresent.Items[0].State);
            Assert.False(stopTask.IsCompleted);

            gate.Release();
            var reply = await request.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal("held-store", reply.Value);
            await stopTask.WaitAsync(TimeSpan.FromSeconds(10));

            var afterStop = await repository.ListClientServersAsync("work", new ZLinkPageRequest(10));
            Assert.Empty(afterStop.Items);
        }
        finally
        {
            gate.Release();
            await clientHosted.StopAsync(CancellationToken.None);
            if (stopTask is null)
                await hosted.StopAsync(CancellationToken.None);
        }
    }
}
