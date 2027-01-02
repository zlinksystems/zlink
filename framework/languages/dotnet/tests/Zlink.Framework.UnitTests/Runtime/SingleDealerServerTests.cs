using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;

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
            var bundle = await state.RunStateAsync(() =>
                state.ClientServerServerBundles[ZLinkChannelName.FromBoundary("work", "channel")]
            );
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
        var bundle = await state.RunStateAsync(() =>
            state.ClientServerServerBundles[ZLinkChannelName.FromBoundary("work", "channel")]
        );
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
        var store = new ZLinkInMemoryLocationStore();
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
                var page = await repository.ListClientServersAsync(
                    "work",
                    new ZLinkPageRequest(10)
                );
                if (
                    page.Items.Count == 1
                    && page.Items[0].State == ZLinkFrameworkRuntimeState.Draining
                )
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
            var stillPresent = await repository.ListClientServersAsync(
                "work",
                new ZLinkPageRequest(10)
            );
            Assert.Single(stillPresent.Items);
            Assert.Equal(ZLinkFrameworkRuntimeState.Draining, stillPresent.Items[0].State);
            Assert.False(stopTask.IsCompleted);

            gate.Release();
            var reply = await request.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal("held-store", reply.Value);
            await stopTask.WaitAsync(TimeSpan.FromSeconds(10));

            var afterStop = await client
                .GetRequiredService<IZLinkLocationRepository>()
                .ListClientServersAsync("work", new ZLinkPageRequest(10));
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

    [Fact]
    public async Task ServerFencing_SetsRouterWeightZeroWhileStoreHangs_RejectsRequests_DropsOneWaySends_AndRestoresWeightOnRenew()
    {
        await using var server = await FencingServer.StartAsync(weight: 220);
        var (time, store, identity) = (server.Time, server.Store, server.Identity);

        await server.Discovery.StartAsync(server.State, CancellationToken.None);
        Assert.Equal(220, server.PeerWeight);

        // Hang RenewOwnerLeaseAsync indefinitely while advancing past fencing deadline.
        store.HangNextRenew();
        time.Advance(TimeSpan.FromSeconds(2));
        await store.RenewEntered.WaitAsync(TimeSpan.FromSeconds(5));
        time.Advance(TimeSpan.FromSeconds(6.5));

        var fenceDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (server.PeerWeight != 0 && DateTime.UtcNow < fenceDeadline)
            await Task.Delay(10);
        Assert.Equal(0, server.PeerWeight);
        Assert.True(identity.IsFenced);
        Assert.False(store.RenewReleased);

        // SetWeight while fenced updates serving weight but keeps ROUTER weight at 0.
        await identity.SetWeightAsync(330);
        Assert.Equal(0, server.PeerWeight);

        // Verify an arriving request while fenced gets Rejected and an arriving one-way send
        // is dropped and recorded once without running the handler.
        await VerifyNotAcceptingRequestAndSendAsync(identity, expectedReason: "stale_target");

        // The periodic renewal recovers the owner lease and restores the serving weight 330.
        store.ReleaseHang();
        var restoreDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (server.PeerWeight != 330 && DateTime.UtcNow < restoreDeadline)
            await Task.Delay(10);
        Assert.Equal(330, server.PeerWeight);
        Assert.False(identity.IsFenced);
    }

    [Fact]
    public async Task RegistrationFenceCheckAfterDeadline_KeepsServingWhenLeaseRenewsBeforeClosingIsAnnounced()
    {
        await using var server = await FencingServer.StartAsync(weight: 330);
        var renewed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        // Hold the identity lane with a check of our own, so the check that registration
        // posts runs only after the clock has passed the admission deadline.
        var laneHeld = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var releaseLane = new ManualResetEventSlim(false);
        var reads = 0;
        server.Identity.SyncOwnerAdmission(() =>
        {
            if (Interlocked.Increment(ref reads) == 2)
            {
                laneHeld.TrySetResult();
                releaseLane.Wait(TimeSpan.FromSeconds(10));
            }
            return true;
        });
        try
        {
            await laneHeld.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var registration = server.Discovery.StartAsync(server.State, CancellationToken.None);
            // No periodic renewal may complete between the clock change and the checks below.
            server.Store.HangNextRenew();
            server.Time.Advance(TimeSpan.FromSeconds(8.5));
            Assert.False(server.Locations.IsOwnerAdmissionOpen);
            server.Locations.OwnerLeaseRenewed += _ => renewed.TrySetResult();
            releaseLane.Set();
            await registration;
        }
        finally
        {
            releaseLane.Set();
            server.Store.ReleaseHang();
        }

        await renewed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(server.Locations.IsOwnerAdmissionOpen);
        var servingDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (server.PeerWeight != 330 && DateTime.UtcNow < servingDeadline)
            await Task.Delay(10);
        Assert.Equal(330, server.PeerWeight);
        Assert.False(server.Identity.IsFenced);
    }

    [Fact]
    public async Task InitialPublishWhileAdmissionClosed_PublishesConfiguredWeightAndKeepsRouterWeightZeroUntilOpen()
    {
        await using var server = await FencingServer.StartAsync(
            weight: 220,
            deferInitialPublication: true
        );
        Assert.True(server.Locations.HasOwnerLease);
        Assert.False(server.Locations.IsOwnerAdmissionOpen);

        // Ensure the identity lane has applied the closed admission state before StartAsync reads.
        server.Identity.SyncOwnerAdmission(() => false);
        var fenceDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (server.PeerWeight != 0 && DateTime.UtcNow < fenceDeadline)
            await Task.Delay(10);
        Assert.Equal(0, server.PeerWeight);
        Assert.True(server.Identity.IsFenced);

        await server.Discovery.StartAsync(server.State, CancellationToken.None);

        var initial = await server.Store.ListClientServersAsync("work", new ZLinkPageRequest(10));
        var initialDescriptor = Assert.Single(initial.Items);
        Assert.Equal(ZLinkFrameworkRuntimeState.Serving, initialDescriptor.State);
        Assert.Equal(220, initialDescriptor.Weight);
        Assert.Equal(0, server.PeerWeight);
        Assert.True(server.Identity.IsFenced);

        server.Locations.NotifyDescriptorPublished(await server.Locations.GetOwnerTokenAsync());
        var restoreDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (server.PeerWeight != 220 && DateTime.UtcNow < restoreDeadline)
            await Task.Delay(10);
        Assert.Equal(220, server.PeerWeight);
        Assert.False(server.Identity.IsFenced);

        // Close admission again and update the configured weight while the router stays at 0.
        server.Identity.SyncOwnerAdmission(() => false);
        var refenceDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (server.PeerWeight != 0 && DateTime.UtcNow < refenceDeadline)
            await Task.Delay(10);
        Assert.Equal(0, server.PeerWeight);
        Assert.True(server.Identity.IsFenced);

        await server.Identity.SetWeightAsync(330);
        server.Discovery.SetLocalWeight("work", 330);
        ZLinkClientServerServerDescriptor? updatedDescriptor = null;
        var publishDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (DateTime.UtcNow < publishDeadline)
        {
            var page = await server.Store.ListClientServersAsync("work", new ZLinkPageRequest(10));
            if (page.Items.Count == 1 && page.Items[0].DescriptorRevision == 2UL)
            {
                updatedDescriptor = page.Items[0];
                break;
            }
            await Task.Delay(10);
        }
        Assert.NotNull(updatedDescriptor);
        Assert.Equal(ZLinkFrameworkRuntimeState.Serving, updatedDescriptor!.State);
        Assert.Equal(330, updatedDescriptor.Weight);
        Assert.Equal(0, server.PeerWeight);

        server.Identity.SyncOwnerAdmission(() => true);
        var finalRestoreDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (server.PeerWeight != 330 && DateTime.UtcNow < finalRestoreDeadline)
            await Task.Delay(10);
        Assert.Equal(330, server.PeerWeight);
        Assert.False(server.Identity.IsFenced);

        Assert.True(await server.Discovery.MarkDrainingAsync(CancellationToken.None));
        var draining = await server.Store.ListClientServersAsync("work", new ZLinkPageRequest(10));
        var drainingDescriptor = Assert.Single(draining.Items);
        Assert.Equal(ZLinkFrameworkRuntimeState.Draining, drainingDescriptor.State);
        Assert.Equal(0, drainingDescriptor.Weight);
        Assert.Equal(0, server.PeerWeight);
    }

    [Fact]
    public async Task DrainingAndServingTransitionsWhileAdmissionClosed_KeepDescriptorWeightIndependentOfRouterWeight()
    {
        await using var server = await FencingServer.StartAsync(weight: 220);
        await server.Discovery.StartAsync(server.State, CancellationToken.None);
        Assert.Equal(220, server.PeerWeight);

        server.Identity.SyncOwnerAdmission(() => false);
        var fenceDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (server.PeerWeight != 0 && DateTime.UtcNow < fenceDeadline)
            await Task.Delay(10);
        Assert.Equal(0, server.PeerWeight);
        Assert.True(server.Identity.IsFenced);

        Assert.True(await server.Discovery.MarkDrainingAsync(CancellationToken.None));
        var draining = await server.Store.ListClientServersAsync("work", new ZLinkPageRequest(10));
        var drainingDescriptor = Assert.Single(draining.Items);
        Assert.Equal(ZLinkFrameworkRuntimeState.Draining, drainingDescriptor.State);
        Assert.Equal(0, drainingDescriptor.Weight);
        Assert.Equal(0, server.PeerWeight);

        Assert.True(await server.Discovery.MarkServingAsync(CancellationToken.None));
        var serving = await server.Store.ListClientServersAsync("work", new ZLinkPageRequest(10));
        var servingDescriptor = Assert.Single(serving.Items);
        Assert.Equal(ZLinkFrameworkRuntimeState.Serving, servingDescriptor.State);
        Assert.Equal(220, servingDescriptor.Weight);
        Assert.Equal(0, server.PeerWeight);
        Assert.True(server.Identity.IsFenced);

        server.Identity.SyncOwnerAdmission(() => true);
        var restoreDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (server.PeerWeight != 220 && DateTime.UtcNow < restoreDeadline)
            await Task.Delay(10);
        Assert.Equal(220, server.PeerWeight);
        Assert.False(server.Identity.IsFenced);
    }

    // A started ClientServer server and a location runtime whose owner admission ends 8 s after
    // each renewal on the manual clock. Tests register the server through Discovery.
    private sealed class FencingServer(
        ServiceProvider provider,
        ZLinkFrameworkRuntime runtime,
        ZLinkFrameworkComponentState state,
        ZLinkClientServerServerIdentity identity,
        IRouterSocket router,
        ManualTimeProvider time,
        HangingRenewClientServerStore store,
        ZLinkLocationRuntime locations,
        ZLinkClientServerDiscovery discovery
    ) : IAsyncDisposable
    {
        internal ZLinkFrameworkComponentState State => state;
        internal ZLinkClientServerServerIdentity Identity => identity;
        internal ManualTimeProvider Time => time;
        internal HangingRenewClientServerStore Store => store;
        internal ZLinkLocationRuntime Locations => locations;
        internal ZLinkClientServerDiscovery Discovery => discovery;
        internal int PeerWeight => router.Options.PeerWeight;

        internal static async Task<FencingServer> StartAsync(
            int weight,
            bool deferInitialPublication = false
        )
        {
            var time = new ManualTimeProvider();
            var store = new HangingRenewClientServerStore(
                new ZLinkInMemoryLocationRepository(time)
            );
            var locationOptions = new ZLinkLocationOptions
            {
                OwnerLeaseTtl = TimeSpan.FromSeconds(10),
                OwnerLeaseFencingMargin = TimeSpan.FromSeconds(2),
                OwnerLeaseRenewInterval = TimeSpan.FromSeconds(2),
                OwnerLeaseRenewTimeout = TimeSpan.FromSeconds(2),
            };
            var locations = new ZLinkLocationRuntime(locationOptions, store, time)
            {
                DeferInitialPublication = deferInitialPublication,
            };
            var discovery = new ZLinkClientServerDiscovery(
                store,
                locations,
                locationOptions,
                leases: null
            );

            var services = new ServiceCollection();
            services.AddZLinkFramework(options =>
            {
                options.DisableImplicitHandlerAutoRegistration();
                options
                    .AddClientServerChannel("work")
                    .Server()
                    .Listen(0)
                    .SetBindHost("127.0.0.1")
                    .SetAdvertiseHost("127.0.0.1")
                    .SetWeight(weight)
                    .AddRequestHandler<PingHandler, PingRequest, PingReply>();
            });
            var provider = services.BuildServiceProvider();
            var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
            await runtime.StartAsync(CancellationToken.None);
            await locations.StartAsync(RoutingId.From("owner-server-fence"));

            var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
            var bundle = await state.RunStateAsync(() =>
                state.ClientServerServerBundles[ZLinkChannelName.FromBoundary("work", "channel")]
            );
            return new FencingServer(
                provider,
                runtime,
                state,
                bundle.ClientServerServer!,
                Assert.IsAssignableFrom<IRouterSocket>(bundle.Socket),
                time,
                store,
                locations,
                discovery
            );
        }

        public async ValueTask DisposeAsync()
        {
            store.ReleaseHang();
            await discovery.DisposeAsync();
            await locations.StopAsync();
            await runtime.StopAsync(CancellationToken.None);
            await locations.DisposeAsync();
            await provider.DisposeAsync();
        }
    }

    private static async Task VerifyNotAcceptingRequestAndSendAsync(
        ZLinkClientServerServerIdentity identity,
        string expectedReason
    )
    {
        var logger = new CapturingLogger();
        var registration = new ZLinkFrameworkRegistration();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Errors);
        var errors = new ZLinkDispatchErrorReporter(registration.DispatchOptions, logger);
        var groups = new HashSet<string>(StringComparer.Ordinal);
        var commandPipeline = new ZLinkChannelCommandDispatchPipeline(
            null,
            new ZLinkHandlerRegistry([]),
            null!,
            _ => groups,
            errors,
            registration.Codecs
        );
        var requestPipeline = new ZLinkChannelRequestDispatchPipeline(
            null,
            new ZLinkHandlerRegistry([]),
            null!,
            _ => groups,
            registration.Codecs,
            errors
        );
        var dispatcher = new ZLinkClientServerDispatcher(
            commandPipeline,
            requestPipeline,
            registration.Codecs,
            static () => false,
            errors
        );

        await using var ctx = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var router = ctx.CreateRouterSocket();
        await using var dealer = ctx.CreateDealerSocket();
        router.SetRoutingId(RoutingId.From("fence-router"));
        router.Bind("tcp://127.0.0.1:*");
        dealer.SetRoutingId(RoutingId.From("fence-dealer"));
        dealer.Options.Linger = TimeSpan.Zero;
        dealer.Connect(router.Options.LastEndpoint);
        await using var dealerPoller = await ZLinkBackendSocketPoller.CreateRegisteredAsync(dealer);
        using var pollCts = new CancellationTokenSource();
        var dealerPump = Task.Run(async () =>
        {
            while (!pollCts.IsCancellationRequested)
            {
                try
                {
                    await dealerPoller
                        .WaitAsync(TimeSpan.FromMilliseconds(50), pollCts.Token)
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        });

        try
        {
            var gate = new ZLinkChannelReplyGate();
            var reqHeader = new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "work",
                nameof(PingRequest),
                ZLinkEnvelopeCodec.DefaultContentType,
                "corr-fenced",
                null,
                null,
                null,
                null
            );
            var reqParts = ZLinkEnvelopeCodec.EncodeChannelRecord(
                reqHeader,
                new PingRequest("in-flight"),
                typeof(PingRequest),
                registration.Codecs
            );
            Task<IReadOnlyList<Message>> replyTask;
            try
            {
                var submission = dealer
                    .Request()
                    .Messages(reqParts)
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async();
                replyTask = submission.Reply;
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(reqParts);
            }

            using var receivedReq = Received.Create();
            var recvDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (!router.Recv(receivedReq, RecvFlags.DontWait) && DateTime.UtcNow < recvDeadline)
                await Task.Delay(5);
            Assert.NotNull(receivedReq.ReplyToken);

            await dispatcher.DispatchAsync(
                "work",
                router,
                receivedReq,
                gate,
                CancellationToken.None,
                identity: identity
            );

            var replyParts = await replyTask.WaitAsync(TimeSpan.FromSeconds(5));
            try
            {
                var replyPayload = ZLinkEnvelopeCodec.DecodeChannelRecord(replyParts);
                var replyHeader = ZLinkEnvelopeCodec.DecodeHeader(
                    replyPayload,
                    validateFlow: false
                );
                Assert.Equal(ZLinkMessageKind.Error, replyHeader.Kind);
                Assert.Equal("REJECTED", replyHeader.ErrorCode, StringComparer.OrdinalIgnoreCase);
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(replyParts);
            }

            // Now send a one-way Command while not accepting; verify drop + 1 diagnostic record.
            var sendHeader = new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Command,
                "work",
                nameof(OneWayNotice),
                ZLinkEnvelopeCodec.DefaultContentType,
                null,
                null,
                null,
                null,
                null
            );
            var sendParts = ZLinkEnvelopeCodec.EncodeChannelRecord(
                sendHeader,
                new OneWayNotice("dropped"),
                typeof(OneWayNotice),
                registration.Codecs
            );
            try
            {
                await dealer.Send().Messages(sendParts).Async().EnsureAcceptedAsync();
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(sendParts);
            }

            using var receivedSend = Received.Create();
            recvDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (!router.Recv(receivedSend, RecvFlags.DontWait) && DateTime.UtcNow < recvDeadline)
                await Task.Delay(5);
            Assert.Null(receivedSend.ReplyToken);

            // Earlier records are delivered on another thread; count only after they arrive.
            MessageFlowDeliveryTests.WaitForDelivery();
            var beforeCount = logger.Entries.Count;
            await dispatcher.DispatchAsync(
                "work",
                router,
                receivedSend,
                gate,
                CancellationToken.None,
                identity: identity
            );
            MessageFlowDeliveryTests.WaitForDelivery();
            var added = logger.Entries.Skip(beforeCount).ToArray();
            Assert.Single(added);
            Assert.Contains(expectedReason, added[0].Message, StringComparison.Ordinal);
        }
        finally
        {
            await pollCts.CancelAsync();
            await dealerPump;
        }
    }

    private sealed class CapturingLogger : ILogger
    {
        public ConcurrentQueue<(
            LogLevel Level,
            EventId EventId,
            string Message,
            IReadOnlyList<KeyValuePair<string, object?>> Properties
        )> Entries { get; } = new();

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
            var props = state is IEnumerable<KeyValuePair<string, object?>> pairs
                ? pairs.ToArray()
                : Array.Empty<KeyValuePair<string, object?>>();
            Entries.Enqueue((logLevel, eventId, formatter(state, exception), props));
        }
    }

    private sealed class HangingRenewClientServerStore(ZLinkInMemoryLocationRepository inner)
        : ZLinkLocationStoreTestDouble
    {
        private int _hangNext;
        private readonly TaskCompletionSource _hangGate = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource _renewEntered = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        public Task RenewEntered => _renewEntered.Task;
        public bool RenewReleased => _hangGate.Task.IsCompleted;

        public void HangNextRenew() => Volatile.Write(ref _hangNext, 1);

        public void ReleaseHang()
        {
            Volatile.Write(ref _hangNext, 0);
            _hangGate.TrySetResult();
        }

        public override ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => inner.ClaimOwnerLeaseAsync(ownerId, leaseTtl, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        ) => inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);

        public override async ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            if (Volatile.Read(ref _hangNext) != 0)
            {
                _renewEntered.TrySetResult();
                await _hangGate.Task.ConfigureAwait(false);
            }
            return await inner
                .RenewOwnerLeaseAsync(token, leaseTtl, cancellationToken)
                .ConfigureAwait(false);
        }

        public override ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            CancellationToken cancellationToken = default
        ) => inner.ReleaseOwnerLeaseAsync(token, cancellationToken);

        public override ValueTask<ZLinkLocationWriteResult> UpdateClientServerAsync(
            ZLinkClientServerServerDescriptor descriptor,
            ZLinkLocationWriteIntent intent,
            CancellationToken cancellationToken = default
        ) => inner.UpdateClientServerAsync(descriptor, intent, cancellationToken);

        public override ValueTask<ZLinkLocationWriteStatus> RemoveClientServerAsync(
            ZLinkClientServerServerDescriptorKey key,
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveClientServerAsync(key, owner, cancellationToken);

        public override ValueTask<
            ZLinkLocationPage<ZLinkClientServerServerDescriptor>
        > ListClientServersAsync(
            string channelName,
            ZLinkPageRequest pageRequest,
            CancellationToken cancellationToken = default
        ) => inner.ListClientServersAsync(channelName, pageRequest, cancellationToken);

        public override ValueTask<long> RemoveAllByOwnerAsync(
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveAllByOwnerAsync(owner, cancellationToken);
    }

    [Fact]
    public async Task WrongChannelMessage_LogsPerMessageWithExactFields_RepliesProtocolErrorOnlyOnRequest_KeepsConnection_AndFencesHandoverDisconnect()
    {
        // Part 1: Verify ConnectionId fencing across same-RID handover in server monitor table.
        var peerAddresses =
            new ConcurrentDictionary<RoutingId, ZLinkChannelReceiveLoop.PeerAddressEntry>();
        var peerRid = RoutingId.From("peer-handover");
        ZLinkChannelReceiveLoop.ApplyServerMonitorEvent(
            new MonitorEvent(
                MonitorEventType.ConnectionReady,
                1,
                peerRid,
                "tcp://127.0.0.1:7000",
                "tcp://127.0.0.1:50001",
                ConnectionId: 101,
                TransportLane: 0,
                Flags: MonitorEventFlags.ConnectionReadyEdge
            ),
            peerAddresses
        );
        Assert.Equal("tcp://127.0.0.1:50001", peerAddresses[peerRid].Address);

        ZLinkChannelReceiveLoop.ApplyServerMonitorEvent(
            new MonitorEvent(
                MonitorEventType.ConnectionReady,
                1,
                peerRid,
                "tcp://127.0.0.1:7000",
                "tcp://127.0.0.1:50002",
                ConnectionId: 202,
                TransportLane: 0,
                Flags: MonitorEventFlags.ConnectionReadyEdge
            ),
            peerAddresses
        );
        Assert.Equal("tcp://127.0.0.1:50002", peerAddresses[peerRid].Address);

        // Stale disconnect from ConnectionId 101 must NOT erase ConnectionId 202's address.
        ZLinkChannelReceiveLoop.ApplyServerMonitorEvent(
            new MonitorEvent(
                MonitorEventType.Disconnected,
                0,
                peerRid,
                "tcp://127.0.0.1:7000",
                "tcp://127.0.0.1:50001",
                ConnectionId: 101,
                TransportLane: 0,
                Flags: MonitorEventFlags.None
            ),
            peerAddresses
        );
        Assert.True(peerAddresses.TryGetValue(peerRid, out var kept));
        Assert.Equal("tcp://127.0.0.1:50002", kept.Address);
        Assert.Equal(202UL, kept.ConnectionId);

        // Matching disconnect from ConnectionId 202 removes the entry.
        ZLinkChannelReceiveLoop.ApplyServerMonitorEvent(
            new MonitorEvent(
                MonitorEventType.Disconnected,
                0,
                peerRid,
                "tcp://127.0.0.1:7000",
                "tcp://127.0.0.1:50002",
                ConnectionId: 202,
                TransportLane: 0,
                Flags: MonitorEventFlags.None
            ),
            peerAddresses
        );
        Assert.False(peerAddresses.ContainsKey(peerRid));

        // Part 2: Verify per-message structured LogError with exact 4 field names,
        // ProtocolError reply only on request, drop on one-way send, and unknown address fallback.
        var wrongChannelLogger = new CapturingLogger();
        var dispatchLogger = new CapturingLogger();
        var registration = new ZLinkFrameworkRegistration();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Errors);
        var errors = new ZLinkDispatchErrorReporter(registration.DispatchOptions, dispatchLogger);
        var groups = new HashSet<string>(StringComparer.Ordinal);
        var dispatcher = new ZLinkClientServerDispatcher(
            new ZLinkChannelCommandDispatchPipeline(
                null,
                new ZLinkHandlerRegistry([]),
                null!,
                _ => groups,
                errors,
                registration.Codecs
            ),
            new ZLinkChannelRequestDispatchPipeline(
                null,
                new ZLinkHandlerRegistry([]),
                null!,
                _ => groups,
                registration.Codecs,
                errors
            ),
            registration.Codecs,
            static () => false,
            errors,
            wrongChannelLogger
        );

        await using var ctx = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var router = ctx.CreateRouterSocket();
        await using var dealer = ctx.CreateDealerSocket();
        router.SetRoutingId(RoutingId.From("wrong-ch-router"));
        using var routerMonitor = router.MonitorOpen(
            SocketEvent.ConnectionReady | SocketEvent.Disconnected
        );
        router.Bind("tcp://127.0.0.1:*");
        var senderRid = RoutingId.From("wrong-ch-dealer");
        dealer.SetRoutingId(senderRid);
        dealer.Options.Linger = TimeSpan.Zero;
        dealer.Connect(router.Options.LastEndpoint);

        await using var dealerPoller = await ZLinkBackendSocketPoller.CreateRegisteredAsync(dealer);
        using var pollCts = new CancellationTokenSource();
        var dealerPump = Task.Run(async () =>
        {
            while (!pollCts.IsCancellationRequested)
            {
                try
                {
                    await dealerPoller
                        .WaitAsync(TimeSpan.FromMilliseconds(50), pollCts.Token)
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        });

        try
        {
            // Wait for server monitor to record dealer's address.
            var liveAddresses =
                new ConcurrentDictionary<RoutingId, ZLinkChannelReceiveLoop.PeerAddressEntry>();
            var readyDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (DateTime.UtcNow < readyDeadline && !liveAddresses.ContainsKey(senderRid))
            {
                ZLinkChannelReceiveLoop.DrainServerMonitor(routerMonitor, liveAddresses);
                await Task.Delay(10);
            }
            Assert.True(liveAddresses.TryGetValue(senderRid, out var observedEntry));
            Assert.False(string.IsNullOrEmpty(observedEntry.Address));

            var gate = new ZLinkChannelReplyGate();
            // Send 2 wrong-channel requests from the same peer: both must log (no coalescing).
            for (var index = 0; index < 2; index++)
            {
                var wrongReqHeader = new ZLinkEnvelopeHeader(
                    ZLinkMessageKind.Request,
                    "other-channel",
                    nameof(PingRequest),
                    ZLinkEnvelopeCodec.DefaultContentType,
                    $"corr-wrong-{index}",
                    null,
                    null,
                    null,
                    null
                );
                var reqParts = ZLinkEnvelopeCodec.EncodeChannelRecord(
                    wrongReqHeader,
                    new PingRequest($"wrong-{index}"),
                    typeof(PingRequest),
                    registration.Codecs
                );
                Task<IReadOnlyList<Message>> replyTask;
                try
                {
                    replyTask = dealer
                        .Request()
                        .Messages(reqParts)
                        .Timeout(TimeSpan.FromSeconds(5))
                        .Async()
                        .Reply;
                }
                finally
                {
                    ZLinkMessageParts.DisposeAll(reqParts);
                }

                using var rec = Received.Create();
                var d = DateTime.UtcNow + TimeSpan.FromSeconds(5);
                while (!router.Recv(rec, RecvFlags.DontWait) && DateTime.UtcNow < d)
                    await Task.Delay(5);

                await dispatcher.DispatchAsync(
                    "work",
                    router,
                    rec,
                    gate,
                    CancellationToken.None,
                    resolvePeerAddress: rid =>
                        liveAddresses.TryGetValue(rid, out var e) ? e.Address : null
                );

                var replyParts = await replyTask.WaitAsync(TimeSpan.FromSeconds(5));
                try
                {
                    var replyHeader = ZLinkEnvelopeCodec.DecodeHeader(
                        ZLinkEnvelopeCodec.DecodeChannelRecord(replyParts),
                        validateFlow: false
                    );
                    Assert.Equal(ZLinkMessageKind.Error, replyHeader.Kind);
                    Assert.Equal(
                        "PROTOCOL_ERROR",
                        replyHeader.ErrorCode,
                        StringComparer.OrdinalIgnoreCase
                    );
                }
                finally
                {
                    ZLinkMessageParts.DisposeAll(replyParts);
                }
            }

            // Send 1 wrong-channel one-way send with unknown address resolver -> logs "(unknown)".
            var wrongSendHeader = new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Command,
                "other-channel",
                nameof(OneWayNotice),
                ZLinkEnvelopeCodec.DefaultContentType,
                null,
                null,
                null,
                null,
                null
            );
            var sendParts = ZLinkEnvelopeCodec.EncodeChannelRecord(
                wrongSendHeader,
                new OneWayNotice("wrong-send"),
                typeof(OneWayNotice),
                registration.Codecs
            );
            try
            {
                await dealer.Send().Messages(sendParts).Async().EnsureAcceptedAsync();
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(sendParts);
            }

            using var recSend = Received.Create();
            var sd = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (!router.Recv(recSend, RecvFlags.DontWait) && DateTime.UtcNow < sd)
                await Task.Delay(5);

            await dispatcher.DispatchAsync(
                "work",
                router,
                recSend,
                gate,
                CancellationToken.None,
                resolvePeerAddress: null
            );

            var logs = wrongChannelLogger.Entries.ToArray();
            Assert.Equal(3, logs.Length);
            foreach (var entry in logs)
            {
                Assert.Equal(LogLevel.Error, entry.Level);
                Assert.Equal("zlink.runtime.client_server.wrong_channel", entry.EventId.Name);
                Assert.StartsWith("zlink.runtime.client_server.wrong_channel", entry.Message);
                var map = entry.Properties.ToDictionary(
                    static kv => kv.Key,
                    static kv => kv.Value?.ToString()
                );
                Assert.Equal("work", map["server_channel"]);
                Assert.Equal("other-channel", map["message_channel"]);
                Assert.Equal(senderRid.ToString(), map["sender_rid"]);
                Assert.True(map.ContainsKey("sender_address"));
            }
            Assert.Equal(
                observedEntry.Address,
                logs[0].Properties.First(kv => kv.Key == "sender_address").Value?.ToString()
            );
            Assert.Equal(
                observedEntry.Address,
                logs[1].Properties.First(kv => kv.Key == "sender_address").Value?.ToString()
            );
            Assert.Equal(
                "(unknown)",
                logs[2].Properties.First(kv => kv.Key == "sender_address").Value?.ToString()
            );
        }
        finally
        {
            await pollCts.CancelAsync();
            await dealerPump;
        }
    }

    [Fact]
    public async Task InvalidKindOrReplyTokenMismatch_FollowsReplyRouteRemains()
    {
        var dispatchLogger = new CapturingLogger();
        var registration = new ZLinkFrameworkRegistration();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Errors);
        var errors = new ZLinkDispatchErrorReporter(registration.DispatchOptions, dispatchLogger);
        var groups = new HashSet<string>(StringComparer.Ordinal);
        var dispatcher = new ZLinkClientServerDispatcher(
            new ZLinkChannelCommandDispatchPipeline(
                null,
                new ZLinkHandlerRegistry([]),
                null!,
                _ => groups,
                errors,
                registration.Codecs
            ),
            new ZLinkChannelRequestDispatchPipeline(
                null,
                new ZLinkHandlerRegistry([]),
                null!,
                _ => groups,
                registration.Codecs,
                errors
            ),
            registration.Codecs,
            static () => false,
            errors
        );

        await using var ctx = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var router = ctx.CreateRouterSocket();
        await using var dealer = ctx.CreateDealerSocket();
        router.SetRoutingId(RoutingId.From("rtr-kind"));
        router.Bind("tcp://127.0.0.1:*");
        dealer.SetRoutingId(RoutingId.From("dlr-kind"));
        dealer.Options.Linger = TimeSpan.Zero;
        dealer.Connect(router.Options.LastEndpoint);

        await using var dealerPoller = await ZLinkBackendSocketPoller.CreateRegisteredAsync(dealer);
        using var pollCts = new CancellationTokenSource();
        var dealerPump = Task.Run(async () =>
        {
            while (!pollCts.IsCancellationRequested)
            {
                try
                {
                    await dealerPoller
                        .WaitAsync(TimeSpan.FromMilliseconds(50), pollCts.Token)
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        });

        try
        {
            var gate = new ZLinkChannelReplyGate();

            // 1) Command carrying ReplyToken -> ProtocolError reply.
            var cmdWithTokenHeader = new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Command,
                "work",
                nameof(OneWayNotice),
                ZLinkEnvelopeCodec.DefaultContentType,
                "corr-cmd-token",
                null,
                null,
                null,
                null
            );
            var cmdParts = ZLinkEnvelopeCodec.EncodeChannelRecord(
                cmdWithTokenHeader,
                new OneWayNotice("bad"),
                typeof(OneWayNotice),
                registration.Codecs
            );
            Task<IReadOnlyList<Message>> cmdReplyTask;
            try
            {
                cmdReplyTask = dealer
                    .Request()
                    .Messages(cmdParts)
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async()
                    .Reply;
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(cmdParts);
            }
            using (var rec = Received.Create())
            {
                var d = DateTime.UtcNow + TimeSpan.FromSeconds(5);
                while (!router.Recv(rec, RecvFlags.DontWait) && DateTime.UtcNow < d)
                    await Task.Delay(5);
                Assert.NotNull(rec.ReplyToken);
                await dispatcher.DispatchAsync("work", router, rec, gate, CancellationToken.None);
            }
            var cmdReply = await cmdReplyTask.WaitAsync(TimeSpan.FromSeconds(5));
            try
            {
                var h = ZLinkEnvelopeCodec.DecodeHeader(
                    ZLinkEnvelopeCodec.DecodeChannelRecord(cmdReply),
                    validateFlow: false
                );
                Assert.Equal(ZLinkMessageKind.Error, h.Kind);
                Assert.Equal("PROTOCOL_ERROR", h.ErrorCode, StringComparer.OrdinalIgnoreCase);
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(cmdReply);
            }

            // 2) Request sent via one-way send (no ReplyToken) -> dropped and reported with action=drop.
            var reqNoTokenHeader = new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "work",
                nameof(PingRequest),
                ZLinkEnvelopeCodec.DefaultContentType,
                "corr-req-notoken",
                null,
                null,
                null,
                null
            );
            var reqParts = ZLinkEnvelopeCodec.EncodeChannelRecord(
                reqNoTokenHeader,
                new PingRequest("bad"),
                typeof(PingRequest),
                registration.Codecs
            );
            try
            {
                await dealer.Send().Messages(reqParts).Async().EnsureAcceptedAsync();
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(reqParts);
            }
            // Earlier records are delivered on another thread; count only after they arrive.
            MessageFlowDeliveryTests.WaitForDelivery();
            var beforeDrop = dispatchLogger.Entries.Count;
            using (var rec = Received.Create())
            {
                var d = DateTime.UtcNow + TimeSpan.FromSeconds(5);
                while (!router.Recv(rec, RecvFlags.DontWait) && DateTime.UtcNow < d)
                    await Task.Delay(5);
                Assert.Null(rec.ReplyToken);
                await dispatcher.DispatchAsync("work", router, rec, gate, CancellationToken.None);
            }
            MessageFlowDeliveryTests.WaitForDelivery();
            var dropEntries = dispatchLogger.Entries.Skip(beforeDrop).ToArray();
            Assert.Single(dropEntries);
            Assert.Contains("drop", dropEntries[0].Message, StringComparison.OrdinalIgnoreCase);
        }
        finally
        {
            await pollCts.CancelAsync();
            await dealerPump;
        }
    }

    [Fact]
    public async Task ServerOnly_IsReady_RequiresPositiveWeightReadyTarget()
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .SetWeight(100)
                .AddRequestHandler<PingHandler, PingRequest, PingReply>()
        );
        await using var provider = services.BuildServiceProvider();
        var host = provider.GetRequiredService<IHostedService>();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var monitoring = provider.GetRequiredService<IZLinkClientServerRuntime>();
        await host.StartAsync(CancellationToken.None);
        try
        {
            var initial = monitoring.GetStatus("work");
            Assert.Equal(
                Zlink.Framework.Contracts.Configuration.ZLinkClientServerRole.Server,
                initial.LocalRole
            );
            Assert.True(initial.IsReady);
            Assert.Equal(1, initial.ReadyTargetCount);
            Assert.Equal(100, Assert.Single(initial.Targets).Weight);

            var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
            var identity = await state.RunStateAsync(() =>
                state
                    .ClientServerServerBundles[ZLinkChannelName.FromBoundary("work", "channel")]
                    .ClientServerServer!
            );

            await identity.SetWeightAsync(0);
            var zeroWeight = monitoring.GetStatus("work");
            Assert.Equal(1, zeroWeight.ReadyTargetCount);
            Assert.False(zeroWeight.IsReady);
            Assert.Equal(0, Assert.Single(zeroWeight.Targets).Weight);

            await identity.SetWeightAsync(250);
            var restored = monitoring.GetStatus("work");
            Assert.Equal(1, restored.ReadyTargetCount);
            Assert.True(restored.IsReady);
            Assert.Equal(250, Assert.Single(restored.Targets).Weight);
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task QueueClosedRejection_RepliesShuttingDown_WhileDrainRepliesRejected()
    {
        var registration = new ZLinkFrameworkRegistration();
        var groups = new HashSet<string>(StringComparer.Ordinal);
        var dispatcher = new ZLinkClientServerDispatcher(
            new ZLinkChannelCommandDispatchPipeline(
                null,
                new ZLinkHandlerRegistry([]),
                null!,
                _ => groups,
                null,
                registration.Codecs
            ),
            new ZLinkChannelRequestDispatchPipeline(
                null,
                new ZLinkHandlerRegistry([]),
                null!,
                _ => groups,
                registration.Codecs,
                null
            ),
            registration.Codecs,
            static () => false
        );

        await using var ctx = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var router = ctx.CreateRouterSocket();
        await using var dealer = ctx.CreateDealerSocket();
        router.SetRoutingId(RoutingId.From("rtr-qclosed"));
        router.Bind("tcp://127.0.0.1:*");
        dealer.SetRoutingId(RoutingId.From("dlr-qclosed"));
        dealer.Options.Linger = TimeSpan.Zero;
        dealer.Connect(router.Options.LastEndpoint);

        await using var dealerPoller = await ZLinkBackendSocketPoller.CreateRegisteredAsync(dealer);
        using var pollCts = new CancellationTokenSource();
        var dealerPump = Task.Run(async () =>
        {
            while (!pollCts.IsCancellationRequested)
            {
                try
                {
                    await dealerPoller
                        .WaitAsync(TimeSpan.FromMilliseconds(50), pollCts.Token)
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        });

        try
        {
            var gate = new ZLinkChannelReplyGate();
            var identity = new ZLinkClientServerServerIdentity(
                "work",
                RoutingId.From("rtr-qclosed"),
                1,
                "local",
                100,
                router.Options.LastEndpoint!
            );
            // 1) In-flight request sent just before weight 0 reaches client, arriving during
            // drain (queue still open) -> Rejected.
            // A request that was refused because the connection was not up yet is sent again later,
            // so the second one could overtake it: only accepted messages keep their order.
            var drainRequest = SendRawRequest(dealer, registration.Codecs, "corr-drain");
            await drainRequest.Admitted.WaitAsync(TimeSpan.FromSeconds(5));
            var closedRequest = SendRawRequest(dealer, registration.Codecs, "corr-closed");
            using var recDrain = Received.Create();
            using var recClosed = Received.Create();
            Assert.True(await ReceiveAsync(recDrain), "The first request did not arrive.");
            Assert.True(await ReceiveAsync(recClosed), "The second request did not arrive.");

            await identity.AttachRouterAsync(router);
            await identity.MarkDrainingAsync();

            await dispatcher.DispatchAsync(
                "work",
                router,
                recDrain,
                gate,
                CancellationToken.None,
                identity: identity
            );
            var drainReply = await drainRequest.Reply.WaitAsync(TimeSpan.FromSeconds(5));
            try
            {
                var err = Assert.Throws<ZLinkFrameworkException>(() =>
                    ZLinkClientCallCodec.DecodeChannelRecordReplyAndDispose<PingReply>(
                        drainReply,
                        "empty",
                        "failed",
                        registration.Codecs
                    )
                );
                Assert.Equal(ZLinkFrameworkErrorKind.Rejected, err.Kind);
            }
            catch
            {
                ZLinkMessageParts.DisposeAll(drainReply);
                throw;
            }

            // 2) Rejected after the dispatch queue has closed -> ShuttingDown.
            dispatcher.RejectQueueClosed("work", router, recClosed, gate);
            var closedReply = await closedRequest.Reply.WaitAsync(TimeSpan.FromSeconds(5));
            try
            {
                var err = Assert.Throws<ZLinkFrameworkException>(() =>
                    ZLinkClientCallCodec.DecodeChannelRecordReplyAndDispose<PingReply>(
                        closedReply,
                        "empty",
                        "failed",
                        registration.Codecs
                    )
                );
                Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, err.Kind);
            }
            catch
            {
                ZLinkMessageParts.DisposeAll(closedReply);
                throw;
            }
        }
        finally
        {
            await pollCts.CancelAsync();
            await dealerPump;
        }

        async Task<bool> ReceiveAsync(Received received)
        {
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (!router.Recv(received, RecvFlags.DontWait))
            {
                if (DateTime.UtcNow >= deadline)
                    return false;
                await Task.Delay(5);
            }
            return true;
        }

        static RequestSubmission SendRawRequest(
            IDealerSocket dealer,
            ZLinkCodecRegistryBuilder codecs,
            string correlationId
        )
        {
            var header = new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "work",
                nameof(PingRequest),
                ZLinkEnvelopeCodec.DefaultContentType,
                correlationId,
                null,
                null,
                null,
                null
            );
            using var msg = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
                header,
                new PingRequest("x"),
                typeof(PingRequest),
                codecs
            );
            return dealer.Request().Message(msg).Timeout(TimeSpan.FromSeconds(5)).Async();
        }
    }

    [Fact]
    public async Task MarkServingDuringPendingWaitForAcceptedWork_CompletesStaleWaiterInsteadOfHanging()
    {
        var identity = new ZLinkClientServerServerIdentity(
            "work",
            RoutingId.From("rtr-s10"),
            1,
            "plaintext",
            100,
            "tcp://127.0.0.1:41000"
        );
        Assert.True(identity.TryBeginAcceptedWork());
        await identity.MarkDrainingAsync();

        var waitTask = identity.WaitForAcceptedWorkAsync();
        Assert.False(waitTask.IsCompleted);

        // Transitioning back to Serving must unblock the old waiter rather than stranding it.
        await identity.MarkServingAsync();
        await waitTask.WaitAsync(TimeSpan.FromSeconds(2));

        identity.EndAcceptedWork();
    }

    [Fact]
    public void WaitForAcceptedWorkAsync_WhenNotDraining_ReturnsCompletedTask()
    {
        var identity = new ZLinkClientServerServerIdentity(
            "work",
            RoutingId.From("rtr-not-draining"),
            1,
            "plaintext",
            100,
            "tcp://127.0.0.1:41001"
        );
        Assert.True(identity.TryBeginAcceptedWork());
        Assert.True(identity.WaitForAcceptedWorkAsync().IsCompleted);
        identity.EndAcceptedWork();
    }

    [Fact]
    public async Task QueueClosedRejection_WrongChannel_RepliesProtocolError_AndInvalidFrame_RecordsFailure()
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var logger = new QueueClosedRecordingLogger();
        var dispatchErrors = new ZLinkDispatchErrorReporter(registration.DispatchOptions, logger);
        var groups = new HashSet<string>(StringComparer.Ordinal);
        var dispatcher = new ZLinkClientServerDispatcher(
            new ZLinkChannelCommandDispatchPipeline(
                null,
                new ZLinkHandlerRegistry([]),
                null!,
                _ => groups,
                dispatchErrors,
                registration.Codecs
            ),
            new ZLinkChannelRequestDispatchPipeline(
                null,
                new ZLinkHandlerRegistry([]),
                null!,
                _ => groups,
                registration.Codecs,
                dispatchErrors
            ),
            registration.Codecs,
            static () => false,
            dispatchErrors,
            logger
        );

        await using var ctx = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var router = ctx.CreateRouterSocket();
        await using var dealer = ctx.CreateDealerSocket();
        router.SetRoutingId(RoutingId.From("rtr-qclosed-wc"));
        router.Bind("tcp://127.0.0.1:*");
        dealer.SetRoutingId(RoutingId.From("dlr-qclosed-wc"));
        dealer.Options.Linger = TimeSpan.Zero;
        dealer.Connect(router.Options.LastEndpoint);

        await using var dealerPoller = await ZLinkBackendSocketPoller.CreateRegisteredAsync(dealer);
        using var pollCts = new CancellationTokenSource();
        var dealerPump = Task.Run(async () =>
        {
            while (!pollCts.IsCancellationRequested)
            {
                try
                {
                    await dealerPoller
                        .WaitAsync(TimeSpan.FromMilliseconds(50), pollCts.Token)
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        });

        try
        {
            var gate = new ZLinkChannelReplyGate();
            // 1) Wrong channel request arriving when queue is closed -> ProtocolError + wrong_channel log.
            var wrongHeader = new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "other",
                nameof(PingRequest),
                ZLinkEnvelopeCodec.DefaultContentType,
                "corr-wrong-ch",
                null,
                null,
                null,
                null
            );
            using var wrongMsg = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
                wrongHeader,
                new PingRequest("x"),
                typeof(PingRequest),
                registration.Codecs
            );
            var wrongReplyTask = dealer
                .Request()
                .Message(wrongMsg)
                .Timeout(TimeSpan.FromSeconds(5))
                .Async()
                .Reply;

            // 2) Malformed frame arriving when queue is closed -> invalid_frame dispatch error.
            using var badMsg = Message.From(new byte[] { 0xFF });
            await dealer.Send().Message(badMsg).Async().EnsureAcceptedAsync();

            using var recWrong = Received.Create();
            using var recBad = Received.Create();
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (!router.Recv(recWrong, RecvFlags.DontWait) && DateTime.UtcNow < deadline)
                await Task.Delay(5);
            while (!router.Recv(recBad, RecvFlags.DontWait) && DateTime.UtcNow < deadline)
                await Task.Delay(5);

            // In case the one-way malformed frame arrived before the request, swap.
            if (recWrong.ReplyToken is null)
            {
                dispatcher.RejectQueueClosed("work", router, recWrong, gate);
                dispatcher.RejectQueueClosed("work", router, recBad, gate);
            }
            else
            {
                dispatcher.RejectQueueClosed("work", router, recWrong, gate);
                dispatcher.RejectQueueClosed("work", router, recBad, gate);
            }

            var wrongReply = await wrongReplyTask.WaitAsync(TimeSpan.FromSeconds(5));
            try
            {
                var err = Assert.Throws<ZLinkFrameworkException>(() =>
                    ZLinkClientCallCodec.DecodeChannelRecordReplyAndDispose<PingReply>(
                        wrongReply,
                        "empty",
                        "failed",
                        registration.Codecs
                    )
                );
                Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, err.Kind);
            }
            catch
            {
                ZLinkMessageParts.DisposeAll(wrongReply);
                throw;
            }

            var logDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (
                (
                    !logger.Messages.Any(m => m.Contains("wrong_channel", StringComparison.Ordinal))
                    || !logger.Messages.Any(m =>
                        m.Contains("invalid_frame", StringComparison.Ordinal)
                    )
                )
                && DateTime.UtcNow < logDeadline
            )
            {
                await Task.Delay(10);
            }

            Assert.Contains(
                logger.Messages,
                m => m.Contains("wrong_channel", StringComparison.Ordinal)
            );
            Assert.Contains(
                logger.Messages,
                m => m.Contains("invalid_frame", StringComparison.Ordinal)
            );
        }
        finally
        {
            await pollCts.CancelAsync();
            await dealerPump;
        }
    }

    private sealed class QueueClosedRecordingLogger : Microsoft.Extensions.Logging.ILogger
    {
        internal ConcurrentQueue<string> Messages { get; } = new();

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;

        public void Log<TState>(
            Microsoft.Extensions.Logging.LogLevel logLevel,
            Microsoft.Extensions.Logging.EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        ) => Messages.Enqueue(formatter(state, exception));
    }

    public sealed class QueuedDrainGate
    {
        private readonly TaskCompletionSource[] _blockerEntered;
        private readonly ManualResetEventSlim _blockerRelease = new(false);
        private readonly TaskCompletionSource _queuedGateEntered = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource _queuedGateRelease = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        public QueuedDrainGate(int blockerCount)
        {
            _blockerEntered = new TaskCompletionSource[blockerCount];
            for (var i = 0; i < blockerCount; i++)
                _blockerEntered[i] = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
        }

        public Task BlockerEntered(int index) => _blockerEntered[index].Task;

        public Task QueuedGateEntered => _queuedGateEntered.Task;

        public void EnterBlocker(int index)
        {
            _blockerEntered[index].TrySetResult();
            _blockerRelease.Wait(TimeSpan.FromSeconds(15));
        }

        public Task HoldQueuedAsync()
        {
            _queuedGateEntered.TrySetResult();
            return _queuedGateRelease.Task;
        }

        public void ReleaseBlockers() => _blockerRelease.Set();

        public void ReleaseQueued() => _queuedGateRelease.TrySetResult();

        public void ReleaseAll()
        {
            _blockerRelease.Set();
            _queuedGateRelease.TrySetResult();
        }
    }

    public sealed class QueuedDrainPingHandler(QueuedDrainGate gate)
        : IZLinkRequestHandler<PingRequest, PingReply>
    {
        public async ValueTask<PingReply> HandleAsync(
            PingRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            if (request.Value.StartsWith("block:", StringComparison.Ordinal))
            {
                var idx = int.Parse(request.Value.AsSpan("block:".Length));
                gate.EnterBlocker(idx);
            }
            else if (request.Value == "queued:0")
                await gate.HoldQueuedAsync().ConfigureAwait(false);
            return new PingReply(request.Value);
        }
    }

    [Fact]
    public async Task QueuedRequestsReceivedBeforeDrain_FinishAndHoldDrain_WhilePostDrainRequestIsRejected()
    {
        var workerCount = ZLinkProcessExecutionPool.ApplicationWorkerCount;
        const int queuedCount = 4;
        var gate = new QueuedDrainGate(workerCount);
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
                .AddRequestHandler<QueuedDrainPingHandler, PingRequest, PingReply>();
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
        var bundle = await state.RunStateAsync(() =>
            state.ClientServerServerBundles[ZLinkChannelName.FromBoundary("work", "channel")]
        );
        var serverRouter = Assert.IsAssignableFrom<IRouterSocket>(bundle.Socket);
        var identity = bundle.ClientServerServer!;

        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(endpoint)
        );
        await using var client = clientServices.BuildServiceProvider();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        var route = client.GetRequiredService<IZLinkRouteClient>();

        // Connect a raw DEALER peer before drain so we can deliver a post-drain request
        // directly to the draining server ROUTER (simulating spec 03 §6:485 wire-latency arrival).
        await using var rawCtx = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var postDrainDealer = rawCtx.CreateDealerSocket();
        postDrainDealer.SetRoutingId(RoutingId.From("post-drain-peer"));
        postDrainDealer.Options.Linger = TimeSpan.Zero;
        using var rawMonitor = postDrainDealer.MonitorOpen(SocketEvent.ConnectionReady);
        postDrainDealer.Connect(endpoint);
        var readyDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        var rawConnected = false;
        while (DateTime.UtcNow < readyDeadline)
        {
            var evt = rawMonitor.Recv(RecvFlags.DontWait);
            if (evt is { Event: MonitorEventType.ConnectionReady })
            {
                rawConnected = true;
                break;
            }
            await Task.Delay(5);
        }
        Assert.True(rawConnected);

        await using var rawPoller = await ZLinkBackendSocketPoller.CreateRegisteredAsync(
            postDrainDealer
        );
        using var rawPollCts = new CancellationTokenSource();
        var rawPump = Task.Run(async () =>
        {
            while (!rawPollCts.IsCancellationRequested)
            {
                try
                {
                    await rawPoller
                        .WaitAsync(TimeSpan.FromMilliseconds(50), rawPollCts.Token)
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        });

        Task? stopTask = null;
        try
        {
            // 1. Occupy all application worker turns one by one so each handler enters
            // synchronously on its worker thread without lane contention, keeping all
            // worker turns blocked while subsequent received requests accumulate in the queue.
            var blockerTasks = new Task<PingReply>[workerCount];
            for (var i = 0; i < workerCount; i++)
            {
                blockerTasks[i] = route
                    .RequestToChannel("work", new PingRequest($"block:{i}"))
                    .Timeout(TimeSpan.FromSeconds(15))
                    .Async<PingReply>()
                    .AsTask();
                await gate.BlockerEntered(i).WaitAsync(TimeSpan.FromSeconds(5));
            }

            // 2. Send requests that are received by router.Recv and sit in the dispatch queue.
            var queuedTasks = new Task<PingReply>[queuedCount];
            for (var i = 0; i < queuedCount; i++)
                queuedTasks[i] = route
                    .RequestToChannel("work", new PingRequest($"queued:{i}"))
                    .Timeout(TimeSpan.FromSeconds(15))
                    .Async<PingReply>()
                    .AsTask();

            var queueDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (
                state.ApplicationJobQueue.GetStatus().QueuedApplicationJobs < queuedCount
                && DateTime.UtcNow < queueDeadline
            )
                await Task.Delay(5);
            Assert.True(state.ApplicationJobQueue.GetStatus().QueuedApplicationJobs >= queuedCount);

            // 3. Begin drain while those requests are still queued.
            stopTask = hosted.StopAsync(CancellationToken.None);
            var drainDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (
                (!identity.IsDraining || serverRouter.Options.PeerWeight != 0)
                && DateTime.UtcNow < drainDeadline
            )
                await Task.Delay(5);
            Assert.True(identity.IsDraining);
            Assert.Equal(0, serverRouter.Options.PeerWeight);

            // 4. Deliver a post-drain request to the still-draining server ROUTER (simulating
            // a request sent before PeerWeight=0 propagated across the wire; identity.IsDraining
            // remains true).
            serverRouter.Options.PeerWeight = 100;
            var postDrainHeader = new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "work",
                nameof(PingRequest),
                ZLinkEnvelopeCodec.DefaultContentType,
                "post-drain-corr",
                null,
                null,
                null,
                null
            );
            using var postDrainMsg = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
                postDrainHeader,
                new PingRequest("post-drain"),
                typeof(PingRequest),
                serverRuntime.Registration.Codecs
            );
            var postDrainReplyTask = postDrainDealer
                .Request()
                .Message(postDrainMsg)
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
                .Reply;

            var postDrainQueueDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (
                state.ApplicationJobQueue.GetStatus().QueuedApplicationJobs < queuedCount + 1
                && DateTime.UtcNow < postDrainQueueDeadline
            )
                await Task.Delay(5);
            Assert.True(
                state.ApplicationJobQueue.GetStatus().QueuedApplicationJobs >= queuedCount + 1
            );

            // 5. Release initial blockers; queued:0 holds inside handler to prove drain waits for queued work.
            Assert.False(stopTask.IsCompleted);
            gate.ReleaseBlockers();
            await Task.WhenAll(blockerTasks).WaitAsync(TimeSpan.FromSeconds(10));
            await gate.QueuedGateEntered.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(stopTask.IsCompleted);

            // 6. Release queued:0; all pre-drain queued requests succeed and post-drain is Rejected.
            gate.ReleaseQueued();
            var queuedReplies = await Task.WhenAll(queuedTasks).WaitAsync(TimeSpan.FromSeconds(10));
            for (var i = 0; i < queuedCount; i++)
                Assert.Equal($"queued:{i}", queuedReplies[i].Value);

            var postDrainReply = await postDrainReplyTask.WaitAsync(TimeSpan.FromSeconds(5));
            try
            {
                var err = Assert.Throws<ZLinkFrameworkException>(() =>
                {
                    _ = ZLinkClientCallCodec.DecodeChannelRecordReplyAndDispose<PingReply>(
                        postDrainReply,
                        "empty",
                        "failed",
                        serverRuntime.Registration.Codecs
                    );
                });
                Assert.Equal(ZLinkFrameworkErrorKind.Rejected, err.Kind);
            }
            catch
            {
                ZLinkMessageParts.DisposeAll(postDrainReply);
                throw;
            }

            await stopTask.WaitAsync(TimeSpan.FromSeconds(10));
        }
        finally
        {
            gate.ReleaseAll();
            await rawPollCts.CancelAsync();
            await rawPump;
            await clientRuntime.StopAsync(CancellationToken.None);
            if (stopTask is null)
                await hosted.StopAsync(CancellationToken.None);
        }
    }

    private sealed class CasPausingClientServerStore(ZLinkInMemoryLocationRepository inner)
        : ZLinkLocationStoreTestDouble
    {
        private int _pauseNextServingRenew;
        private int _version;
        private int _concurrentUpdateObserved;
        private int _activeUpdates;
        private readonly TaskCompletionSource _servingEntered = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource _servingRelease = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        public Task ServingEntered => _servingEntered.Task;
        public bool ConcurrentUpdateObserved => Volatile.Read(ref _concurrentUpdateObserved) != 0;

        public void PauseNextServingRenew() => Volatile.Write(ref _pauseNextServingRenew, 1);

        public void ReleaseServing() => _servingRelease.TrySetResult();

        public override ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => inner.ClaimOwnerLeaseAsync(ownerId, leaseTtl, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        ) => inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => inner.RenewOwnerLeaseAsync(token, leaseTtl, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            CancellationToken cancellationToken = default
        ) => inner.ReleaseOwnerLeaseAsync(token, cancellationToken);

        public override async ValueTask<ZLinkLocationWriteResult> UpdateClientServerAsync(
            ZLinkClientServerServerDescriptor descriptor,
            ZLinkLocationWriteIntent intent,
            CancellationToken cancellationToken = default
        )
        {
            var observedVersion = Volatile.Read(ref _version);
            if (Interlocked.Increment(ref _activeUpdates) > 1)
                Volatile.Write(ref _concurrentUpdateObserved, 1);
            try
            {
                if (
                    intent == ZLinkLocationWriteIntent.Renew
                    && descriptor.State == ZLinkFrameworkRuntimeState.Serving
                    && Interlocked.Exchange(ref _pauseNextServingRenew, 0) == 1
                )
                {
                    _servingEntered.TrySetResult();
                    await _servingRelease.Task.ConfigureAwait(false);
                }

                // Enforce single-version CAS like ZLinkProviderLocationRepository: if a concurrent
                // write advanced the row version while this update was in flight, reject as conflict.
                if (
                    Interlocked.CompareExchange(ref _version, observedVersion + 1, observedVersion)
                    != observedVersion
                )
                    return ZLinkLocationWriteResult.RejectedConflict;

                return await inner
                    .UpdateClientServerAsync(descriptor, intent, cancellationToken)
                    .ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Decrement(ref _activeUpdates);
            }
        }

        public override ValueTask<ZLinkLocationWriteStatus> RemoveClientServerAsync(
            ZLinkClientServerServerDescriptorKey key,
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveClientServerAsync(key, owner, cancellationToken);

        public override ValueTask<
            ZLinkLocationPage<ZLinkClientServerServerDescriptor>
        > ListClientServersAsync(
            string channelName,
            ZLinkPageRequest page,
            CancellationToken cancellationToken = default
        ) => inner.ListClientServersAsync(channelName, page, cancellationToken);
    }

    [Fact]
    public async Task DrainingPublication_SerializesBehindInFlightServingPublication_AndNeverGetsLost()
    {
        var backing = new ZLinkInMemoryLocationRepository();
        var store = new CasPausingClientServerStore(backing);
        var locationOptions = new ZLinkLocationOptions
        {
            OwnerLeaseTtl = TimeSpan.FromSeconds(10),
            OwnerLeaseFencingMargin = TimeSpan.FromSeconds(2),
            OwnerLeaseRenewInterval = TimeSpan.FromSeconds(2),
            OwnerLeaseRenewTimeout = TimeSpan.FromSeconds(5),
        };
        await using var locationRuntime = new ZLinkLocationRuntime(locationOptions, store);
        await using var discovery = new ZLinkClientServerDiscovery(
            store,
            locationRuntime,
            locationOptions,
            leases: null
        );

        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .SetAdvertiseHost("127.0.0.1")
                .SetWeight(100)
                .AddRequestHandler<PingHandler, PingRequest, PingReply>();
        });
        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        await locationRuntime.StartAsync(RoutingId.From("owner-drain-order"));

        try
        {
            var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
            var identity = (
                await state.RunStateAsync(() =>
                    state.ClientServerServerBundles[
                        ZLinkChannelName.FromBoundary("work", "channel")
                    ]
                )
            ).ClientServerServer!;

            await discovery.StartAsync(state, CancellationToken.None);

            // Start an in-flight Serving weight publication and pause it inside UpdateClientServerAsync.
            store.PauseNextServingRenew();
            await identity.SetWeightAsync(250);
            discovery.SetLocalWeight("work", 250);
            await store.ServingEntered.WaitAsync(TimeSpan.FromSeconds(5));

            // Start Draining publication while the Serving write is still in flight.
            var drainTask = discovery.MarkDrainingAsync(CancellationToken.None).AsTask();
            await Task.Delay(50);

            // Release the in-flight Serving write; Draining must serialize behind it rather than
            // colliding on CAS or being overwritten by Serving.
            store.ReleaseServing();
            var published = await drainTask.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(published);
            Assert.False(store.ConcurrentUpdateObserved);

            var page = await backing.ListClientServersAsync("work", new ZLinkPageRequest(10));
            var stored = Assert.Single(page.Items);
            Assert.Equal(ZLinkFrameworkRuntimeState.Draining, stored.State);
            Assert.Equal(0, stored.Weight);
            Assert.Equal(3UL, stored.DescriptorRevision);
        }
        finally
        {
            store.ReleaseServing();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class CountingRenewalClientServerStore(ZLinkInMemoryLocationRepository inner)
        : ZLinkLocationStoreTestDouble
    {
        private int _leaseRenewCount;
        private int _leaseReadCount;
        private int _descriptorUpdateCount;
        private int _listClientServersCount;

        public int LeaseRenewCount => Volatile.Read(ref _leaseRenewCount);
        public int LeaseReadCount => Volatile.Read(ref _leaseReadCount);
        public int DescriptorUpdateCount => Volatile.Read(ref _descriptorUpdateCount);
        public int ListClientServersCount => Volatile.Read(ref _listClientServersCount);

        public override ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => inner.ClaimOwnerLeaseAsync(ownerId, leaseTtl, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref _leaseReadCount);
            return inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);
        }

        public override ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref _leaseRenewCount);
            return inner.RenewOwnerLeaseAsync(token, leaseTtl, cancellationToken);
        }

        public override ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            CancellationToken cancellationToken = default
        ) => inner.ReleaseOwnerLeaseAsync(token, cancellationToken);

        public override ValueTask<ZLinkLocationWriteResult> UpdateClientServerAsync(
            ZLinkClientServerServerDescriptor descriptor,
            ZLinkLocationWriteIntent intent,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref _descriptorUpdateCount);
            return inner.UpdateClientServerAsync(descriptor, intent, cancellationToken);
        }

        public override ValueTask<ZLinkLocationWriteStatus> RemoveClientServerAsync(
            ZLinkClientServerServerDescriptorKey key,
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveClientServerAsync(key, owner, cancellationToken);

        public override ValueTask<
            ZLinkLocationPage<ZLinkClientServerServerDescriptor>
        > ListClientServersAsync(
            string channelName,
            ZLinkPageRequest page,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref _listClientServersCount);
            return inner.ListClientServersAsync(channelName, page, cancellationToken);
        }
    }

    [Fact]
    public async Task UnchangedServerDescriptor_SurvivesMultipleLeasePeriodsUnderFakeClock_AndClientKeepsTargetAndCanCall()
    {
        var clock = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(clock);
        var store = new CountingRenewalClientServerStore(backing);
        var locationOptions = new ZLinkLocationOptions
        {
            OwnerLeaseTtl = TimeSpan.FromSeconds(10),
            OwnerLeaseFencingMargin = TimeSpan.FromSeconds(2),
            OwnerLeaseRenewInterval = TimeSpan.FromSeconds(2),
            OwnerLeaseRenewTimeout = TimeSpan.FromSeconds(5),
            PollingInterval = TimeSpan.FromSeconds(2),
        };

        await using var serverLocationRuntime = new ZLinkLocationRuntime(
            locationOptions,
            store,
            clock
        );
        var clientLeases = new ZLinkOwnerLeaseTracker(store, locationOptions, clock);
        await using var serverDiscovery = new ZLinkClientServerDiscovery(
            store,
            serverLocationRuntime,
            locationOptions,
            leases: null
        );
        await using var clientDiscovery = new ZLinkClientServerDiscovery(
            store,
            serverLocationRuntime,
            locationOptions,
            leases: clientLeases
        );

        var serverServices = new ServiceCollection();
        serverServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .SetAdvertiseHost("127.0.0.1")
                .SetWeight(100)
                .AddRequestHandler<PingHandler, PingRequest, PingReply>();
        });
        await using var serverProvider = serverServices.BuildServiceProvider();
        var serverRuntime = serverProvider.GetRequiredService<ZLinkFrameworkRuntime>();

        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(new ZLinkInMemoryLocationStore());
            options.AddClientServerChannel("work").Client();
        });
        await using var clientProvider = clientServices.BuildServiceProvider();
        var clientRuntime = clientProvider.GetRequiredService<ZLinkFrameworkRuntime>();

        await serverRuntime.StartAsync(CancellationToken.None);
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var serverState = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
            var clientState = await clientRuntime.EnsureStartedStateAsync(CancellationToken.None);
            var serverIdentity = (
                await serverState.RunStateAsync(() =>
                    serverState.ClientServerServerBundles[
                        ZLinkChannelName.FromBoundary("work", "channel")
                    ]
                )
            ).ClientServerServer!;

            var firstHeartbeat = clock.WaitForNextTimerAsync(
                locationOptions.OwnerLeaseRenewInterval
            );
            await serverLocationRuntime.StartAsync(RoutingId.From("server-lease-keepalive"));
            await firstHeartbeat.WaitAsync(TimeSpan.FromSeconds(5));
            await serverDiscovery.StartAsync(serverState, CancellationToken.None);
            Assert.Equal(1, store.DescriptorUpdateCount);

            var clientPollArmed = clock.WaitForNextTimerAsync(locationOptions.PollingInterval);
            await clientDiscovery.StartAsync(clientState, CancellationToken.None);
            await clientPollArmed.WaitAsync(TimeSpan.FromSeconds(5));

            var clientTransport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(() => clientTransport.ReadyCount == 1, TimeSpan.FromSeconds(5));

            var route = clientProvider.GetRequiredService<IZLinkRouteClient>();
            // Advance fake clock across 4 full OwnerLeaseTtl periods (40s = 4 * 10s)
            // without mutating the Server descriptor at all.
            for (var step = 1; step <= 20; step++)
            {
                var nextHeartbeat = clock.WaitForNextTimerAsync(
                    locationOptions.OwnerLeaseRenewInterval
                );
                var prevRenew = store.LeaseRenewCount;
                var prevList = store.ListClientServersCount;
                var prevLeaseRead = store.LeaseReadCount;

                clock.Advance(locationOptions.OwnerLeaseRenewInterval);

                await nextHeartbeat.WaitAsync(TimeSpan.FromSeconds(5));
                await WaitUntilAsync(
                    () =>
                        store.LeaseRenewCount > prevRenew
                        && store.ListClientServersCount > prevList
                        && store.LeaseReadCount > prevLeaseRead,
                    TimeSpan.FromSeconds(5)
                );

                Assert.Equal(1, clientTransport.ReadyCount);

                if (step % 5 == 0)
                {
                    Assert.Equal(1, store.DescriptorUpdateCount);
                    var conn = Assert.Single(clientTransport.SnapshotConnections());
                    Assert.Equal(ZLinkClientServerServerState.Ready, conn.State);
                    var payload = $"lease-period-{step / 5}";
                    var reply = await route
                        .RequestToChannel("work", new PingRequest(payload))
                        .Timeout(TimeSpan.FromSeconds(5))
                        .Async<PingReply>();
                    Assert.Equal(payload, reply.Value);
                }
            }

            Assert.True(store.LeaseRenewCount >= 20);
            Assert.Equal(1, store.DescriptorUpdateCount);

            // Verify concurrent weight publish + discovery dispose drains and disposes PublishGate cleanly.
            await serverIdentity.SetWeightAsync(200);
            serverDiscovery.SetLocalWeight("work", 200);
            await serverDiscovery.DisposeAsync();
            await serverDiscovery.DisposeAsync();
            var remaining = await backing.ListClientServersAsync("work", new ZLinkPageRequest(10));
            Assert.Empty(remaining.Items);
        }
        finally
        {
            await clientDiscovery.DisposeAsync();
            await serverDiscovery.DisposeAsync();
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    // Forces the exact race of 380dd0b3e8 deterministically: the receive thread is
    // paused before ApplySourceUnderLock runs Poller.Add(dealer, PollCompletion).
    // Without WaitRegisteredAsync, dealer.Request() throws SubmitResult.InvalidState;
    // with it, CreateRegisteredAsync waits for PollCompletion ownership and the reply
    // completes even without calling dealerPoller.WaitAsync().
    [Fact]
    public async Task RawDealer_CreateRegisteredAsync_WaitsForPollerRegistrationBeforeRequestSubmit()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(SingleDealerServerTests),
                nameof(
                    RawDealer_CreateRegisteredAsync_WaitsForPollerRegistrationBeforeRequestSubmit
                )
            )
        )
            return;

        var poller = new MeshReceiveWakeTests.ControlledReceivePoller();
        var keepAlive = ZLinkProcessExecutionPool.CreateReceiveSource(() => poller);
        try
        {
            await poller.FirstWait.Task.WaitAsync(TimeSpan.FromSeconds(5));

            await using var ctx = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
            await using var router = ctx.CreateRouterSocket();
            await using var dealer = ctx.CreateDealerSocket();
            router.SetRoutingId(RoutingId.From("rtr-reg-race"));
            using var routerMonitor = router.MonitorOpen(SocketEvent.ConnectionReady);
            router.Bind("tcp://127.0.0.1:*");
            dealer.SetRoutingId(RoutingId.From("dlr-reg-race"));
            dealer.Options.Linger = TimeSpan.Zero;
            dealer.Connect(router.Options.LastEndpoint!);

            var connected = false;
            var connectDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (DateTime.UtcNow < connectDeadline)
            {
                var evt = routerMonitor.Recv(RecvFlags.DontWait);
                if (evt is { Event: MonitorEventType.ConnectionReady })
                {
                    connected = true;
                    break;
                }
                await Task.Delay(5);
            }
            Assert.True(connected);

            var pollerTask = ZLinkBackendSocketPoller.CreateRegisteredAsync(dealer).AsTask();
            var releaseTask = Task.Run(async () =>
            {
                await Task.Delay(150);
                poller.AllowWait();
            });

            try
            {
                await using var dealerPoller = await pollerTask.WaitAsync(TimeSpan.FromSeconds(5));

                using var reqMsg = Message.From("ping"u8);
                var submission = dealer
                    .Request()
                    .Message(reqMsg)
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async();

                using var received = Received.Create();
                var recvDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
                while (!router.Recv(received, RecvFlags.DontWait) && DateTime.UtcNow < recvDeadline)
                    await Task.Delay(5);
                Assert.Single(received.Parts);
                Assert.Equal(
                    "ping",
                    System.Text.Encoding.UTF8.GetString(received.Parts[0].AsReadOnlySpan())
                );

                using var replyMsg = Message.From("pong"u8);
                received.Reply().Message(replyMsg).Submit();

                // Do not call dealerPoller.WaitAsync(): PollCompletion stays active on the
                // receive loop even before the first WaitAsync, so the reply must complete.
                var replyParts = await submission.Reply.WaitAsync(TimeSpan.FromSeconds(5));
                try
                {
                    Assert.Single(replyParts);
                    Assert.Equal(
                        "pong",
                        System.Text.Encoding.UTF8.GetString(replyParts[0].AsReadOnlySpan())
                    );
                }
                finally
                {
                    foreach (var part in replyParts)
                        part.Dispose();
                }
            }
            finally
            {
                poller.AllowWait();
                await releaseTask.WaitAsync(TimeSpan.FromSeconds(5));
            }
        }
        finally
        {
            poller.ReleaseWait();
            await keepAlive.DisposeAsync();
        }
    }

    // Verifies Core/Binding level-triggered readiness: a message already queued on
    // the native socket before ReceiveSource.Add is returned immediately on the first
    // WaitAsync without losing the event.
    [Fact]
    public async Task ReceiveSource_DeliversPreQueuedMessageOnFirstWait_LevelTriggered()
    {
        await using var ctx = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var router = ctx.CreateRouterSocket();
        await using var dealer = ctx.CreateDealerSocket();
        router.SetRoutingId(RoutingId.From("rtr-prequeued"));
        using var routerMonitor = router.MonitorOpen(SocketEvent.ConnectionReady);
        router.Bind("tcp://127.0.0.1:*");
        dealer.SetRoutingId(RoutingId.From("dlr-prequeued"));
        dealer.Options.Linger = TimeSpan.Zero;
        dealer.Connect(router.Options.LastEndpoint!);

        var connected = false;
        var connectDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (DateTime.UtcNow < connectDeadline)
        {
            var evt = routerMonitor.Recv(RecvFlags.DontWait);
            if (evt is { Event: MonitorEventType.ConnectionReady })
            {
                connected = true;
                break;
            }
            await Task.Delay(5);
        }
        Assert.True(connected);

        using (var payload = Message.From("pre-queued"u8))
            dealer.Send().Message(payload).Submit();

        // Confirm the message is already queued in Core before registering with ReceiveSource.
        using (var probe = Systems.Zlink.Zlink.CreatePoller())
        {
            probe.Add(router, PollEventFlags.PollIn, 1);
            var probeEvents = new PollEvent[1];
            var ready = probe.Wait(probeEvents, TimeSpan.FromSeconds(5));
            Assert.Equal(1, ready);
            Assert.True((probeEvents[0].Revents & PollEventFlags.PollIn) != 0);
            probe.Remove(router);
        }

        await using var source = ZLinkProcessExecutionPool.CreateReceiveSource();
        source.Add(router, PollEventFlags.PollIn | PollEventFlags.PollCompletion, 1);
        await source.WaitRegisteredAsync();

        var events = new ZLinkProcessExecutionPool.ReceiveEvent[1];
        var count = await source.WaitAsync(events, TimeSpan.FromSeconds(5));
        Assert.Equal(1, count);
        Assert.True((events[0].Revents & PollEventFlags.PollIn) != 0);

        using var received = Received.Create();
        Assert.True(router.Recv(received, RecvFlags.DontWait));
        Assert.Single(received.Parts);
        Assert.Equal(
            "pre-queued",
            System.Text.Encoding.UTF8.GetString(received.Parts[0].AsReadOnlySpan())
        );
    }

    private static async Task WaitUntilAsync(Func<bool> predicate, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (!predicate())
        {
            if (DateTime.UtcNow >= deadline)
                throw new TimeoutException("Timed out waiting for condition.");
            await Task.Delay(5);
        }
    }
}
