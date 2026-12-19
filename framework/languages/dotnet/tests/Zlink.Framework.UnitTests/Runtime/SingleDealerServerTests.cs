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
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Host;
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

    [Fact]
    public async Task ServerFencing_SetsRouterWeightZeroWhileStoreHangs_RejectsRequests_DropsOneWaySends_AndRestoresWeightOnRenew()
    {
        var time = new ManualTimeProvider();
        var backing = new ZLinkInMemoryLocationStore(time);
        var store = new HangingRenewClientServerStore(backing);
        var locationOptions = new ZLinkLocationOptions
        {
            OwnerLeaseTtl = TimeSpan.FromSeconds(10),
            OwnerLeaseFencingMargin = TimeSpan.FromSeconds(2),
            OwnerLeaseRenewInterval = TimeSpan.FromSeconds(2),
            OwnerLeaseRenewTimeout = TimeSpan.FromSeconds(2),
        };
        await using var locationRuntime = new ZLinkLocationRuntime(locationOptions, store, time);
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
                .SetWeight(220)
                .AddRequestHandler<PingHandler, PingRequest, PingReply>();
        });
        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        await locationRuntime.StartAsync(RoutingId.From("owner-server-fence"));

        try
        {
            var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
            var bundle = await state.RunStateAsync(() => state.ClientServerServerBundles["work"]);
            var router = Assert.IsAssignableFrom<IRouterSocket>(bundle.Socket);
            var identity = bundle.ClientServerServer!;

            await discovery.StartAsync(state, CancellationToken.None);
            Assert.Equal(220, router.Options.PeerWeight);

            // Hang RenewOwnerLeaseAsync indefinitely while advancing past fencing deadline.
            store.HangNextRenew();
            time.Advance(TimeSpan.FromSeconds(2));
            await store.RenewEntered.WaitAsync(TimeSpan.FromSeconds(5));
            time.Advance(TimeSpan.FromSeconds(6.5));

            var fenceDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (router.Options.PeerWeight != 0 && DateTime.UtcNow < fenceDeadline)
                await Task.Delay(10);
            Assert.Equal(0, router.Options.PeerWeight);
            Assert.True(identity.IsFenced);
            Assert.False(store.RenewReleased);

            // SetWeight while fenced updates serving weight but keeps ROUTER weight at 0.
            await identity.SetWeightAsync(330);
            Assert.Equal(0, router.Options.PeerWeight);

            // Verify an arriving request while fenced gets Rejected and an arriving one-way send
            // is dropped and recorded once without running the handler.
            await VerifyNotAcceptingRequestAndSendAsync(identity, expectedReason: "stale_target");

            // Recover owner lease and verify ROUTER weight restores to updated serving weight 330.
            store.ReleaseHang();
            Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());
            var restoreDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (router.Options.PeerWeight != 330 && DateTime.UtcNow < restoreDeadline)
                await Task.Delay(10);
            Assert.Equal(330, router.Options.PeerWeight);
            Assert.False(identity.IsFenced);
        }
        finally
        {
            store.ReleaseHang();
            await discovery.DisposeAsync();
            await locationRuntime.StopAsync();
            await runtime.StopAsync(CancellationToken.None);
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

        await using var ctx = Zlink.CreateContext();
        await using var router = ctx.CreateRouterSocket();
        await using var dealer = ctx.CreateDealerSocket();
        router.SetRoutingId(RoutingId.From("fence-router"));
        router.Bind("tcp://127.0.0.1:*");
        dealer.SetRoutingId(RoutingId.From("fence-dealer"));
        dealer.Options.Linger = TimeSpan.Zero;
        dealer.Connect(router.Options.LastEndpoint);
        await using var dealerPoller = ZLinkBackendSocketPoller.Create(dealer);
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
                ZLinkMessage.GetName(typeof(PingRequest)),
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
                16 * 1024 * 1024,
                CancellationToken.None,
                identity: identity
            );

            var replyParts = await replyTask.WaitAsync(TimeSpan.FromSeconds(5));
            try
            {
                var replyPayload = ZLinkEnvelopeCodec.DecodeChannelRecord(replyParts);
                var replyHeader = ZLinkEnvelopeCodec.DecodeHeader(
                    replyPayload,
                    captureFlow: false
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
                ZLinkMessage.GetName(typeof(OneWayNotice)),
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

            var beforeCount = logger.Entries.Count;
            await dispatcher.DispatchAsync(
                "work",
                router,
                receivedSend,
                gate,
                16 * 1024 * 1024,
                CancellationToken.None,
                identity: identity
            );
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
            var props =
                state is IEnumerable<KeyValuePair<string, object?>> pairs
                    ? pairs.ToArray()
                    : Array.Empty<KeyValuePair<string, object?>>();
            Entries.Enqueue((logLevel, formatter(state, exception), props));
        }
    }

    private sealed class HangingRenewClientServerStore(ZLinkInMemoryLocationStore inner)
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

        public void ReleaseHang() => _hangGate.TrySetResult();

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
            if (Interlocked.Exchange(ref _hangNext, 0) != 0)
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

        public override ValueTask<long> RemoveAllByOwnerAsync(
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveAllByOwnerAsync(owner, cancellationToken);
    }
}
