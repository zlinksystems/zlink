using System.Collections;
using System.Collections.Concurrent;
using System.Diagnostics;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Systems.Zlink;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed partial class ClientServerChannelRuntimeTests(
    Xunit.Abstractions.ITestOutputHelper output
)
{
    [Fact]
    public async Task ClientServer_client_stop_closes_pending_hello_wrapper()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                GetType(),
                nameof(ClientServer_client_stop_closes_pending_hello_wrapper)
            )
        )
            return;
        using var probe = new MessageFinalizerProbe();
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = CreateClientServerRouter(context);
        router.Bind("tcp://127.0.0.1:0");
        await using var client = CreateClient(router.Options.LastEndpoint);
        var runtime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        Received? hello = null;
        try
        {
            // Withhold the reply so stop cancels admission while it owns its Hello.
            // No client receive has rented a pool wrapper. Keep the fixture's
            // received wrapper and router alive through the final collection.
            var count = await probe.CountAsync(async () =>
            {
                await runtime.StartAsync(CancellationToken.None);
                hello = await ReceiveClientServerHelloAsync(router, TimeSpan.FromSeconds(5));
                Assert.NotNull(hello.ReplyToken);
                Assert.Equal(0, runtime.GetClientServerClientRuntime("work").ReadyCount);
                await runtime.StopAsync(CancellationToken.None);
            });
            GC.KeepAlive(hello);
            output.WriteLine($"client stop pending hello finalizers={count}");
            Assert.Equal(0, count);
        }
        finally
        {
            try
            {
                await runtime.StopAsync(CancellationToken.None);
            }
            finally
            {
                hello?.Dispose();
            }
        }
    }

    [Fact]
    public async Task ClientServer_hello_and_admission_reply_close_wrappers()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                GetType(),
                nameof(ClientServer_hello_and_admission_reply_close_wrappers)
            )
        )
            return;
        using var probe = new MessageFinalizerProbe();
        await using var server = CreateServer(0);
        var runtime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        var clients = new List<ServiceProvider>();
        try
        {
            var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
            var endpoint = (
                await GetServerBundle(state, "work").ClientServerServer!.ReadAsync()
            ).AdvertisedEndpoint;
            var count = await probe.CountAsync(async () =>
            {
                for (var index = 0; index < 8; index++)
                {
                    var client = CreateClient(endpoint);
                    clients.Add(client);
                    var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
                    await clientRuntime.StartAsync(CancellationToken.None);
                    var transport = clientRuntime.GetClientServerClientRuntime("work");
                    await WaitUntilAsync(
                        transport,
                        () => transport.ReadyCount == 1,
                        TimeSpan.FromSeconds(10)
                    );
                    Assert.Equal(1, transport.ReadyCount);
                }
            });
            output.WriteLine($"hello and admission reply finalizers={count}");
            Assert.Equal(0, count);
        }
        finally
        {
            foreach (var client in clients)
            {
                try
                {
                    await client
                        .GetRequiredService<ZLinkFrameworkRuntime>()
                        .StopAsync(CancellationToken.None);
                }
                finally
                {
                    await client.DisposeAsync();
                }
            }
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false, false, false)]
    [InlineData(false, false, true)]
    [InlineData(false, true, false)]
    [InlineData(false, true, true)]
    [InlineData(true, false, false)]
    [InlineData(true, false, true)]
    [InlineData(true, true, false)]
    [InlineData(true, true, true)]
    public async Task Server_Same_Channel_Second_Completes_While_First_Awaits(
        bool automatic,
        bool firstRequest,
        bool secondRequest
    )
    {
        var probe = new ChannelTurnProbe();
        var store = new ZLinkInMemoryProviderLocationStore();
        var services = new ServiceCollection();
        services.AddSingleton(probe);
        services.AddScoped<ChannelTurnScope>();
        services.AddZLinkFramework(options =>
        {
            if (automatic)
                options.AddLocationStore(store);
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .AddSendHandler<ChannelTurnHandler, ChannelTurnMessage>()
                .AddRequestHandler<ChannelTurnHandler, ChannelTurnMessage, EchoReply>();
        });
        await using var server = services.BuildServiceProvider();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        var serverLocations = automatic ? server.GetRequiredService<ZLinkLocationRuntime>() : null;
        if (serverLocations is not null)
            await serverLocations.StartAsync(RoutingId.From("turn-server"));
        await serverRuntime.StartAsync(CancellationToken.None);
        var serverState = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
        var endpoint = (
            await GetServerBundle(serverState, "work").ClientServerServer!.ReadAsync()
        ).AdvertisedEndpoint;
        await using var client = automatic ? CreateAutomaticClient(store) : CreateClient(endpoint);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        var clientLocations = automatic ? client.GetRequiredService<ZLinkLocationRuntime>() : null;
        var serverDiscovery = automatic
            ? server.GetRequiredService<ZLinkLocationAutoConnectHost>()
            : null;
        var clientDiscovery = automatic
            ? client.GetRequiredService<ZLinkLocationAutoConnectHost>()
            : null;
        if (clientLocations is not null)
            await clientLocations.StartAsync(RoutingId.From("turn-client"));
        await clientRuntime.StartAsync(CancellationToken.None);
        Task<EchoReply>? firstReply = null;
        try
        {
            if (serverDiscovery is not null)
                await serverDiscovery.StartAsync(serverState);
            if (clientDiscovery is not null)
                await clientDiscovery.StartAsync(
                    await clientRuntime.EnsureStartedStateAsync(CancellationToken.None)
                );
            var route = client.GetRequiredService<IZLinkRouteClient>();
            if (firstRequest)
                firstReply = route
                    .RequestToChannel("work", new ChannelTurnMessage("first"))
                    .Async<EchoReply>()
                    .AsTask();
            else
                await route.SendToChannel("work", new ChannelTurnMessage("first")).Async();
            await probe.FirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Task<EchoReply>? secondReply = null;
            if (secondRequest)
                secondReply = route
                    .RequestToChannel("work", new ChannelTurnMessage("second"))
                    .Async<EchoReply>()
                    .AsTask();
            else
                await route.SendToChannel("work", new ChannelTurnMessage("second")).Async();
            await probe.SecondCompleted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            if (secondReply is not null)
                Assert.Equal(
                    "second",
                    (await secondReply.WaitAsync(TimeSpan.FromSeconds(5))).Value
                );
            Assert.Equal(new[] { "first", "second" }, probe.Starts.ToArray());
            Assert.Equal(new[] { "second" }, probe.Completions.ToArray());
            Assert.DoesNotContain("first", probe.DisposedScopes);
            Assert.False(probe.FirstCompleted.Task.IsCompleted);
            if (firstReply is not null)
                Assert.False(firstReply.IsCompleted);
            probe.Release.TrySetResult();
            await probe.FirstCompleted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            if (firstReply is not null)
                Assert.Equal("first", (await firstReply.WaitAsync(TimeSpan.FromSeconds(5))).Value);
            Assert.Equal(new[] { "second", "first" }, probe.Completions.ToArray());
        }
        finally
        {
            probe.Release.TrySetResult();
            if (clientDiscovery is not null)
                await clientDiscovery.StopAsync();
            if (serverDiscovery is not null)
                await serverDiscovery.StopAsync();
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
            if (clientLocations is not null)
                await clientLocations.StopAsync();
            if (serverLocations is not null)
                await serverLocations.StopAsync();
        }
        Assert.Equal(new[] { "first", "second" }, probe.DisposedScopes.Order().ToArray());
    }

    private sealed record ChannelTurnMessage(string Value);

    private sealed class ChannelTurnProbe
    {
        internal ConcurrentQueue<string> Starts { get; } = new();
        internal ConcurrentQueue<string> Completions { get; } = new();
        internal ConcurrentQueue<string> DisposedScopes { get; } = new();
        internal TaskCompletionSource FirstStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource FirstCompleted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource SecondCompleted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class ChannelTurnScope(ChannelTurnProbe probe) : IDisposable
    {
        internal string Value { get; set; } = "unset";
        internal bool Disposed { get; private set; }

        public void Dispose()
        {
            Assert.False(Disposed);
            Disposed = true;
            probe.DisposedScopes.Enqueue(Value);
        }
    }

    private sealed class ChannelTurnHandler(ChannelTurnProbe probe, ChannelTurnScope scope)
        : IZLinkSendHandler<ChannelTurnMessage>,
            IZLinkRequestHandler<ChannelTurnMessage, EchoReply>
    {
        public ValueTask HandleAsync(
            ChannelTurnMessage message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => HandleTurnAsync(message);

        async ValueTask<EchoReply> IZLinkRequestHandler<ChannelTurnMessage, EchoReply>.HandleAsync(
            ChannelTurnMessage message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            await HandleTurnAsync(message);
            return new EchoReply(message.Value);
        }

        private async ValueTask HandleTurnAsync(ChannelTurnMessage message)
        {
            scope.Value = message.Value;
            probe.Starts.Enqueue(message.Value);
            Assert.False(scope.Disposed);
            if (message.Value == "first")
            {
                probe.FirstStarted.TrySetResult();
                await probe.Release.Task;
            }
            Assert.False(scope.Disposed);
            probe.Completions.Enqueue(message.Value);
            if (message.Value == "second")
                probe.SecondCompleted.TrySetResult();
            else
                probe.FirstCompleted.TrySetResult();
        }
    }

    private const string AdmissionTestServerHost = "127.0.0.1";

    [Fact]
    public Task Unawaited_ClientServer_Update_Failure_Is_Reported_Once_Without_Unobserved_Task() =>
        AssertNoUnobservedSubmitFailuresAsync(SubmitUpdateToMissingClientAsync);

    [Fact]
    public Task ClientServer_Requests_Then_Immediate_Client_Stop_Leave_No_Unobserved_Submit_Failures() =>
        AssertNoUnobservedSubmitFailuresAsync(RequestAndStopClientsAsync);

    private static async Task AssertNoUnobservedSubmitFailuresAsync(Func<Task> run)
    {
        var unobserved = new ConcurrentQueue<Exception>();
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs args)
        {
            foreach (var error in args.Exception.Flatten().InnerExceptions)
                if (error is ZlinkSubmitException)
                    unobserved.Enqueue(error);
        }

        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            await run();
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Assert.Empty(unobserved);
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }
    }

    [System.Runtime.CompilerServices.MethodImpl(
        System.Runtime.CompilerServices.MethodImplOptions.NoInlining
    )]
    private static async Task RequestAndStopClientsAsync()
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        await using var server = CreateAutomaticServer(store, string.Empty);
        var serverHost = server
            .GetServices<IHostedService>()
            .OfType<ZLinkFrameworkHostedService>()
            .Single();
        await serverHost.StartAsync(CancellationToken.None);
        try
        {
            for (var cycle = 0; cycle < 5; cycle++)
                await Task.WhenAll(
                    Enumerable
                        .Range(0, 10)
                        .Select(async _ =>
                        {
                            await using var client = CreateAutomaticClient(store);
                            var clientHost = client
                                .GetServices<IHostedService>()
                                .OfType<ZLinkFrameworkHostedService>()
                                .Single();
                            await clientHost.StartAsync(CancellationToken.None);
                            try
                            {
                                var reply = await client
                                    .GetRequiredService<IZLinkRouteClient>()
                                    .RequestToChannel("work", new EchoRequest("ok"))
                                    .Async<EchoReply>();
                                Assert.Equal("ok", reply.Value);
                            }
                            finally
                            {
                                await clientHost.StopAsync(CancellationToken.None);
                            }
                        })
                );
        }
        finally
        {
            await serverHost.StopAsync(CancellationToken.None);
        }
    }

    [System.Runtime.CompilerServices.MethodImpl(
        System.Runtime.CompilerServices.MethodImplOptions.NoInlining
    )]
    private static async Task SubmitUpdateToMissingClientAsync()
    {
        await using var server = CreateServer(0);
        var runtime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        using var errorSink = new ZLinkRuntimeErrorSink();
        var failures = new ConcurrentQueue<Exception>();
        var reported = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        errorSink.UnhandledCallbackException += error =>
        {
            failures.Enqueue(error);
            reported.TrySetResult();
        };
        try
        {
            var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
            var bundle = GetServerBundle(state, "work");
            var identity = new ZLinkClientServerServerIdentity(
                "work",
                RoutingId.From("test-server"),
                1,
                "plaintext",
                100,
                1024,
                "tcp://127.0.0.1:1",
                TimeProvider.System,
                errorSink
            );
            await identity.AttachRouterAsync((IRouterSocket)bundle.Socket);
            // Preserve an admitted peer after its physical route has gone away.
            // A mandatory send fails synchronously before returning SendSubmission.
            await identity.AdmitPeerAsync(RoutingId.From("departed-client"), 1024, 1);
            await identity.SetWeightAsync(50);
            await reported.Task;
            Assert.IsType<ZlinkSubmitException>(Assert.Single(failures));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task CurrentSpotChannelPublicRequest_AdmitsBeforeReply()
    {
        await using var server = CreateBlockingServer(0);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        var state = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
        var endpoint = (
            await GetServerBundle(state, "work").ClientServerServer!.ReadAsync()
        ).AdvertisedEndpoint;
        await using var client = CreateClient(endpoint);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        var probe = server.GetRequiredService<BlockingRequestProbe>();
        try
        {
            var activation = new MetadataTestSpotActivation(clientRuntime.Flow);
            var spot = new ZLinkSpotOutboundEndpoint(activation, outbound: null!, clientRuntime);
            activation.OutboundEndpoint = spot;
            var request = spot.RequestToChannel("work", new BlockingRequest("admitted"))
                .Async<EchoReply>();
            await request.Admitted.AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(request.Reply.IsCompleted);
            probe.Release.SetResult();
            Assert.Equal("admitted", (await request).Value);
        }
        finally
        {
            probe.Release.TrySetResult();
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ClientServerPublicSendAndRequestPreserveMetadataSnapshot()
    {
        await using var server = CreateServer(0);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        var state = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
        var endpoint = (
            await GetServerBundle(state, "work").ClientServerServer!.ReadAsync()
        ).AdvertisedEndpoint;
        await using var client = CreateClient(endpoint);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var route = client.GetRequiredService<IZLinkRouteClient>();
            await route
                .SendToChannel("work", new EchoSend("send"))
                .Metadata("tenant-id", "tenant-42")
                .Async();
            var snapshot = await server
                .GetRequiredService<EchoProbe>()
                .MetadataReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal("tenant-42", snapshot.Find("tenant-id"));
            Assert.Null(await server.GetRequiredService<EchoProbe>().SendCorrelation.Task);
            var activation = new MetadataTestSpotActivation(clientRuntime.Flow);
            var spot = new ZLinkSpotOutboundEndpoint(activation, outbound: null!, clientRuntime);
            activation.OutboundEndpoint = spot;
            var spotReply = await spot.RequestToChannel("work", new EchoRequest("spot"))
                .Metadata("tenant-id", "tenant-42")
                .Async<EchoReply>();
            Assert.Equal("tenant-42:spot", spotReply.Value);
            await spot.SendToChannel("work", new EchoSend("spot-send"))
                .Metadata("tenant-id", "tenant-42")
                .Async();
            var reply = await route
                .RequestToChannel("work", new EchoRequest("request"))
                .Metadata("tenant-id", "tenant-42")
                .Async<EchoReply>();
            Assert.Equal("tenant-42:request", reply.Value);
            var unannotated = await route
                .RequestToChannel("work", new EchoRequest("request"))
                .Async<EchoReply>();
            Assert.Equal("request", unannotated.Value);
            Assert.Equal("tenant-42", snapshot.Find("tenant-id"));
            var probe = server.GetRequiredService<EchoProbe>();
            var acceptedRequests = probe.Requests;
            using var fixture = System.Text.Json.JsonDocument.Parse(
                File.ReadAllText(
                    Path.Combine(
                        Zlink.Framework.Tests.Common.FrameworkTestEnvironment.GetRepoRoot(),
                        "framework/runtime/protocol/fixtures/client-server-metadata.json"
                    )
                )
            );
            foreach (var scenario in fixture.RootElement.GetProperty("cases").EnumerateArray())
            {
                if (scenario.GetProperty("valid").GetBoolean())
                    continue;
                var scenarioName = scenario.GetProperty("name").GetString();
                if (scenarioName is not ("empty-key" or "nul-key" or "nul-value"))
                    continue;
                var protoHeader =
                    new global::Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelHeader
                    {
                        Kind = global::Zlink
                            .Framework
                            .Runtime
                            .Protocol
                            .ChannelHeaderV1
                            .ChannelKind
                            .Request,
                        ChannelName = "work",
                        MessageName = "EchoRequest",
                        ContentType = "application/json",
                        CorrelationId = "invalid-metadata",
                    };
                foreach (var entry in scenario.GetProperty("metadata").EnumerateObject())
                    protoHeader.Metadata.Add(
                        new global::Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.MetadataEntry
                        {
                            Key = entry.Name,
                            Value = entry.Value.GetString()!,
                        }
                    );
                var invalidParts = ZLinkMessageParts.Create(
                    Message.From(protoHeader.ToByteArray()),
                    Message.From(System.Text.Encoding.UTF8.GetBytes("{\"value\":\"invalid\"}"))
                );
                var rejected = await clientRuntime
                    .GetClientServerClientRuntime("work")
                    .RequestAsync(invalidParts, TimeSpan.FromSeconds(2), CancellationToken.None);
                try
                {
                    var errorHeader = ZLinkEnvelopeCodec.DecodeHeader(
                        ZLinkEnvelopeCodec.DecodeChannelRecord(rejected)
                    );
                    var error = Assert.IsType<ZLinkFrameworkException>(
                        ZLinkEnvelopeErrorMapper.CreateException(errorHeader, "metadata rejected")
                    );
                    Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, error.Kind);
                    Assert.False(errorHeader.Metadata?.ContainsKey("k") ?? false);
                }
                finally
                {
                    ZLinkMessageParts.DisposeAll(rejected);
                }
            }
            Assert.Equal(acceptedRequests, probe.Requests);
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task UnknownRouteChannelLookupDisposesSendPartsBeforeThrowing()
    {
        await using var client = CreateClient("tcp://127.0.0.1:0");
        var runtime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        var parts = new SingleAccessMessageParts();
        try
        {
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.SendToChannelAsync(
                    "missing-route-channel",
                    parts,
                    CancellationToken.None
                )
            );

            Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
            parts.AssertDisposedOnce();
        }
        finally
        {
            parts.DisposeRemaining();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ServerOnlyClientServerChannelRejectsSendAndRequestAsNotConfigured()
    {
        await using var server = CreateServer(0);
        var runtime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var client = server.GetRequiredService<IZLinkRouteClient>();
            var sendError = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                client.SendToChannel("work", new EchoSend("send")).Async().AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.NotConfigured, sendError.Kind);

            var requestError = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                client
                    .RequestToChannel("work", new EchoRequest("request"))
                    .Timeout(TimeSpan.FromMilliseconds(50))
                    .Async<EchoReply>()
                    .AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.NotConfigured, requestError.Kind);
            Assert.False(server.GetRequiredService<EchoProbe>().Received.Task.IsCompleted);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(5)]
    [InlineData(-5)]
    public async Task ReadinessWaitUsesMonotonicRequestDeadline(int wallJumpSeconds)
    {
        var time = new ReadinessTimeProvider();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            null!,
            null!,
            null!,
            CancellationToken.None,
            new ZLinkRuntimeErrorSink(),
            new ZLinkRuntimeTaskRunner(new ZLinkRuntimeErrorSink(), CancellationToken.None),
            timeProvider: time
        );

        var request = client
            .RequestAsync([], TimeSpan.FromSeconds(1), CancellationToken.None)
            .AsTask();
        time.AdvanceWall(TimeSpan.FromSeconds(wallJumpSeconds));
        Assert.False(request.IsCompleted);
        time.AdvanceMonotonic(TimeSpan.FromSeconds(1) - TimeSpan.FromTicks(1));
        Assert.False(request.IsCompleted);
        time.AdvanceMonotonic(TimeSpan.FromTicks(1));
        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            request.WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
        Assert.Equal(0, time.WallReads);
    }

    [Fact]
    public async Task RequestWithoutTopologyChangeDoesNotSignalStateChanged()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var time = new ReadinessTimeProvider();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            null!,
            null!,
            null!,
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
            timeProvider: time
        );
        var changes = 0;
        client.StateChanged += () => Interlocked.Increment(ref changes);

        using var cancellation = new CancellationTokenSource();
        var request = client.RequestAsync([], TimeSpan.FromSeconds(1), cancellation.Token).AsTask();
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => request);

        Assert.Equal(0, Volatile.Read(ref changes));
    }

    [Fact]
    public async Task ProducerWaitingOnItsOwnCompletionDoesNotReclaimTheReply()
    {
        await using var lane = new ZLinkStateLane();
        await using var index = new ZLinkRequestDeadlineIndex(lane);
        var entered = new TaskCompletionSource<ZLinkRequestDeadlineIndex.Entry>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var part = Message.From("source");
        using var reply = Message.From("reply");
        var pending = index.RunAsync(
            TimeSpan.FromSeconds(5),
            CancellationToken.None,
            (entry, completion) =>
            {
                entered.SetResult(entry);
                return completion;
            },
            sourceParts: [part]
        );

        var entry = await entered.Task;
        entry.Complete([reply]);
        Assert.Same(reply, Assert.Single(await pending));
        Assert.True(
            SpinWait.SpinUntil(
                () => MessageTestAssertions.IsDisposed(part),
                TimeSpan.FromSeconds(5)
            )
        );
        Assert.False(MessageTestAssertions.IsDisposed(reply));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReplyAndDeadlinePreserveTheFirstTerminalResult(bool replyWins)
    {
        var time = new ReadinessTimeProvider();
        await using var lane = new ZLinkStateLane();
        await using var index = new ZLinkRequestDeadlineIndex(lane, time);
        var request = await index.RegisterAsync(TimeSpan.FromMilliseconds(10));
        using var reply = Message.From("reply");

        if (replyWins)
            request.Entry.Complete([reply]);
        time.AdvanceMonotonic(TimeSpan.FromMilliseconds(10));
        await lane.RunAsync(static () => { });
        if (replyWins)
        {
            Assert.Same(reply, Assert.Single(await request.Completion));
            Assert.False(MessageTestAssertions.IsDisposed(reply));
        }
        else
        {
            var error = await Assert.ThrowsAsync<ZlinkRequestException>(() => request.Completion);
            Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, error.Result);
            request.Entry.Complete([reply]);
            Assert.True(MessageTestAssertions.IsDisposed(reply));
            Assert.Same(
                error,
                await Assert.ThrowsAsync<ZlinkRequestException>(() => request.Completion)
            );
        }

        Assert.Equal(0, index.PendingCount);
        Assert.Equal(1, time.Visits);
    }

    [Fact]
    public async Task ConcurrentReplyAndDeadlineKeepExactlyOneTerminalResult()
    {
        var time = new ReadinessTimeProvider();
        await using var lane = new ZLinkStateLane();
        await using var index = new ZLinkRequestDeadlineIndex(lane, time);
        var timeout = TimeSpan.FromMilliseconds(10);

        for (var iteration = 0; iteration < 128; iteration++)
        {
            var request = await index.RegisterAsync(timeout);
            using var reply = Message.From("reply");
            var start = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var finishReply = Task.Run(async () =>
            {
                await start.Task;
                request.Entry.Complete([reply]);
            });
            var expire = Task.Run(async () =>
            {
                await start.Task;
                time.AdvanceMonotonic(timeout);
                await lane.RunAsync(static () => { });
            });
            start.SetResult();
            await Task.WhenAll(finishReply, expire);

            await Task.WhenAny(request.Completion).WaitAsync(TimeSpan.FromSeconds(5));
            if (request.Completion.IsFaulted)
            {
                var error = await Assert.ThrowsAsync<ZlinkRequestException>(() =>
                    request.Completion
                );
                Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, error.Result);
                Assert.True(MessageTestAssertions.IsDisposed(reply));
            }
            else
            {
                Assert.Same(reply, Assert.Single(await request.Completion));
                Assert.False(MessageTestAssertions.IsDisposed(reply));
            }
            Assert.Equal(0, index.PendingCount);
        }
    }

    [Fact]
    public async Task ThousandReadinessRequestsUseOneOwnerTimerAndDeadline()
    {
        var time = new ReadinessTimeProvider();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            null!,
            null!,
            null!,
            CancellationToken.None,
            new ZLinkRuntimeErrorSink(),
            new ZLinkRuntimeTaskRunner(new ZLinkRuntimeErrorSink(), CancellationToken.None),
            timeProvider: time
        );
        var calls = Enumerable
            .Range(0, 1000)
            .Select(_ =>
                client.RequestAsync([], TimeSpan.FromSeconds(1), CancellationToken.None).AsTask()
            )
            .ToArray();
        Assert.Equal(1000, client._requestDeadlines.PendingCount);
        Assert.Equal(1, time.TimerCreations);
        time.AdvanceMonotonic(TimeSpan.FromSeconds(1));
        foreach (var call in calls)
        {
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                call.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
        }
        Assert.Equal(0, client._requestDeadlines.PendingCount);
        Assert.Equal(1, time.TimerCreations);
    }

    [Fact]
    public async Task DeadlineRegistrationAndDisposalYieldToABusyOwnerLane()
    {
        var time = new ReadinessTimeProvider();
        await using var lane = new Zlink.Framework.Runtime.Execution.ZLinkStateLane();
        await using var index = new Zlink.Framework.Runtime.Messaging.ZLinkRequestDeadlineIndex(
            lane,
            time
        );
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var occupied = lane.RunAsync(async () =>
        {
            entered.SetResult();
            await release.Task;
        });
        await entered.Task;
        // F2-a: neither registration nor disposal may synchronously wait for this owner.
        var registering = index.RegisterAsync(TimeSpan.FromMilliseconds(10));
        Assert.False(registering.IsCompleted);
        time.AdvanceMonotonic(TimeSpan.FromMilliseconds(10));
        release.SetResult();
        await occupied;
        var request = await registering;
        time.AdvanceMonotonic(TimeSpan.Zero);
        await lane.RunAsync(static () => { });
        var error = await Assert.ThrowsAsync<ZlinkRequestException>(() => request.Completion);
        Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, error.Result);
        Assert.Equal(0, index.PendingCount);
        entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        occupied = lane.RunAsync(async () =>
        {
            entered.SetResult();
            await release.Task;
        });
        await entered.Task;
        var closing = index.DisposeAsync();
        Assert.False(closing.IsCompleted);
        release.SetResult();
        await occupied;
        await closing;
    }

    [Fact]
    public async Task RequestSourcePartsAreReleasedWhenRegistrationIsRejected()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var client = new ZLinkClientServerClientRuntime(
            "work",
            null!,
            null!,
            null!,
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );
        await client.DisposeAsync();
        var part = Message.From("rejected-registration");
        await Assert.ThrowsAsync<ObjectDisposedException>(() =>
            client.RequestAsync([part], TimeSpan.FromSeconds(1), CancellationToken.None).AsTask()
        );
        Assert.True(MessageTestAssertions.IsDisposed(part));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RequestSourcePartsAreReleasedWhenCancellationPreventsProduction(
        bool cancelDuringCall
    )
    {
        using var errors = new ZLinkRuntimeErrorSink();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            null!,
            null!,
            null!,
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );
        using var cancellation = new CancellationTokenSource();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ownerTurn = client._lane.RunAsync(async () => await release.Task);
        if (!cancelDuringCall)
            cancellation.Cancel();
        var part = Message.From("canceled-production");
        var request = client
            .RequestAsync([part], TimeSpan.FromSeconds(1), cancellation.Token)
            .AsTask();
        if (cancelDuringCall)
            cancellation.Cancel();
        release.SetResult();
        await ownerTurn;
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => request);
        Assert.True(
            SpinWait.SpinUntil(
                () => MessageTestAssertions.IsDisposed(part),
                TimeSpan.FromSeconds(5)
            )
        );
        Assert.Equal(0, client._requestDeadlines.PendingCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RequestSourcePartsRemainOwnedUntilProductionEnds(bool cancelWhileProducing)
    {
        await using var lane = new Zlink.Framework.Runtime.Execution.ZLinkStateLane();
        await using var index = new Zlink.Framework.Runtime.Messaging.ZLinkRequestDeadlineIndex(
            lane
        );
        using var cancellation = new CancellationTokenSource();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var nativeReply = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var part = Message.From("source-owned-until-native-finishes");
        var pending = index.RunAsync(
            TimeSpan.FromSeconds(5),
            cancellation.Token,
            (_, _) =>
            {
                entered.SetResult();
                return nativeReply.Task;
            },
            sourceParts: [part]
        );
        await entered.Task;
        if (cancelWhileProducing)
        {
            cancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending);
            Assert.True(part.Size > 0);
        }
        var reply = Message.From("native-reply");
        nativeReply.SetResult([reply]);
        if (!cancelWhileProducing)
        {
            var received = await pending;
            Assert.Same(reply, Assert.Single(received));
            reply.Dispose();
        }
        Assert.True(
            SpinWait.SpinUntil(
                () => MessageTestAssertions.IsDisposed(part),
                TimeSpan.FromSeconds(5)
            )
        );
        Assert.True(MessageTestAssertions.IsDisposed(reply));
        Assert.Equal(0, index.PendingCount);
    }

    [Fact]
    public async Task RequestSourcePartsAreReleasedAfterProducerWaitIsCanceled()
    {
        await using var lane = new Zlink.Framework.Runtime.Execution.ZLinkStateLane();
        await using var index = new Zlink.Framework.Runtime.Messaging.ZLinkRequestDeadlineIndex(
            lane
        );
        using var cancellation = new CancellationTokenSource();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var part = Message.From("readiness-wait");
        var pending = index.RunAsync(
            TimeSpan.FromSeconds(5),
            cancellation.Token,
            (_, completion) =>
            {
                entered.SetResult();
                return completion;
            },
            sourceParts: [part]
        );
        await entered.Task;
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending);
        Assert.True(
            SpinWait.SpinUntil(
                () => MessageTestAssertions.IsDisposed(part),
                TimeSpan.FromSeconds(5)
            )
        );
        Assert.Equal(0, index.PendingCount);
    }

    [Fact]
    public async Task RequestSourcePartsAreReleasedAfterDeadlineWaitingForRegistration()
    {
        var time = new ReadinessTimeProvider();
        await using var lane = new Zlink.Framework.Runtime.Execution.ZLinkStateLane();
        await using var index = new Zlink.Framework.Runtime.Messaging.ZLinkRequestDeadlineIndex(
            lane,
            time
        );
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var occupied = lane.RunAsync(async () =>
        {
            entered.SetResult();
            await release.Task;
        });
        await entered.Task;
        var producing = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var remaining = TimeSpan.MaxValue;
        var part = Message.From("deadline-during-registration");
        var pending = index.RunAsync(
            TimeSpan.FromMilliseconds(10),
            CancellationToken.None,
            (entry, completion) =>
            {
                remaining = entry.Remaining;
                producing.SetResult();
                return completion;
            },
            sourceParts: [part]
        );
        Assert.False(pending.IsCompleted);
        time.AdvanceMonotonic(TimeSpan.FromMilliseconds(10));
        release.SetResult();
        await occupied;
        await producing.Task;
        Assert.True(remaining <= TimeSpan.Zero);
        time.AdvanceMonotonic(TimeSpan.Zero);
        var error = await Assert.ThrowsAsync<ZlinkRequestException>(() => pending);
        Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, error.Result);
        Assert.True(
            SpinWait.SpinUntil(
                () => MessageTestAssertions.IsDisposed(part),
                TimeSpan.FromSeconds(5)
            )
        );
        Assert.Equal(0, index.PendingCount);
    }

    [Fact]
    public async Task RequestSourcePartsAreReleasedWhenDeadlineCreationFails()
    {
        var time = new ReadinessTimeProvider();
        await using var lane = new ZLinkStateLane();
        await using var index = new ZLinkRequestDeadlineIndex(lane, time);
        var failure = new InvalidOperationException("request-entry-clock-failure");
        time.TimestampFailure = failure;
        var part = Message.From("entry-construction-failure");
        Assert.Same(
            failure,
            Assert.Throws<InvalidOperationException>(() =>
            {
                _ = index.RunAsync(
                    TimeSpan.FromSeconds(1),
                    CancellationToken.None,
                    static (_, _) => Task.FromResult<IReadOnlyList<Message>>([]),
                    sourceParts: [part]
                );
            })
        );
        Assert.True(MessageTestAssertions.IsDisposed(part));
        Assert.Equal(0, index.PendingCount);
        time.TimestampFailure = null;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RequestRegistrationRollsBackWhenTimerChangeFails(bool anotherRequestIsPending)
    {
        var time = new ReadinessTimeProvider();
        await using var lane = new ZLinkStateLane();
        await using var index = new ZLinkRequestDeadlineIndex(lane, time);
        var existing = anotherRequestIsPending
            ? await index.RegisterAsync(TimeSpan.FromSeconds(1))
            : default;
        var failure = new InvalidOperationException("request-registration-timer-failure");
        time.ChangeFailure = failure;
        var produced = 0;
        var part = Message.From("registration-rollback");
        var pending = index.RunAsync(
            TimeSpan.FromMilliseconds(10),
            CancellationToken.None,
            (_, _) =>
            {
                produced++;
                return Task.FromResult<IReadOnlyList<Message>>([]);
            },
            sourceParts: [part]
        );
        Assert.Same(failure, await Assert.ThrowsAsync<InvalidOperationException>(() => pending));
        Assert.Equal(anotherRequestIsPending ? 1 : 0, index.PendingCount);
        Assert.Equal(0, produced);
        Assert.True(MessageTestAssertions.IsDisposed(part));
        time.ChangeFailure = null;
        if (!anotherRequestIsPending)
            existing = await index.RegisterAsync(TimeSpan.FromMilliseconds(10));
        // A failed earlier registration neither replaces the old timer nor suppresses the next one.
        time.AdvanceMonotonic(
            anotherRequestIsPending ? TimeSpan.FromSeconds(1) : TimeSpan.FromMilliseconds(10)
        );
        await lane.RunAsync(static () => { });
        var timedOut = await Assert.ThrowsAsync<ZlinkRequestException>(() => existing.Completion);
        Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, timedOut.Result);
        Assert.Equal(0, index.PendingCount);
        time.AdvanceMonotonic(TimeSpan.FromSeconds(1));
        await lane.RunAsync(static () => { });
        await index.DisposeAsync();
        Assert.Same(failure, pending.Exception!.InnerException);
        Assert.Equal(0, index.PendingCount);
    }

    [Fact]
    public async Task RequestSourcePartsAreReleasedWhenOwnerTimestampFailsAfterEntryCreation()
    {
        var time = new ReadinessTimeProvider();
        await using var lane = new ZLinkStateLane();
        await using var index = new ZLinkRequestDeadlineIndex(lane, time);
        var failure = new InvalidOperationException("owner-registration-clock-failure");
        time.TimestampFailure = failure;
        time.SuccessfulTimestampReadsBeforeFailure = 1;
        var part = Message.From("owner-clock-failure");
        var pending = index.RunAsync(
            TimeSpan.FromSeconds(1),
            CancellationToken.None,
            static (_, _) => Task.FromResult<IReadOnlyList<Message>>([]),
            sourceParts: [part]
        );
        Assert.Same(failure, await Assert.ThrowsAsync<InvalidOperationException>(() => pending));
        Assert.True(MessageTestAssertions.IsDisposed(part));
        Assert.Equal(0, index.PendingCount);
        time.TimestampFailure = null;
        await index.DisposeAsync();
        Assert.Equal(0, index.PendingCount);
    }

    [Fact]
    public async Task DeadlineTimerFailureUsesTheRuntimeFailureReporter()
    {
        var time = new ReadinessTimeProvider();
        await using var lane = new Zlink.Framework.Runtime.Execution.ZLinkStateLane();
        using var errors = new ZLinkRuntimeErrorSink();
        var reported = new TaskCompletionSource<Exception>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        errors.UnhandledCallbackException += error => reported.TrySetResult(error);
        await using var index = new Zlink.Framework.Runtime.Messaging.ZLinkRequestDeadlineIndex(
            lane,
            time,
            errors
        );
        var request = await index.RegisterAsync(TimeSpan.FromMilliseconds(10));
        var failure = new InvalidOperationException("deadline-visit-clock-failure");
        time.TimestampFailure = failure;
        time.AdvanceMonotonic(TimeSpan.FromMilliseconds(10));
        Assert.Same(failure, await reported.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        request.Entry.Complete([]);
        await request.Completion;
    }

    [Fact]
    public async Task CompletedRequestKeepsReservedVisitUntilEmptyVisit()
    {
        var time = new ReadinessTimeProvider();
        await using var lane = new Zlink.Framework.Runtime.Execution.ZLinkStateLane();
        await using var index = new Zlink.Framework.Runtime.Messaging.ZLinkRequestDeadlineIndex(
            lane,
            time
        );
        var request = await index.RegisterAsync(TimeSpan.FromMilliseconds(10));
        request.Entry.Complete([]);
        await request.Completion;
        var next = await index.RegisterAsync(TimeSpan.FromSeconds(1));
        // Spec 01 §10.1 (PR #2889): retain reservations until a visit; stop after an empty visit.
        Assert.Equal(1, time.Schedules);
        next.Entry.Complete([]);
        await next.Completion;
        time.AdvanceMonotonic(TimeSpan.FromMilliseconds(10));
        await lane.RunAsync(static () => { });
        Assert.Equal(1, time.Visits);
        Assert.Equal(1, time.Schedules);
        time.AdvanceMonotonic(TimeSpan.FromSeconds(1));
        await lane.RunAsync(static () => { });
        Assert.Equal(1, time.Visits);
    }

    [Fact]
    public async Task SerialRequestsRetainReservedVisitAndStopAfterOneEmptyVisit()
    {
        var time = new ReadinessTimeProvider();
        await using var lane = new Zlink.Framework.Runtime.Execution.ZLinkStateLane();
        await using var index = new Zlink.Framework.Runtime.Messaging.ZLinkRequestDeadlineIndex(
            lane,
            time
        );
        // Spec 01 §10.1 (PR #2889): retain reservations until a visit; stop after an empty visit.
        for (var i = 0; i < 1000; i++)
        {
            var request = await index.RegisterAsync(TimeSpan.FromMilliseconds(1000));
            request.Entry.Complete([]);
            await request.Completion;
            time.AdvanceMonotonic(TimeSpan.FromMilliseconds(1));
            await lane.RunAsync(static () => { });
        }
        Assert.Equal(0, index.PendingCount);
        var rotations = (int)(time.GetTimestamp() / TimeSpan.FromMilliseconds(256).Ticks);
        Assert.InRange(time.Schedules, 1, rotations + 1);
        var visits = time.Visits;
        time.AdvanceMonotonic(TimeSpan.FromMilliseconds(256));
        await lane.RunAsync(static () => { });
        Assert.InRange(time.Visits - visits, 0, 1);
        var idleVisits = time.Visits;
        var idleSchedules = time.Schedules;
        for (var i = 0; i < 4; i++)
        {
            time.AdvanceMonotonic(TimeSpan.FromMilliseconds(256));
            await lane.RunAsync(static () => { });
        }
        Assert.Equal(idleVisits, time.Visits);
        Assert.Equal(idleSchedules, time.Schedules);
        output.WriteLine(
            $"serial_requests=1000 rotations={rotations} schedules={time.Schedules} trailing_empty_visits={idleVisits - visits} subsequent_visits={time.Visits - idleVisits}"
        );
        var resumed = await index.RegisterAsync(TimeSpan.FromMilliseconds(1000));
        Assert.Equal(idleSchedules + 1, time.Schedules);
        resumed.Entry.Complete([]);
        await resumed.Completion;
    }

    private sealed class ReadinessTimeProvider : TimeProvider
    {
        private readonly ControllableTimeProvider _time = new();
        private DateTimeOffset _wall = DateTimeOffset.UnixEpoch;
        internal int WallReads { get; private set; }
        internal int TimerCreations { get; private set; }
        internal int Schedules { get; private set; }
        internal int Visits { get; private set; }
        public override long TimestampFrequency => _time.TimestampFrequency;

        public override DateTimeOffset GetUtcNow()
        {
            WallReads++;
            return _wall;
        }

        internal Exception? TimestampFailure { get; set; }
        internal int SuccessfulTimestampReadsBeforeFailure { get; set; }
        internal Exception? ChangeFailure { get; set; }

        public override long GetTimestamp()
        {
            if (TimestampFailure is { } error)
            {
                if (SuccessfulTimestampReadsBeforeFailure == 0)
                    throw error;
                SuccessfulTimestampReadsBeforeFailure--;
            }
            return _time.GetTimestamp();
        }

        public override ITimer CreateTimer(
            TimerCallback callback,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        )
        {
            TimerCreations++;
            return new ObservedTimer(
                this,
                _time.CreateTimer(
                    s =>
                    {
                        Visits++;
                        callback(s);
                    },
                    state,
                    dueTime,
                    period
                )
            );
        }

        private sealed class ObservedTimer(ReadinessTimeProvider owner, ITimer inner) : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                if (owner.ChangeFailure is { } error)
                    throw error;
                if (dueTime != Timeout.InfiniteTimeSpan)
                    owner.Schedules++;
                return inner.Change(dueTime, period);
            }

            public void Dispose() => inner.Dispose();

            public ValueTask DisposeAsync() => inner.DisposeAsync();
        }

        internal void AdvanceMonotonic(TimeSpan delta) => _time.AdvanceMonotonic(delta);

        internal void AdvanceWall(TimeSpan delta) => _wall += delta;
    }

    [Fact]
    public async Task ClientRoleWithoutReadyTargetUsesAdmissionDeadlineNotConfigurationError()
    {
        await using var client = CreateClient("tcp://127.0.0.1:0");
        var runtime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                client
                    .GetRequiredService<IZLinkRouteClient>()
                    .RequestToChannel("work", new EchoRequest("request"))
                    .Timeout(TimeSpan.FromMilliseconds(20))
                    .Async<EchoReply>()
                    .AsTask()
            );

            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    public async Task ClientRequestStartedBeforeServerUsesRequestBudgetForAdmission(int iteration)
    {
        var flowPath = Path.Combine(
            Zlink.Framework.Tests.Common.FrameworkTestEnvironment.CreateTestLogDirectory(
                "client-admission-close"
            ),
            "messages.flow"
        );
        using var flow = new TestHostMessageFlowListener(flowPath);
        using var reservation = ReserveBoundTcpPort();
        var port = ((System.Net.IPEndPoint)reservation.LocalEndPoint!).Port;
        var endpoint = $"tcp://{AdmissionTestServerHost}:{port}";
        await using var client = CreateClient(endpoint);
        await using var server = CreateServer(port, bindHost: AdmissionTestServerHost);
        client
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        server
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var request = client
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new EchoRequest($"admitted-{iteration}"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoReply>()
                .AsTask();

            reservation.Dispose();
            await serverRuntime.StartAsync(CancellationToken.None);

            var reply = await request.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal($"admitted-{iteration}", reply.Value);
        }
        finally
        {
            await serverRuntime.StopAsync(CancellationToken.None);
            await clientRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    public async Task ClientRequestExpiresAtRequestDeadlineBeforeLateServerStarts(int iteration)
    {
        using var reservation = ReserveBoundTcpPort();
        var port = ((System.Net.IPEndPoint)reservation.LocalEndPoint!).Port;
        var endpoint = $"tcp://{AdmissionTestServerHost}:{port}";
        var sendTimeout = TimeSpan.FromMilliseconds(150);
        await using var client = CreateClient(endpoint);
        await using var server = CreateServer(port, bindHost: AdmissionTestServerHost);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var started = Stopwatch.GetTimestamp();
            var request = client
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new EchoRequest($"too-late-{iteration}"))
                .Timeout(sendTimeout)
                .Async<EchoReply>()
                .AsTask();
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                request.WaitAsync(TimeSpan.FromSeconds(3))
            );

            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, failure.Kind);
            var elapsed = Stopwatch.GetElapsedTime(started);
            Assert.True(
                elapsed >= sendTimeout,
                $"elapsed={elapsed}, configured send timeout={sendTimeout}"
            );
            Assert.True(
                elapsed < TimeSpan.FromSeconds(1),
                $"elapsed={elapsed}, configured send timeout={sendTimeout}"
            );

            reservation.Dispose();
            await serverRuntime.StartAsync(CancellationToken.None);
        }
        finally
        {
            await serverRuntime.StopAsync(CancellationToken.None);
            await clientRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    public async Task ClientSendStartedBeforeServerWaitsForAdmission(int iteration)
    {
        using var reservation = ReserveBoundTcpPort();
        var port = ((System.Net.IPEndPoint)reservation.LocalEndPoint!).Port;
        var endpoint = $"tcp://{AdmissionTestServerHost}:{port}";
        await using var client = CreateClient(endpoint);
        await using var server = CreateServer(port, bindHost: AdmissionTestServerHost);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var send = client
                .GetRequiredService<IZLinkRouteClient>()
                .SendToChannel("work", new EchoSend($"admitted-{iteration}"))
                .Async()
                .AsTask();

            reservation.Dispose();
            await serverRuntime.StartAsync(CancellationToken.None);

            await send.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                $"admitted-{iteration}",
                await server
                    .GetRequiredService<EchoProbe>()
                    .Received.Task.WaitAsync(TimeSpan.FromSeconds(5))
            );
        }
        finally
        {
            await serverRuntime.StopAsync(CancellationToken.None);
            await clientRuntime.StopAsync(CancellationToken.None);
        }
    }

#if DEBUG
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task ClientSendReadySelectionResumesAfterShutdown(int selection)
    {
        await using var client = CreateClient("tcp://127.0.0.1:0");
        var runtime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        var transport = runtime.GetClientServerClientRuntime("work");
        var selecting = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var send = Task.Run(async () =>
        {
            var entries = 0;
            ZLinkStateLane.WorkObserver.Value = (stage, lane) =>
            {
                if (
                    stage == "lane-entry"
                    && ReferenceEquals(lane, transport._lane)
                    && ++entries == selection
                )
                {
                    selecting.TrySetResult();
                    resume.Task.GetAwaiter().GetResult();
                }
            };
            try
            {
                await client
                    .GetRequiredService<IZLinkRouteClient>()
                    .SendToChannel("work", new EchoSend("paused-shutdown"))
                    .Async();
            }
            finally
            {
                ZLinkStateLane.WorkObserver.Value = null;
            }
        });
        try
        {
            await selecting.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await runtime
                .StopAsync(CancellationToken.None)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(send.IsCompleted);
            resume.TrySetResult();
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                send.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
        }
        finally
        {
            resume.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }
#endif

    [Fact]
    public async Task ClientSendWaitingForReadyEndsOnClientDisposal()
    {
        await using var client = CreateClient("tcp://127.0.0.1:0");
        var runtime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var transport = runtime.GetClientServerClientRuntime("work");
            var connection = await transport._lane.RunAsync(() =>
                Assert.Single(transport._connections).Value
            );
            var send = client
                .GetRequiredService<IZLinkRouteClient>()
                .SendToChannel("work", new EchoSend("client-disposal"))
                .Async()
                .AsTask();
            Assert.False(send.IsCompleted);
            await transport.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(connection.Snapshot().Ready);
            Assert.Empty(transport.SnapshotConnections());
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                send.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ClientSendWaitingForReadyEndsWithShuttingDown()
    {
        await using var client = CreateClient("tcp://127.0.0.1:0");
        var runtime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        var send = client
            .GetRequiredService<IZLinkRouteClient>()
            .SendToChannel("work", new EchoSend("pending-shutdown"))
            .Async()
            .AsTask();
        Assert.False(send.IsCompleted);
        await runtime.StopAsync(CancellationToken.None).AsTask().WaitAsync(TimeSpan.FromSeconds(5));
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            send.WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
    }

    [Fact]
    public async Task ManualClient_RequestUsesDedicatedDealerAndServerRouter()
    {
        await using var server = CreateServer(0);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        Exception? runtimeFailure = null;
        serverRuntime.ErrorSink.UnhandledCallbackException += exception =>
            runtimeFailure = exception;

        await serverRuntime.StartAsync(CancellationToken.None);
        var serverState = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
        var endpoint = (
            await GetServerBundle(serverState, "work").ClientServerServer!.ReadAsync()
        ).AdvertisedEndpoint;
        await using var client = CreateClient(endpoint);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var clientTransport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                clientTransport,
                () => clientTransport.ReadyCount == 1,
                TimeSpan.FromSeconds(10)
            );
            Assert.True(clientTransport.ReadyCount == 1, clientTransport.AdmissionDiagnostics);
            var serverIdentity = GetServerBundle(serverState, "work").ClientServerServer!;
            try
            {
                await WaitUntilAsync(
                    clientTransport,
                    () =>
                        clientTransport.LivenessAckCount > 0 && serverIdentity.LivenessAckCount > 0,
                    TimeSpan.FromSeconds(8)
                );
            }
            catch (TimeoutException exception)
            {
                throw new TimeoutException(
                    $"clientAck={clientTransport.LivenessAckCount}, clientProbe={clientTransport.ReceivedLivenessProbeCount}, clientSent={clientTransport.SentLivenessProbeCount}, serverAck={serverIdentity.LivenessAckCount}, serverProbe={serverIdentity.LivenessProbeCount}, serverReceived={serverIdentity.ReceivedLivenessProbeCount}, peers={await serverIdentity.GetAdmittedPeerCountAsync()}, {clientTransport.AdmissionDiagnostics}",
                    exception
                );
            }
            await client
                .GetRequiredService<IZLinkRouteClient>()
                .SendToChannel("work", new EchoSend("queued"))
                .Async();
            Assert.Equal(
                "queued",
                await server
                    .GetRequiredService<EchoProbe>()
                    .Received.Task.WaitAsync(TimeSpan.FromSeconds(5))
            );

            EchoReply reply;
            try
            {
                reply = await client
                    .GetRequiredService<IZLinkRouteClient>()
                    .RequestToChannel("work", new EchoRequest("ready"))
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async<EchoReply>();
            }
            catch when (runtimeFailure is not null)
            {
                throw new InvalidOperationException(
                    "ClientServer server runtime failed.",
                    runtimeFailure
                );
            }

            Assert.Equal("ready", reply.Value);
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ExpiredPeerNotFound_DoesNotStopAnotherReadyClientRequest()
    {
        var time = new ControllableTimeProvider();
        await using var server = CreateServer(0);
        server.GetRequiredService<ZLinkFrameworkRegistration>().TimeProvider = time;
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        var serverState = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
        var bundle = GetServerBundle(serverState, "work");
        var identity = bundle.ClientServerServer!;
        var endpoint = (await identity.ReadAsync()).AdvertisedEndpoint;
        await using var expiredClient = CreateClient(endpoint);
        await using var readyClient = CreateClient(endpoint);
        var expiredRuntime = expiredClient.GetRequiredService<ZLinkFrameworkRuntime>();
        var readyRuntime = readyClient.GetRequiredService<ZLinkFrameworkRuntime>();
        await expiredRuntime.StartAsync(CancellationToken.None);
        await readyRuntime.StartAsync(CancellationToken.None);
        try
        {
            var expiredTransport = expiredRuntime.GetClientServerClientRuntime("work");
            var readyTransport = readyRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                expiredTransport,
                () => expiredTransport.ReadyCount == 1,
                TimeSpan.FromSeconds(10)
            );
            await WaitUntilAsync(
                readyTransport,
                () => readyTransport.ReadyCount == 1,
                TimeSpan.FromSeconds(10)
            );
            await WaitForAdmittedPeerCountAsync(identity, 2, TimeSpan.FromSeconds(5));
            var expiredRid = expiredTransport._connections.Values.Single().Socket.GetRoutingId();
            var router = (IRouterSocket)bundle.Socket;

            await expiredRuntime.StopAsync(CancellationToken.None);
            // Client stop does not wait for the server to observe the disconnect, and a
            // successful DisconnectRid only schedules the route removal on the socket's
            // I/O thread. Wait until the route is gone, so the expiry cleanup sees NOT_FOUND.
            await WaitUntilAsync(
                () =>
                {
                    try
                    {
                        router.DisconnectRid(expiredRid);
                        return Task.FromResult(false);
                    }
                    catch (ZlinkConnectException absent)
                        when (absent.Result == ZlinkConnectException.ErrorCode.NotFound)
                    {
                        return Task.FromResult(true);
                    }
                },
                TimeSpan.FromSeconds(5),
                "The expired client's route was not removed."
            );
            var ackCount = identity.LivenessAckCount;
            for (var interval = 0; interval < 3; interval++)
            {
                time.AdvanceMonotonic(ZLinkServiceLiveness.ProbeInterval);
                var stepReply = await readyClient
                    .GetRequiredService<IZLinkRouteClient>()
                    .RequestToChannel("work", new EchoRequest($"liveness-step-{interval}"))
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async<EchoReply>();
                Assert.Equal($"liveness-step-{interval}", stepReply.Value);
                var expectedAckCount = ++ackCount;
                await WaitUntilAsync(
                    () => Task.FromResult(identity.LivenessAckCount >= expectedAckCount),
                    TimeSpan.FromSeconds(5),
                    "The ready client did not acknowledge the server liveness probe."
                );
            }
            await WaitForAdmittedPeerCountAsync(identity, 1, TimeSpan.FromSeconds(5));

            var reply = await readyClient
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new EchoRequest("after-expiry"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoReply>();
            Assert.Equal("after-expiry", reply.Value);
        }
        finally
        {
            await expiredRuntime.StopAsync(CancellationToken.None);
            await readyRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    private static async Task WaitForAdmittedPeerCountAsync(
        ZLinkClientServerServerIdentity identity,
        int expected,
        TimeSpan timeout
    ) =>
        await WaitUntilAsync(
            async () => await identity.GetAdmittedPeerCountAsync() == expected,
            timeout,
            $"Expected {expected} admitted ClientServer peers."
        );

    private static async Task WaitUntilAsync(
        Func<Task<bool>> condition,
        TimeSpan timeout,
        string timeoutMessage
    )
    {
        var startedAt = Stopwatch.GetTimestamp();
        while (!await condition())
        {
            if (Stopwatch.GetElapsedTime(startedAt) >= timeout)
                throw new TimeoutException(timeoutMessage);
            await Task.Delay(TimeSpan.FromMilliseconds(10));
        }
    }

    [Fact]
    public async Task NegotiatedBoundRejectsOversizedSendAndRequestBeforeServerDispatch()
    {
        await using var server = CreateServer(0, maximumMessageBytes: 512);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();

        await serverRuntime.StartAsync(CancellationToken.None);
        var serverState = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
        var endpoint = (
            await GetServerBundle(serverState, "work").ClientServerServer!.ReadAsync()
        ).AdvertisedEndpoint;
        await using var client = CreateClient(endpoint, maximumMessageBytes: 4096);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            await WaitUntilAsync(
                clientRuntime.GetClientServerClientRuntime("work"),
                () => clientRuntime.GetClientServerClientRuntime("work").ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            var payload = new string('x', 1024);

            var sendError = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                client
                    .GetRequiredService<IZLinkRouteClient>()
                    .SendToChannel("work", new EchoSend(payload))
                    .Async()
                    .AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Rejected, sendError.Kind);

            var requestError = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                client
                    .GetRequiredService<IZLinkRouteClient>()
                    .RequestToChannel("work", new EchoRequest(payload))
                    .Timeout(TimeSpan.FromSeconds(2))
                    .Async<EchoReply>()
                    .AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Rejected, requestError.Kind);
            Assert.False(server.GetRequiredService<EchoProbe>().Received.Task.IsCompleted);
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData("send", 512, 4096, 512)]
    [InlineData("request", 512, 4096, 512)]
    [InlineData("ingress", 512, 4096, 512)]
    [InlineData("send", 1_048_576, 1_048_576, 2_097_152)]
    [InlineData("request", 1_048_576, 1_048_576, 2_097_152)]
    public async Task NegotiatedCompleteMessageBoundaryIsEnforcedByClientAndServer(
        string path,
        int bound,
        int serverLimit,
        int clientLimit
    )
    {
        const string sendHex =
            "08031204776f726b1a084563686f53656e6422106170706c69636174696f6e2f6a736f6e";
        const string requestHex =
            "08011204776f726b1a0b4563686f5265717565737422106170706c69636174696f6e2f6a736f6e2a08626f756e64617279";
        var sendHead = Convert.FromHexString(sendHex);
        var requestHead = Convert.FromHexString(requestHex);
        var rejection =
            $"The complete ClientServer message exceeds the admitted {bound}-byte bound.";
        var timeout = TimeSpan.FromSeconds(5);

        await using var server = CreateServer(0, maximumMessageBytes: serverLimit);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        var state = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
        var endpoint = (
            await GetServerBundle(state, "work").ClientServerServer!.ReadAsync()
        ).AdvertisedEndpoint;
        await using var client = CreateClient(endpoint, maximumMessageBytes: clientLimit);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(transport, () => transport.ReadyCount == 1, timeout);
            var probe = server.GetRequiredService<EchoProbe>();

            if (path == "send")
            {
                var sendDenied = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                    await transport.SendAsync(Parts(sendHead, bound + 1), CancellationToken.None)
                );
                Assert.Equal(ZLinkFrameworkErrorKind.Rejected, sendDenied.Kind);
                Assert.Equal(rejection, sendDenied.Message);
                Assert.False(probe.Received.Task.IsCompleted);

                await transport.SendAsync(Parts(sendHead, bound), CancellationToken.None);
                Assert.Equal(
                    new string('x', bound - sendHead.Length - 12 - ZLinkRecordCodec.PrefixSize),
                    await probe.Received.Task.WaitAsync(timeout)
                );
                return;
            }

            if (path == "request")
            {
                var requestDenied = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                {
                    var unexpected = await transport.RequestAsync(
                        Parts(requestHead, bound + 1),
                        timeout,
                        CancellationToken.None
                    );
                    ZLinkMessageParts.DisposeAll(unexpected);
                });
                Assert.Equal(ZLinkFrameworkErrorKind.Rejected, requestDenied.Kind);
                Assert.Equal(rejection, requestDenied.Message);
                Assert.Equal(0, probe.Requests);

                var accepted = await transport.RequestAsync(
                    Parts(requestHead, bound),
                    timeout,
                    CancellationToken.None
                );
                try
                {
                    Assert.Equal(
                        ZLinkMessageKind.Response,
                        ZLinkEnvelopeCodec
                            .DecodeHeader(ZLinkEnvelopeCodec.DecodeChannelRecord(accepted))
                            .Kind
                    );
                    Assert.Single(accepted);
                    Assert.True(
                        ZLinkEnvelopeCodec
                            .DecodeChannelRecord(accepted)
                            .GetSpan(1)
                            .SequenceEqual(
                                JsonBody(bound - requestHead.Length - ZLinkRecordCodec.PrefixSize)
                            )
                    );
                }
                finally
                {
                    ZLinkMessageParts.DisposeAll(accepted);
                }
                return;
            }

            // Submit on the same admitted socket so the server sees the oversized request.
            var socket = transport._connections.Values.Single().Socket;
            var oversized = Parts(requestHead, bound + 1);
            using var oversizedRecord = ZLinkRecordCodec.Encode(ZLinkRecordKind.Channel, oversized);
            try
            {
                var rejected = await socket
                    .Request()
                    .Message(oversizedRecord)
                    .Timeout(timeout)
                    .Async(CancellationToken.None)
                    .Reply;
                try
                {
                    var header = ZLinkEnvelopeCodec.DecodeHeader(
                        ZLinkEnvelopeCodec.DecodeChannelRecord(rejected)
                    );
                    Assert.Equal(ZLinkMessageKind.Error, header.Kind);
                    Assert.Equal("boundary", header.CorrelationId);
                    var error = Assert.IsType<ZLinkFrameworkException>(
                        ZLinkEnvelopeErrorMapper.CreateException(header, "bound rejected")
                    );
                    Assert.Equal(ZLinkFrameworkErrorKind.Rejected, error.Kind);
                    Assert.Equal(rejection, error.Message);
                }
                finally
                {
                    ZLinkMessageParts.DisposeAll(rejected);
                }
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(oversized);
            }
            Assert.Equal(0, probe.Requests);
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }

        static Message[] Parts(byte[] head, int size) =>
            [
                Message.From(head),
                Message.From(JsonBody(size - head.Length - ZLinkRecordCodec.PrefixSize)),
            ];

        static byte[] JsonBody(int size)
        {
            var body = new byte[size];
            "{\"value\":\""u8.CopyTo(body);
            body.AsSpan(10, size - 12).Fill((byte)'x');
            "\"}"u8.CopyTo(body.AsSpan(size - 2));
            return body;
        }
    }

    [Fact]
    public async Task NegotiatedBoundConvertsOversizedServerReplyToRejected()
    {
        var logDirectory =
            Environment.GetEnvironmentVariable("ZLINK_TEST_FLOW_DIRECTORY")
            ?? Zlink.Framework.Tests.Common.FrameworkTestEnvironment.CreateTestLogDirectory(
                "oversized-server-reply"
            );
        var flowFilePath = Path.Combine(
            logDirectory,
            $"oversized-server-reply-{Guid.NewGuid():N}.flow"
        );
        using var listener = new TestHostMessageFlowListener(flowFilePath);
        output.WriteLine($"Message flow file: {flowFilePath}");
        var diagnosticsLevel = Environment.GetEnvironmentVariable("ZLINK_TEST_FLOW_LEVEL")
            is { } level
            ? Enum.Parse<ZLinkDiagnosticsLevel>(level)
            : ZLinkDiagnosticsLevel.Normal;
        await using var server = CreateLargeReplyServer(0, maximumMessageBytes: 512);
        server
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .DispatchOptions.Diagnostics.SetLevel(diagnosticsLevel);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();

        await serverRuntime.StartAsync(CancellationToken.None);
        var serverState = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
        var endpoint = (
            await GetServerBundle(serverState, "work").ClientServerServer!.ReadAsync()
        ).AdvertisedEndpoint;
        await using var client = CreateClient(endpoint, maximumMessageBytes: 4096);
        client
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .DispatchOptions.Diagnostics.SetLevel(diagnosticsLevel);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            await WaitUntilAsync(
                clientRuntime.GetClientServerClientRuntime("work"),
                () => clientRuntime.GetClientServerClientRuntime("work").ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                client
                    .GetRequiredService<IZLinkRouteClient>()
                    .RequestToChannel("work", new LargeReplyRequest("reply"))
                    .Timeout(TimeSpan.FromSeconds(2))
                    .Async<LargeReply>()
                    .AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Rejected, error.Kind);
            Assert.Equal(
                "The complete ClientServer message exceeds the admitted 512-byte bound.",
                error.Message
            );
        }
        finally
        {
            try
            {
                await clientRuntime.StopAsync(CancellationToken.None);
                await serverRuntime.StopAsync(CancellationToken.None);
            }
            finally
            {
                MessageFlowDeliveryTests.WaitForDelivery();
                output.WriteLine(string.Join(Environment.NewLine, listener.ReadLines()));
            }
        }
    }

    [Fact]
    public async Task ClientServerRequestPreservesInboundFlowIntoHandlerContext()
    {
        // Spec 27 §5: the ClientServer handler context preserves the caller's
        // flow pair, so downstream calls and the ambient-encoded reply reuse it.
        const string flowId = "0196f7c2-4cb4-7cc8-89d4-2d6aee6fca2d";
        var services = new ServiceCollection();
        var probe = new FlowProbe();
        services.AddSingleton(probe);
        services.AddLogging(logging => logging.AddProvider(NullLoggerProvider.Instance));
        services.AddZLinkFramework(options =>
        {
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .AddRequestHandler<FlowEchoHandler, FlowEchoRequest, EchoReply>();
        });
        await using var server = services.BuildServiceProvider();
        // Flow-correlation §4: flow IDs are carried only while message-flow
        // tracing is on with a provider, at Normal or Detailed.
        server
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();

        await serverRuntime.StartAsync(CancellationToken.None);
        var serverState = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
        var endpoint = (
            await GetServerBundle(serverState, "work").ClientServerServer!.ReadAsync()
        ).AdvertisedEndpoint;
        await using var client = CreateClient(endpoint, includeMessageFlowProvider: true);
        client
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            await WaitUntilAsync(
                clientRuntime.GetClientServerClientRuntime("work"),
                () => clientRuntime.GetClientServerClientRuntime("work").ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );

            EchoReply reply;
            using (ZLinkFlowContext.EnterExisting(flowId, ZLinkFlowOrigin.Application))
            {
                reply = await client
                    .GetRequiredService<IZLinkRouteClient>()
                    .RequestToChannel("work", new FlowEchoRequest("flow"))
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async<EchoReply>();
            }

            Assert.Equal("flow", reply.Value);
            var observed = await probe.Handler.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(flowId, observed.FlowId);
            Assert.Equal(ZLinkFlowOrigin.Application, observed.Origin);
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public void CompleteMessageBoundAcceptsExactBoundaryAndRejectsOneByteAbove()
    {
        using var first = Message.From(new byte[200]);
        using var exact = Message.From(new byte[312]);
        using var above = Message.From(new byte[313]);

        Assert.True(ZLinkClientServerMessageBound.Fits([first, exact], 512));
        Assert.False(ZLinkClientServerMessageBound.Fits([first, above], 512));
    }

    [Fact]
    public async Task BlockingRequestHandler_DoesNotBlockClientServerLivenessControl()
    {
        await using var server = CreateBlockingServer(0);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        var blocking = server.GetRequiredService<BlockingRequestProbe>();

        await serverRuntime.StartAsync(CancellationToken.None);
        var serverState = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
        var endpoint = (
            await GetServerBundle(serverState, "work").ClientServerServer!.ReadAsync()
        ).AdvertisedEndpoint;
        await using var client = CreateClient(endpoint);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var clientTransport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                clientTransport,
                () => clientTransport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            var serverIdentity = GetServerBundle(serverState, "work").ClientServerServer!;
            var request = client
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new BlockingRequest("blocked"))
                .Timeout(TimeSpan.FromSeconds(15))
                .Async<EchoReply>()
                .AsTask();
            await blocking.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var baselineProbeCount = serverIdentity.LivenessProbeCount;

            await WaitUntilAsync(
                clientTransport,
                () => serverIdentity.LivenessProbeCount > baselineProbeCount,
                TimeSpan.FromSeconds(8)
            );
            Assert.Equal(1, clientTransport.ReadyCount);

            blocking.Release.TrySetResult();
            Assert.Equal("blocked", (await request.WaitAsync(TimeSpan.FromSeconds(5))).Value);
        }
        finally
        {
            blocking.Release.TrySetResult();
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task CancellationIgnoringRequestHandler_DoesNotBlockHostDeadlineStopOrReplyLate()
    {
        await using var server = CreateBlockingServer(0);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        var blocking = server.GetRequiredService<BlockingRequestProbe>();
        Exception? runtimeFailure = null;
        serverRuntime.ErrorSink.UnhandledCallbackException += exception =>
            runtimeFailure = exception;

        await serverRuntime.StartAsync(CancellationToken.None);
        var serverState = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
        var endpoint = (
            await GetServerBundle(serverState, "work").ClientServerServer!.ReadAsync()
        ).AdvertisedEndpoint;
        await using var client = CreateClient(endpoint);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var clientTransport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                clientTransport,
                () => clientTransport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            var request = client
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new BlockingRequest("late"))
                .Timeout(TimeSpan.FromSeconds(3))
                .Async<EchoReply>()
                .AsTask();
            await blocking.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            using var deadline = new CancellationTokenSource();
            var stop = serverRuntime.ForceStopAsync(deadline.Token).AsTask();
            await Task.Delay(200);
            deadline.Cancel();
            await stop.WaitAsync(TimeSpan.FromSeconds(3));
            blocking.Release.TrySetResult();
            await blocking.Completed.Task.WaitAsync(TimeSpan.FromSeconds(2));
            await Assert.ThrowsAnyAsync<Exception>(async () => await request);
            Assert.Null(runtimeFailure);
        }
        finally
        {
            blocking.Release.TrySetResult();
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ServerPushedDrainingUpdate_RemovesManualClientFromReadySet()
    {
        await using var server = CreateServer(0, maximumMessageBytes: 4096);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();

        await serverRuntime.StartAsync(CancellationToken.None);
        var serverState = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
        var endpoint = (
            await GetServerBundle(serverState, "work").ClientServerServer!.ReadAsync()
        ).AdvertisedEndpoint;
        await using var client = CreateClient(endpoint, maximumMessageBytes: 512);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            await GetServerBundle(serverState, "work").ClientServerServer!.MarkDrainingAsync();
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 0,
                TimeSpan.FromSeconds(8)
            );
            await GetServerBundle(serverState, "work").ClientServerServer!.MarkServingAsync();
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(8)
            );
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task LocalOnlyClientAndServer_UseDealerRouterTransportWithoutLocationStore()
    {
        await using var provider = CreateLocalClientAndServer();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();

        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var transport = runtime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );

            Assert.Equal(1, transport.PhysicalConnectionCount);
            var reply = await provider
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new EchoRequest("local"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoReply>();
            Assert.Equal("local:local", reply.Value);

            var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
            await GetServerBundle(state, "work").ClientServerServer!.MarkDrainingAsync();
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 0,
                TimeSpan.FromSeconds(2)
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(100, true)]
    [InlineData(0, false)]
    public async Task ServerOnlyTopologyReadinessUsesLocalReadyServer(
        int weight,
        bool expectedReady
    )
    {
        await using var provider = CreateServer(0, weight: weight);
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        try
        {
            Assert.Equal(
                ZLinkFrameworkRuntimeState.Serving,
                provider.GetRequiredService<ZLinkFrameworkHostLifecycleState>().State
            );
            var status = provider.GetRequiredService<IZLinkClientServerRuntime>().GetStatus("work");

            Assert.Equal(
                Zlink.Framework.Contracts.Configuration.ZLinkClientServerRole.Server,
                status.LocalRole
            );
            Assert.Equal(
                expectedReady ? ZLinkTopologyState.Ready : ZLinkTopologyState.Degraded,
                status.State
            );
            Assert.Equal(expectedReady, status.IsReady);
            Assert.Equal(expectedReady ? 1 : 0, status.ReadyTargetCount);
            var target = Assert.Single(status.Targets);
            Assert.Equal(weight, target.Weight);
            Assert.Equal(ZLinkPeerState.Ready, target.State);
            Assert.Null(target.UnavailableReason);
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ClientOnlyTopologyWithoutReadyTargetIsDegraded()
    {
        await using var provider = CreateClient("tcp://127.0.0.1:0");
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        try
        {
            Assert.Equal(
                ZLinkFrameworkRuntimeState.Serving,
                provider.GetRequiredService<ZLinkFrameworkHostLifecycleState>().State
            );
            var status = provider.GetRequiredService<IZLinkClientServerRuntime>().GetStatus("work");

            Assert.Equal(
                Zlink.Framework.Contracts.Configuration.ZLinkClientServerRole.Client,
                status.LocalRole
            );
            Assert.Equal(ZLinkTopologyState.Degraded, status.State);
            Assert.False(status.IsReady);
            Assert.Equal(0, status.ReadyTargetCount);
            Assert.Empty(status.Targets);
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ObservePublishesCurrentStatusForEverySubscriber(bool existingSubscriber)
    {
        await using var provider = CreateLocalClientAndServer();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var monitoring = provider.GetRequiredService<IZLinkClientServerRuntime>();
        var lifecycle = provider.GetRequiredService<ZLinkFrameworkHostLifecycleState>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var admitted = await provider
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new EchoRequest("ready"))
                .Async<EchoReply>();
            Assert.Equal("local:ready", admitted.Value);
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await using var existing = monitoring
                .ObserveAsync("work", timeout.Token)
                .GetAsyncEnumerator();
            if (existingSubscriber)
            {
                var first = existing.MoveNextAsync().AsTask();
                lifecycle.TransitionTo(ZLinkFrameworkRuntimeState.Relocating);
                Assert.True(await first);
            }
            var expected = monitoring.GetStatus("work");
            await using var observer = monitoring
                .ObserveAsync("work", timeout.Token)
                .GetAsyncEnumerator();
            Assert.True(await observer.MoveNextAsync());
            Assert.Equal(expected.ChannelName, observer.Current.Status.ChannelName);
            Assert.Equal(expected.Sequence, observer.Current.Status.Sequence);
            Assert.Equal(expected.Targets, observer.Current.Status.Targets);
            Assert.Equal(0UL, observer.Current.Loss.CoalescedCount);
            lifecycle.TransitionTo(ZLinkFrameworkRuntimeState.Stopped);
            while (await observer.MoveNextAsync())
                if (observer.Current.Status.State == ZLinkTopologyState.Stopped)
                    break;
            Assert.Equal(ZLinkTopologyState.Stopped, observer.Current.Status.State);
            Assert.True(observer.Current.Status.Sequence > expected.Sequence);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ExactRuntimeProjectsLiveLocalServerAndPublishesDrainingEvent()
    {
        await using var provider = CreateLocalClientAndServer();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var monitoring = provider.GetRequiredService<IZLinkClientServerRuntime>();
        var hostLifecycle = provider.GetRequiredService<ZLinkFrameworkHostLifecycleState>();
        hostLifecycle.TransitionTo(ZLinkFrameworkRuntimeState.Serving);

        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var transport = runtime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );

            var ready = monitoring.GetStatus("work");
            Assert.Equal(
                Zlink.Framework.Contracts.Configuration.ZLinkClientServerRole.ClientAndServer,
                ready.LocalRole
            );
            Assert.True(ready.IsReady);
            Assert.Equal(ZLinkTopologyState.Ready, ready.State);
            Assert.Equal(1, ready.ReadyTargetCount);
            var readyServer = Assert.Single(ready.Targets);
            Assert.Equal(ZLinkPeerState.Ready, readyServer.State);

            hostLifecycle.TransitionTo(ZLinkFrameworkRuntimeState.Relocating);
            var relocating = monitoring.GetStatus("work");
            Assert.False(relocating.IsReady);
            Assert.Equal(ZLinkTopologyState.Stopping, relocating.State);
            Assert.Equal(1, relocating.ReadyTargetCount);
            hostLifecycle.TransitionTo(ZLinkFrameworkRuntimeState.Serving);

            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(8));
            await using var events = monitoring
                .ObserveAsync("work", timeout.Token)
                .GetAsyncEnumerator(timeout.Token);
            await using var secondEvents = monitoring
                .ObserveAsync("work", timeout.Token)
                .GetAsyncEnumerator(timeout.Token);
            var firstChange = WaitForTargetStateAsync(events, ZLinkPeerState.Draining);
            var secondChange = WaitForTargetStateAsync(secondEvents, ZLinkPeerState.Draining);
            var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
            await GetServerBundle(state, "work").ClientServerServer!.MarkDrainingAsync();

            Assert.True(await firstChange);
            Assert.True(await secondChange);
            Assert.Equal(
                ZLinkPeerState.Draining,
                Assert.Single(events.Current.Status.Targets).State
            );
            Assert.Equal(
                ZLinkPeerState.Draining,
                Assert.Single(secondEvents.Current.Status.Targets).State
            );
            Assert.False(events.Current.Status.IsReady);
            Assert.Equal(
                ZLinkTopologyReason.Draining,
                Assert.Single(events.Current.Status.Targets).UnavailableReason
            );
            Assert.False(monitoring.GetStatus("work").IsReady);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task RetiringServerTargetProjectsDraining()
    {
        await using var provider = CreateLocalClientAndServer();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var monitoring = provider.GetRequiredService<IZLinkClientServerRuntime>();
        provider
            .GetRequiredService<ZLinkFrameworkHostLifecycleState>()
            .TransitionTo(ZLinkFrameworkRuntimeState.Serving);
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var transport = runtime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await using var observer = monitoring
                .ObserveAsync("work", timeout.Token)
                .GetAsyncEnumerator(timeout.Token);
            Assert.True(await observer.MoveNextAsync());
            var started = await runtime.EnsureStartedStateAsync(CancellationToken.None);
            await GetServerBundle(started, "work").ClientServerServer!.MarkRetiringAsync();
            Assert.True(await WaitForTargetStateAsync(observer, ZLinkPeerState.Draining));
            var target = Assert.Single(observer.Current.Status.Targets);
            Assert.Equal(ZLinkTopologyReason.Draining, target.UnavailableReason);
            var route = provider.GetRequiredService<IZLinkRouteClient>();
            var sendError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await route.SendToChannel("work", new EchoSend("retiring")).Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, sendError.Kind);
            var requestError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await route.RequestToChannel("work", new EchoRequest("retiring")).Async<EchoReply>()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, requestError.Kind);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ServerOnlyObserverPublishesLocalWeightChanges()
    {
        await using var provider = CreateServer(0);
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await using var observer = provider
                .GetRequiredService<IZLinkClientServerRuntime>()
                .ObserveAsync("work", timeout.Token)
                .GetAsyncEnumerator(timeout.Token);
            Assert.True(await observer.MoveNextAsync());
            var initial = observer.Current.Status;
            provider.GetRequiredService<IZLinkRouteMeshRuntimeOptions>().Channel("work").Weight = 0;
            Assert.True(await observer.MoveNextAsync());
            var excluded = observer.Current.Status;
            Assert.Equal(initial.Sequence + 1, excluded.Sequence);
            Assert.Equal(0, Assert.Single(excluded.Targets).Weight);
            Assert.Equal(0, excluded.ReadyTargetCount);
            Assert.False(excluded.IsReady);
            provider.GetRequiredService<IZLinkRouteMeshRuntimeOptions>().Channel("work").Weight =
                100;
            Assert.True(await observer.MoveNextAsync());
            Assert.Equal(excluded.Sequence + 1, observer.Current.Status.Sequence);
            Assert.True(observer.Current.Status.IsReady);
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ObserverStartsWithCurrentStatusAfterLocalWeightChanged()
    {
        await using var provider = CreateLocalClientAndServer();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var monitoring = provider.GetRequiredService<IZLinkClientServerRuntime>();
        provider
            .GetRequiredService<ZLinkFrameworkHostLifecycleState>()
            .TransitionTo(ZLinkFrameworkRuntimeState.Serving);
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var transport = runtime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            provider.GetRequiredService<IZLinkRouteMeshRuntimeOptions>().Channel("work").Weight = 0;
            var current = monitoring.GetStatus("work");
            Assert.Equal(0, Assert.Single(current.Targets).Weight);
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await using var observer = monitoring
                .ObserveAsync("work", timeout.Token)
                .GetAsyncEnumerator(timeout.Token);
            Assert.True(await observer.MoveNextAsync());
            Assert.True(observer.Current.Status.Sequence >= current.Sequence);
            Assert.Equal(0, Assert.Single(observer.Current.Status.Targets).Weight);
            Assert.Equal(new ZLinkObservationLoss(0, 0), observer.Current.Loss);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private static async Task<bool> WaitForTargetStateAsync(
        IAsyncEnumerator<ZLinkObservedStatus<ZLinkClientServerStatus>> observer,
        ZLinkPeerState expected
    )
    {
        while (await observer.MoveNextAsync())
            if (observer.Current.Status.Targets.Any(target => target.State == expected))
                return true;
        return false;
    }

    [Fact]
    public async Task LocalOnlyClient_DoesNotSelectZeroWeightServer()
    {
        await using var provider = CreateLocalClientAndServer(weight: 0);
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var transport = runtime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                transport,
                () => transport.AdmissionCompletedCount == 1,
                TimeSpan.FromSeconds(5)
            );
            Assert.Equal(0, transport.ReadyCount);
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await provider
                    .GetRequiredService<IZLinkRouteClient>()
                    .SendToChannel("work", new EchoSend("excluded"))
                    .Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LocalClient_RejectsServerImmediatelyAfterWeightBecomesZero(bool request)
    {
        await using var provider = CreateLocalClientAndServer();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var route = provider.GetRequiredService<IZLinkRouteClient>();
            var admitted = await route
                .RequestToChannel("work", new EchoRequest("ready"))
                .Async<EchoReply>();
            Assert.Equal("local:ready", admitted.Value);
            provider.GetRequiredService<IZLinkRouteMeshRuntimeOptions>().Channel("work").Weight = 0;
            var status = provider.GetRequiredService<IZLinkClientServerRuntime>().GetStatus("work");
            var target = Assert.Single(status.Targets);
            Assert.Equal(0, target.Weight);
            Assert.Equal(0, status.ReadyTargetCount);
            var started = Stopwatch.GetTimestamp();
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            {
                if (request)
                    await route
                        .RequestToChannel("work", new EchoRequest("excluded"))
                        .Async<EchoReply>();
                else
                    await route.SendToChannel("work", new EchoSend("excluded")).Async();
            });
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
            Assert.True(Stopwatch.GetElapsedTime(started) < TimeSpan.FromMilliseconds(500));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task Client_RejectsZeroWeightServerImmediatelyAsUnavailable(
        bool request,
        bool pendingTarget
    )
    {
        using var reservation = ReserveBoundTcpPort();
        using var pendingReservation = ReserveBoundTcpPort();
        var pendingPort = ((System.Net.IPEndPoint)pendingReservation.LocalEndPoint!).Port;
        var port = ((System.Net.IPEndPoint)reservation.LocalEndPoint!).Port;
        await using var server = CreateServer(port, weight: 0, bindHost: AdmissionTestServerHost);
        await using var provider = CreateClient(
            $"tcp://{AdmissionTestServerHost}:{port}",
            additionalEndpoint: pendingTarget
                ? $"tcp://{AdmissionTestServerHost}:{pendingPort}"
                : null
        );
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        reservation.Dispose();
        await serverRuntime.StartAsync(CancellationToken.None);
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            using var admissionTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await using var states = provider
                .GetRequiredService<IZLinkClientServerRuntime>()
                .ObserveAsync("work", admissionTimeout.Token)
                .GetAsyncEnumerator();
            while (await states.MoveNextAsync())
                if (states.Current.Status.Targets.Any(target => target.Weight == 0))
                    break;
            Assert.Single(states.Current.Status.Targets);
            Assert.Equal(0, states.Current.Status.ReadyTargetCount);
            var started = Stopwatch.GetTimestamp();
            var route = provider.GetRequiredService<IZLinkRouteClient>();
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            {
                if (request)
                    await route
                        .RequestToChannel("work", new EchoRequest("excluded"))
                        .Async<EchoReply>();
                else
                    await route.SendToChannel("work", new EchoSend("excluded")).Async();
            });
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
            Assert.True(Stopwatch.GetElapsedTime(started) < TimeSpan.FromMilliseconds(500));
            var zeroWeightTarget = Assert.Single(
                provider.GetRequiredService<IZLinkClientServerRuntime>().GetStatus("work").Targets
            );
            Assert.Equal(ZLinkPeerState.Ready, zeroWeightTarget.State);
            Assert.Null(zeroWeightTarget.UnavailableReason);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task AutomaticClient_UsesDedicatedDescriptorAndActualBoundEndpoint()
    {
        var locationProvider = new ZLinkInMemoryProviderLocationStore();
        var store = new ZLinkProviderLocationRepository(locationProvider);
        await using var server = CreateAutomaticServer(locationProvider, "only");
        await using var client = CreateAutomaticClient(locationProvider);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        var serverLocations = server.GetRequiredService<ZLinkLocationRuntime>();
        var clientLocations = client.GetRequiredService<ZLinkLocationRuntime>();
        var serverDiscovery = server.GetRequiredService<ZLinkLocationAutoConnectHost>();
        var clientDiscovery = client.GetRequiredService<ZLinkLocationAutoConnectHost>();

        await serverLocations.StartAsync(RoutingId.From("server-owner"));
        await clientLocations.StartAsync(RoutingId.From("client-owner"));
        await serverRuntime.StartAsync(CancellationToken.None);
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            await serverDiscovery.StartAsync(
                await serverRuntime.EnsureStartedStateAsync(CancellationToken.None)
            );
            await clientDiscovery.StartAsync(
                await clientRuntime.EnsureStartedStateAsync(CancellationToken.None)
            );

            var descriptorPage = await store.ListClientServersAsync(
                "work",
                new ZLinkPageRequest(16)
            );
            var descriptor = Assert.Single(descriptorPage.Items);
            Assert.NotEqual(0UL, descriptor.LifecycleGeneration);
            Assert.NotEqual(0UL, descriptor.DescriptorRevision);
            Assert.NotEqual(0, descriptor.ServerRid.Size);
            Assert.DoesNotContain(":0", descriptor.Endpoint, StringComparison.Ordinal);

            var reply = await client
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new EchoRequest("automatic"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoReply>();
            Assert.Equal("only:automatic", reply.Value);

            Assert.True(await serverDiscovery.MarkDrainingAsync());
            descriptorPage = await store.ListClientServersAsync("work", new ZLinkPageRequest(16));
            descriptor = Assert.Single(descriptorPage.Items);
            Assert.Equal(ZLinkFrameworkRuntimeState.Draining, descriptor.State);
            Assert.Equal(0, descriptor.Weight);
            Assert.Equal(2UL, descriptor.DescriptorRevision);
        }
        finally
        {
            await clientDiscovery.StopAsync();
            await serverDiscovery.StopAsync();
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
            await clientLocations.StopAsync();
            await serverLocations.StopAsync();
        }

        Assert.Empty((await store.ListClientServersAsync("work", new ZLinkPageRequest(16))).Items);
    }

    [Fact]
    public async Task WildcardLocalOnlyClient_ReachesServerThroughAdvertisedEndpoint()
    {
        var services = new ServiceCollection();
        services.AddSingleton<EchoProbe>();
        services.AddSingleton(new ServerIdentity("local"));
        services.AddZLinkFramework(options =>
        {
            options.ConfigureNetwork().BindHost = "0.0.0.0";
            options.AddClientServerChannel("work").Client();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .AddSendHandler<EchoSendHandler, EchoSend>()
                .AddRequestHandler<EchoHandler, EchoRequest, EchoReply>();
        });
        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var transport = runtime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            Assert.Equal(
                "local:ping",
                (
                    await provider
                        .GetRequiredService<IZLinkRouteClient>()
                        .RequestToChannel("work", new EchoRequest("ping"))
                        .Timeout(TimeSpan.FromSeconds(5))
                        .Async<EchoReply>()
                ).Value
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task WildcardBindWithoutAdvertiseHost_PublishesListenerStatusEndpoint()
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var services = new ServiceCollection();
        services.AddSingleton<EchoProbe>();
        services.AddSingleton(new ServerIdentity("wildcard"));
        services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(inner);
            options.ConfigureNetwork().BindHost = "0.0.0.0";
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .AddSendHandler<EchoSendHandler, EchoSend>()
                .AddRequestHandler<EchoHandler, EchoRequest, EchoReply>();
        });
        await using var provider = services.BuildServiceProvider();
        var store = new ZLinkProviderLocationRepository(inner);
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var locations = provider.GetRequiredService<ZLinkLocationRuntime>();
        var autoConnect = provider.GetRequiredService<ZLinkLocationAutoConnectHost>();

        await locations.StartAsync(RoutingId.From("wildcard-owner"));
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            await autoConnect.StartAsync(
                await runtime.EnsureStartedStateAsync(CancellationToken.None)
            );
            var descriptor = Assert.Single(
                (await store.ListClientServersAsync("work", new ZLinkPageRequest(16))).Items
            );
            var status = runtime.GetListenerStatus(ZLinkListenerKind.ClientServer, "work");

            Assert.Equal("127.0.0.1", new Uri(descriptor.Endpoint).Host);
            Assert.Equal(status.Endpoint, descriptor.Endpoint);
        }
        finally
        {
            await autoConnect.StopAsync();
            await runtime.StopAsync(CancellationToken.None);
            await locations.StopAsync();
        }
    }

    [Fact]
    public async Task AutoConnectHost_PublishesDescriptorAfterDegradedStartupClaimsLease()
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var failing = new SwitchableWriteFailureLocationStore(inner) { FailWrites = true };
        var services = new ServiceCollection();
        services.AddSingleton<EchoProbe>();
        services.AddSingleton(new ServerIdentity("recovered"));
        services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(failing);
            var locations = options.ConfigureLocations();
            locations.OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(10);
            locations.OwnerLeaseRenewTimeout = TimeSpan.FromMilliseconds(20);
            locations.OwnerLeaseTtl = TimeSpan.FromSeconds(2);
            locations.OwnerLeaseFencingMargin = TimeSpan.FromMilliseconds(100);
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .AddSendHandler<EchoSendHandler, EchoSend>()
                .AddRequestHandler<EchoHandler, EchoRequest, EchoReply>();
        });
        await using var provider = services.BuildServiceProvider();
        var store = new ZLinkProviderLocationRepository(inner);
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var locations = provider.GetRequiredService<ZLinkLocationRuntime>();
        var autoConnect = provider.GetRequiredService<ZLinkLocationAutoConnectHost>();

        await locations.StartAsync(RoutingId.From("degraded-owner"));
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            await autoConnect.StartAsync(
                await runtime.EnsureStartedStateAsync(CancellationToken.None)
            );
            Assert.Empty(
                (await store.ListClientServersAsync("work", new ZLinkPageRequest(16))).Items
            );

            failing.FailWrites = false;
            ZLinkClientServerServerDescriptor? descriptor = null;
            var startedAt = Stopwatch.GetTimestamp();
            while (Stopwatch.GetElapsedTime(startedAt) < TimeSpan.FromSeconds(1))
            {
                descriptor = (
                    await store.ListClientServersAsync("work", new ZLinkPageRequest(16))
                ).Items.SingleOrDefault();
                if (descriptor is not null)
                    break;
                await Task.Delay(5);
            }

            Assert.NotNull(descriptor);
            Assert.Equal(locations.OwnerId, descriptor.OwnerId);
        }
        finally
        {
            await autoConnect.StopAsync();
            await runtime.StopAsync(CancellationToken.None);
            await locations.StopAsync();
        }
    }

    [Fact]
    public async Task AutomaticClient_SelectsAcrossPositiveWeightReadyServers()
    {
        var locationProvider = new ZLinkInMemoryProviderLocationStore();
        var store = new ZLinkProviderLocationRepository(locationProvider);
        await using var first = CreateAutomaticServer(locationProvider, "first", weight: 100);
        await using var second = CreateAutomaticServer(locationProvider, "second", weight: 300);
        await using var excluded = CreateAutomaticServer(locationProvider, "excluded", weight: 0);
        await using var client = CreateAutomaticClient(locationProvider);
        var providers = new[] { first, second, excluded, client };
        foreach (var provider in providers)
            await provider
                .GetRequiredService<ZLinkLocationRuntime>()
                .StartAsync(RoutingId.From(Guid.NewGuid().ToString("N")));
        foreach (var provider in providers)
            await provider
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .StartAsync(CancellationToken.None);
        try
        {
            foreach (var provider in providers)
                await provider
                    .GetRequiredService<ZLinkLocationAutoConnectHost>()
                    .StartAsync(
                        await provider
                            .GetRequiredService<ZLinkFrameworkRuntime>()
                            .EnsureStartedStateAsync(CancellationToken.None)
                    );

            var clientTransport = client
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .GetClientServerClientRuntime("work");
            try
            {
                await WaitUntilAsync(
                    clientTransport,
                    () =>
                        clientTransport.ReadyCount == 2
                        && clientTransport.AdmissionCompletedCount == 3,
                    TimeSpan.FromSeconds(10)
                );
            }
            catch (TimeoutException exception)
            {
                throw new TimeoutException(clientTransport.AdmissionDiagnostics, exception);
            }
            var route = client.GetRequiredService<IZLinkRouteClient>();
            var selected = new Dictionary<string, int>(StringComparer.Ordinal);
            for (var index = 0; index < 12; index++)
            {
                var reply = await route
                    .RequestToChannel("work", new EchoRequest(index.ToString()))
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async<EchoReply>();
                var server = reply.Value.Split(':', 2)[0];
                selected[server] = selected.GetValueOrDefault(server) + 1;
            }

            Assert.Equal(new[] { "first", "second" }, selected.Keys.Order(StringComparer.Ordinal));
            Assert.Equal(3, selected["first"]);
            Assert.Equal(9, selected["second"]);

            var runtimeOptions = first.GetRequiredService<IZLinkRouteMeshRuntimeOptions>();
            runtimeOptions.Channel("work").Weight = 0;
            Assert.Throws<ZLinkConfigurationException>(() =>
                runtimeOptions.Channel("work").Weight = 10_001
            );
            await WaitUntilAsync(
                clientTransport,
                () => clientTransport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            for (var index = 0; index < 4; index++)
            {
                var reply = await route
                    .RequestToChannel("work", new EchoRequest($"after-{index}"))
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async<EchoReply>();
                Assert.StartsWith("second:", reply.Value);
            }
            var ownerId = first.GetRequiredService<ZLinkLocationRuntime>().OwnerId;
            ZLinkClientServerServerDescriptor? updated = null;
            var updateDeadlineTimeout = TimeSpan.FromSeconds(5);
            var updateDeadlineStarted = Stopwatch.GetTimestamp();
            while (Stopwatch.GetElapsedTime(updateDeadlineStarted) < updateDeadlineTimeout)
            {
                updated = (
                    await store.ListClientServersAsync("work", new ZLinkPageRequest(16))
                ).Items.Single(row => row.OwnerId == ownerId);
                if (updated.Weight == 0)
                    break;
                await Task.Delay(10);
            }
            Assert.Equal(0, updated?.Weight);
        }
        finally
        {
            foreach (var provider in providers.Reverse())
                await provider.GetRequiredService<ZLinkLocationAutoConnectHost>().StopAsync();
            foreach (var provider in providers.Reverse())
                await provider
                    .GetRequiredService<ZLinkFrameworkRuntime>()
                    .StopAsync(CancellationToken.None);
            foreach (var provider in providers.Reverse())
                await provider.GetRequiredService<ZLinkLocationRuntime>().StopAsync();
        }
    }

    [Fact]
    public async Task ManualAndAutomaticIntents_ShareAdmittedServerIdentity()
    {
        var locationProvider = new ZLinkInMemoryProviderLocationStore();
        var store = new ZLinkProviderLocationRepository(locationProvider);
        await using var server = CreateAutomaticServer(locationProvider, "shared");
        await using var client = CreateAutomaticClient(locationProvider);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        var serverLocations = server.GetRequiredService<ZLinkLocationRuntime>();
        var clientLocations = client.GetRequiredService<ZLinkLocationRuntime>();
        var serverDiscovery = server.GetRequiredService<ZLinkLocationAutoConnectHost>();
        var clientDiscovery = client.GetRequiredService<ZLinkLocationAutoConnectHost>();

        await serverLocations.StartAsync(RoutingId.From("shared-server"));
        await clientLocations.StartAsync(RoutingId.From("shared-client"));
        await serverRuntime.StartAsync(CancellationToken.None);
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            await serverDiscovery.StartAsync(
                await serverRuntime.EnsureStartedStateAsync(CancellationToken.None)
            );
            await clientDiscovery.StartAsync(
                await clientRuntime.EnsureStartedStateAsync(CancellationToken.None)
            );

            var descriptor = Assert.Single(
                (await store.ListClientServersAsync("work", new ZLinkPageRequest(16))).Items
            );
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );

            transport.AddManual(descriptor.Endpoint);
            await WaitUntilAsync(
                transport,
                () =>
                    transport.ConnectionIntentCount == 2 && transport.PhysicalConnectionCount == 1,
                TimeSpan.FromSeconds(5)
            );

            transport.RemoveManual(descriptor.Endpoint);
            Assert.Equal(1, transport.ConnectionIntentCount);
            Assert.Equal(1, transport.PhysicalConnectionCount);
            var reply = await client
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new EchoRequest("deduped"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoReply>();
            Assert.Equal("shared:deduped", reply.Value);
        }
        finally
        {
            await clientDiscovery.StopAsync();
            await serverDiscovery.StopAsync();
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
            await clientLocations.StopAsync();
            await serverLocations.StopAsync();
        }
    }

    [Fact]
    public async Task ServerRestart_ReusesRidAndPublishesNewLifecycleIntent()
    {
        var locationProvider = new ZLinkInMemoryProviderLocationStore();
        var store = new ZLinkProviderLocationRepository(locationProvider);
        await using var server = CreateAutomaticServer(locationProvider, "restart");
        await using var client = CreateAutomaticClient(locationProvider);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        var serverLocations = server.GetRequiredService<ZLinkLocationRuntime>();
        var clientLocations = client.GetRequiredService<ZLinkLocationRuntime>();
        var serverDiscovery = server.GetRequiredService<ZLinkLocationAutoConnectHost>();
        var clientDiscovery = client.GetRequiredService<ZLinkLocationAutoConnectHost>();

        await serverLocations.StartAsync(RoutingId.From("restart-owner"));
        await clientLocations.StartAsync(RoutingId.From("restart-client"));
        await serverRuntime.StartAsync(CancellationToken.None);
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            await serverDiscovery.StartAsync(
                await serverRuntime.EnsureStartedStateAsync(CancellationToken.None)
            );
            await clientDiscovery.StartAsync(
                await clientRuntime.EnsureStartedStateAsync(CancellationToken.None)
            );
            var first = Assert.Single(
                (await store.ListClientServersAsync("work", new ZLinkPageRequest(16))).Items
            );
            server
                .GetRequiredService<ZLinkFrameworkRegistration>()
                .Channels["work"]
                .Server!.ListenPort = new Uri(first.Endpoint).Port;
            var clientTransport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                clientTransport,
                () => clientTransport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );

            await serverDiscovery.StopAsync();
            await serverRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StartAsync(CancellationToken.None);
            await serverDiscovery.StartAsync(
                await serverRuntime.EnsureStartedStateAsync(CancellationToken.None)
            );

            var second = Assert.Single(
                (await store.ListClientServersAsync("work", new ZLinkPageRequest(16))).Items
            );
            Assert.Equal(first.ServerRid, second.ServerRid);
            Assert.NotEqual(first.LifecycleGeneration, second.LifecycleGeneration);
            Assert.Equal(first.Endpoint, second.Endpoint);
            Assert.Equal(1UL, second.DescriptorRevision);

            await Task.Delay(TimeSpan.FromSeconds(2));
            await WaitUntilAsync(
                clientTransport,
                () => clientTransport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            var reply = await client
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new EchoRequest("after-restart"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoReply>();
            Assert.Equal("restart:after-restart", reply.Value);
        }
        finally
        {
            await clientDiscovery.StopAsync();
            await serverDiscovery.StopAsync();
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
            await clientLocations.StopAsync();
            await serverLocations.StopAsync();
        }
    }

    private static async Task WaitUntilAsync(
        ZLinkClientServerClientRuntime transport,
        Func<bool> condition,
        TimeSpan timeout
    )
    {
        var startedAt = Stopwatch.GetTimestamp();
        while (true)
        {
            if (condition())
                return;

            var changed = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            void OnStateChanged() => changed.TrySetResult();

            transport.StateChanged += OnStateChanged;
            try
            {
                if (condition())
                    return;

                var remaining = timeout - Stopwatch.GetElapsedTime(startedAt);
                if (remaining <= TimeSpan.Zero)
                {
                    if (condition())
                        return;
                    throw new TimeoutException("ClientServer condition was not reached.");
                }

                try
                {
                    await changed.Task.WaitAsync(remaining);
                }
                catch (TimeoutException)
                {
                    if (condition())
                        return;
                    throw new TimeoutException("ClientServer condition was not reached.");
                }
            }
            finally
            {
                transport.StateChanged -= OnStateChanged;
            }
        }
    }

    private static ZLinkChannelRuntimeBundle GetServerBundle(
        ZLinkFrameworkComponentState state,
        string channelName
    ) =>
        state.ClientServerServerBundles[
            ZLinkChannelName.FromBoundary(channelName, nameof(channelName))
        ];

    [Fact]
    public void ClientServerRegistration_AllowsEachRoleOnceAndRejectsDuplicateRole()
    {
        var unselected = Assert.Throws<ZLinkConfigurationException>(() =>
            new ServiceCollection().AddZLinkFramework(options =>
                options.AddClientServerChannel("work")
            )
        );
        Assert.Contains("at least once", unselected.Message, StringComparison.Ordinal);

        var services = new ServiceCollection();
        services.AddSingleton<EchoProbe>();
        services.AddSingleton(new ServerIdentity("local"));
        services.AddZLinkFramework(options =>
        {
            options.AddClientServerChannel("work").Client().Connect("tcp://127.0.0.1:7001");
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .AddRequestHandler<EchoHandler, EchoRequest, EchoReply>();
        });

        var duplicateClient = Assert.Throws<ZLinkConfigurationException>(() =>
            new ServiceCollection().AddZLinkFramework(options =>
            {
                options.AddClientServerChannel("work").Client().Connect("tcp://127.0.0.1:7001");
                options.AddClientServerChannel("work").Client().Connect("tcp://127.0.0.1:7002");
            })
        );
        Assert.Contains(
            "role 'Client' is already registered",
            duplicateClient.Message,
            StringComparison.Ordinal
        );

        var duplicateServer = Assert.Throws<ZLinkConfigurationException>(() =>
            new ServiceCollection().AddZLinkFramework(options =>
            {
                options
                    .AddClientServerChannel("work")
                    .Server()
                    .Listen(0)
                    .AddRequestHandler<EchoHandler, EchoRequest, EchoReply>();
                options.AddClientServerChannel("work").Server();
            })
        );
        Assert.Contains(
            "role 'Server' is already registered",
            duplicateServer.Message,
            StringComparison.Ordinal
        );
    }

    [Fact]
    public void ClientServerRegistration_AllowsDifferentNamesAndRejectsRouteMeshCollision()
    {
        var services = new ServiceCollection();
        services.AddSingleton<EchoProbe>();
        services.AddSingleton(new ServerIdentity("local"));
        services.AddZLinkFramework(options =>
        {
            options.AddClientServerChannel("orders").Client().Connect("tcp://127.0.0.1:7001");
            options.AddClientServerChannel("billing").Client().Connect("tcp://127.0.0.1:7002");
            options
                .AddClientServerChannel("orders-server")
                .Server()
                .Listen(0)
                .AddRequestHandler<EchoHandler, EchoRequest, EchoReply>();
            options
                .AddClientServerChannel("billing-server")
                .Server()
                .Listen(0)
                .AddRequestHandler<EchoHandler, EchoRequest, EchoReply>();
        });

        var collision = Assert.Throws<ZLinkConfigurationException>(() =>
            new ServiceCollection().AddZLinkFramework(options =>
            {
                options.AddRouteMesh("mesh").Listen("tcp://127.0.0.1:0").Channel("orders").Server();
                options.AddClientServerChannel("orders").Client().Connect("tcp://127.0.0.1:7001");
            })
        );
        Assert.Contains(
            "registered on both RouteMesh and ClientServer physical paths",
            collision.Message,
            StringComparison.Ordinal
        );
    }

    [Fact]
    public async Task AutomaticClient_IncludesSameProcessServerWithoutLocalPreferenceOrBypass()
    {
        using var flowListener = new TestHostMessageFlowListener(
            Path.Combine(
                Environment.GetEnvironmentVariable("ZLINK_TEST_FLOW_DIRECTORY")
                    ?? Zlink.Framework.Tests.Common.FrameworkTestEnvironment.CreateTestLogDirectory(
                        "same-process-server"
                    ),
                "same-process-server.flow"
            )
        );
        var locationProvider = new ZLinkInMemoryProviderLocationStore();
        await using var local = CreateAutomaticClientAndServer(locationProvider, "local");
        await using var remote = CreateAutomaticServer(locationProvider, "remote");
        var providers = new[] { local, remote };

        foreach (var provider in providers)
            provider
                .GetRequiredService<ZLinkFrameworkRegistration>()
                .DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);

        foreach (var provider in providers)
            await provider
                .GetRequiredService<ZLinkLocationRuntime>()
                .StartAsync(RoutingId.From(Guid.NewGuid().ToString("N")));
        foreach (var provider in providers)
            await provider
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .StartAsync(CancellationToken.None);

        try
        {
            foreach (var provider in providers)
                await provider
                    .GetRequiredService<ZLinkLocationAutoConnectHost>()
                    .StartAsync(
                        await provider
                            .GetRequiredService<ZLinkFrameworkRuntime>()
                            .EnsureStartedStateAsync(CancellationToken.None)
                    );

            var transport = local
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 2,
                TimeSpan.FromSeconds(10)
            );
            var buildsBeforeCalls = transport.ReadySelectionPlanBuildCount;

            var route = local.GetRequiredService<IZLinkRouteClient>();
            var selected = new HashSet<string>(StringComparer.Ordinal);
            for (var index = 0; index < 12; index++)
            {
                var reply = await route
                    .RequestToChannel("work", new EchoRequest(index.ToString()))
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async<EchoReply>();
                selected.Add(reply.Value.Split(':', 2)[0]);
            }

            Assert.Equal(
                new[] { "local", "remote" },
                selected.OrderBy(static value => value, StringComparer.Ordinal)
            );
            Assert.Equal(buildsBeforeCalls, transport.ReadySelectionPlanBuildCount);

            Assert.True(
                await local.GetRequiredService<ZLinkLocationAutoConnectHost>().MarkDrainingAsync()
            );
            await WaitUntilAsync(
                transport,
                // Connection readiness is published before the client lane
                // finishes rebuilding its selection plan. Observe both changes.
                () =>
                    transport.ReadyCount == 1
                    && transport.ReadySelectionPlanBuildCount > buildsBeforeCalls,
                TimeSpan.FromSeconds(5)
            );
            var buildsAfterCandidateChange = transport.ReadySelectionPlanBuildCount;
            var afterDrain = await route
                .RequestToChannel("work", new EchoRequest("after-drain"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoReply>();
            Assert.Equal("remote:after-drain", afterDrain.Value);
            Assert.Equal(buildsAfterCandidateChange, transport.ReadySelectionPlanBuildCount);
        }
        finally
        {
            foreach (var provider in providers.Reverse())
                await provider.GetRequiredService<ZLinkLocationAutoConnectHost>().StopAsync();
            foreach (var provider in providers.Reverse())
                await provider
                    .GetRequiredService<ZLinkFrameworkRuntime>()
                    .StopAsync(CancellationToken.None);
            foreach (var provider in providers.Reverse())
                await provider.GetRequiredService<ZLinkLocationRuntime>().StopAsync();
        }
    }

    [Fact]
    public async Task AutomaticClient_ExcludesSameProcessZeroWeightServer()
    {
        var locationProvider = new ZLinkInMemoryProviderLocationStore();
        var store = new ZLinkProviderLocationRepository(locationProvider);
        await using var local = CreateAutomaticClientAndServer(
            locationProvider,
            "local",
            weight: 0
        );
        await using var remote = CreateAutomaticServer(locationProvider, "remote");
        var providers = new[] { local, remote };

        foreach (var provider in providers)
            await provider
                .GetRequiredService<ZLinkLocationRuntime>()
                .StartAsync(RoutingId.From(Guid.NewGuid().ToString("N")));
        foreach (var provider in providers)
            await provider
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .StartAsync(CancellationToken.None);

        try
        {
            foreach (var provider in providers)
                await provider
                    .GetRequiredService<ZLinkLocationAutoConnectHost>()
                    .StartAsync(
                        await provider
                            .GetRequiredService<ZLinkFrameworkRuntime>()
                            .EnsureStartedStateAsync(CancellationToken.None)
                    );

            var transport = local
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1 && transport.AdmissionCompletedCount == 2,
                TimeSpan.FromSeconds(10)
            );

            var reply = await local
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new EchoRequest("weighted"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoReply>();
            Assert.Equal("remote:weighted", reply.Value);
        }
        finally
        {
            foreach (var provider in providers.Reverse())
                await provider.GetRequiredService<ZLinkLocationAutoConnectHost>().StopAsync();
            foreach (var provider in providers.Reverse())
                await provider
                    .GetRequiredService<ZLinkFrameworkRuntime>()
                    .StopAsync(CancellationToken.None);
            foreach (var provider in providers.Reverse())
                await provider.GetRequiredService<ZLinkLocationRuntime>().StopAsync();
        }
    }

    [Theory]
    [InlineData("", false)]
    [InlineData("5A4D010500000000000000000B", true)]
    [InlineData("2A", false)]
    [InlineData("2A0208", false)]
    [InlineData("2A020800", false)]
    [InlineData("0A1E0801121A12180A160A140A04776F726B10021A0764656661756C74208020", false)]
    public void ClientServerControlProtocol_RejectsMalformedOrLegacyRecords(string hex, bool legacy)
    {
        var bytes = Convert.FromHexString(hex);
        using var head = legacy
            ? Message.From(bytes)
            : ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, bytes);
        Assert.False(ZLinkClientServerControlProtocol.TryDecodeRecord([head], out _));
        Assert.Equal(
            bytes,
            legacy ? head.ToArray() : RawMeshPeerAdmission.ServiceHead([head]).ToArray()
        );
        Assert.False(ZLinkClientServerControlProtocol.TryDecodeRecord([], out _));
    }

    // d66ae report.md:55-80 measured up to 216 B for valid records and
    // 1,016 B for malformed records, including protobuf exceptions.
    private const int ValidControlAllocationLimit = 256;
    private const int InvalidControlAllocationLimit = 1024;

    [Theory]
    [InlineData("", 0, false)]
    [InlineData("2A", 1, false)]
    [InlineData("2A02", 2, false)]
    [InlineData("2A0208", 3, false)]
    [InlineData("000000", 3, false)]
    [InlineData("", 1024, false)]
    [InlineData("", 4096, false)]
    [InlineData("2A02080B", 1024, true)]
    [InlineData("2A02080B", 4096, true)]
    [InlineData("2A02080B", 4, true)]
    [InlineData("5A4D010500000000000000000B", 13, false)]
    public void ClientServerControlClassification_StaysWithinAllocationBudget(
        string hex,
        int length,
        bool expected
    )
    {
        var prefix = Convert.FromHexString(hex);
        var bytes = new byte[length];
        prefix.CopyTo(bytes, 0);
        if (expected && length > prefix.Length)
        {
            // Keep the original size coverage using an accepted protobuf unknown field.
            const int unusedFieldNumber = 1000;
            var unknownLength = length - prefix.Length - 4;
            using var output = new MemoryStream(bytes) { Position = prefix.Length };
            using var encoded = new CodedOutputStream(output, leaveOpen: true);
            encoded.WriteTag(unusedFieldNumber, WireFormat.WireType.LengthDelimited);
            encoded.WriteBytes(ByteString.CopyFrom(new byte[unknownLength]));
            encoded.Flush();
            Assert.Equal(length, output.Position);
        }
        using var head = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, bytes);
        IReadOnlyList<Message> parts = [head];
        const int iterations = 1000;
        var matches = 0;
        var allocated = PerCallAllocation.MinWindow(
            _ =>
            {
                var decoded = ZLinkClientServerControlProtocol.TryDecodeRecord(
                    parts,
                    out var record
                );
                if (expected ? decoded && record.LivenessProbe?.ProbeId == 11 : !decoded)
                    matches++;
            },
            iterations,
            beforeWindow: _ => matches = 0
        );

        Assert.Equal(iterations, matches);
        Assert.True(RawMeshPeerAdmission.ServiceHead(parts).SequenceEqual(bytes));
        Assert.False(ZLinkClientServerControlProtocol.TryDecodeRecord([], out _));
        var limit = expected ? ValidControlAllocationLimit : InvalidControlAllocationLimit;
        Assert.InRange(allocated, 0, (long)limit * iterations);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ClientServerControlReaders_StayWithinAllocationBudget(bool valid)
    {
        // Independent protobuf vectors. The invalid variants keep framing intact
        // and omit the required nonzero semantics.
        using var probe = Message.From(
            Convert.FromHexString(valid ? "01000000042A02080B" : "01000000042A020800")
        );
        using var ack = Message.From(
            Convert.FromHexString(valid ? "01000000043202080B" : "010000000432020800")
        );
        using var reject = Message.From(
            Convert.FromHexString(valid ? "01000000041A020802" : "01000000041A020800")
        );
        IReadOnlyList<Message> probes = [probe];
        IReadOnlyList<Message> acks = [ack];
        IReadOnlyList<Message> rejects = [reject];
        const int iterations = 1000;
        var matches = 0;
        var allocated = PerCallAllocation.MinWindow(
            _ =>
            {
                if (
                    ZLinkClientServerControlProtocol.TryDecodeRecord(probes, out var probeRecord)
                    && probeRecord.LivenessProbe?.ProbeId == 11
                )
                    matches++;
                if (
                    ZLinkClientServerControlProtocol.TryDecodeRecord(acks, out var ackRecord)
                    && ackRecord.LivenessAck?.ProbeId == 11
                )
                    matches++;
                if (
                    ZLinkClientServerControlProtocol.TryDecodeRecord(rejects, out var rejectRecord)
                    && rejectRecord.Reject?.Reason == Pb.RejectReason.ProtocolVersionUnsupported
                )
                    matches++;
            },
            iterations,
            beforeWindow: _ => matches = 0
        );

        Assert.Equal(valid ? iterations * 3 : 0, matches);
        var limit = valid ? ValidControlAllocationLimit : InvalidControlAllocationLimit;
        Assert.InRange(allocated, 0, (long)limit * iterations);
    }

    [Fact]
    public void ClientServerControlProtocol_RejectsAnExtraFrameWithoutCopyingPayload()
    {
        using var probe = ZLinkClientServerControlProtocol.EncodeLivenessProbe(11);
        using var payload = Message.Allocate(1024 * 1024);
        IReadOnlyList<Message> parts = [probe, payload];
        for (var index = 0; index < 128; index++)
            Assert.False(ZLinkClientServerControlProtocol.TryDecodeRecord(parts, out _));

        const int iterations = 16;
        var allocated = PerCallAllocation.MinWindow(
            _iteration => ZLinkClientServerControlProtocol.TryDecodeRecord(parts, out _),
            iterations
        );
        Assert.InRange(allocated, 0, (long)InvalidControlAllocationLimit * iterations);
    }

    [Fact]
    public void ClientServerControlProtocol_UsesExactBinaryAdmissionRecords()
    {
        using var hello = ZLinkClientServerControlProtocol.EncodeHello(
            new ZLinkClientServerControlProtocol.Hello("work", "plaintext", 4096)
        );
        Assert.Equal(
            "01000000200A1E0802121A12180A160A140A04776F726B10021A0764656661756C74208020",
            Convert.ToHexString(hello.AsReadOnlyMemory().Span)
        );
        Assert.True(ClientServerControlProbe.TryDecodeHello([hello], out var decodedHello));
        Assert.Equal("work", decodedHello!.ChannelName);
        Assert.Equal("default", decodedHello.SecurityIdentity);
        Assert.Equal(4096U, decodedHello.NormalizedEffectiveMaxMessageBytes);
        Assert.True(
            ZLinkClientServerControlProtocol.SecurityIdentityMatches("plaintext", "default")
        );
        Assert.False(
            ZLinkClientServerControlProtocol.SecurityIdentityMatches(
                "authenticated-client",
                "default"
            )
        );

        using var admit = ZLinkClientServerControlProtocol.EncodeAdmission(
            new ZLinkClientServerControlProtocol.Admission(
                "work",
                RoutingId.From("server-a"),
                3,
                7,
                75,
                ZLinkFrameworkRuntimeState.Serving,
                "plaintext",
                4096,
                "tcp://127.0.0.1:7002"
            )
        );
        Assert.True(ClientServerControlProbe.TryDecodeAdmission([admit], out var decodedAdmission));
        Assert.Equal(RoutingId.From("server-a"), decodedAdmission!.ServerRid);
        Assert.Equal(3UL, decodedAdmission.LifecycleGeneration);
        Assert.Equal(7UL, decodedAdmission.DescriptorRevision);
        Assert.Equal(75, decodedAdmission.Weight);
        Assert.Equal("default", decodedAdmission.SecurityIdentity);
        Assert.Equal("tcp://127.0.0.1:7002", decodedAdmission.AdvertisedEndpoint);

        using var update = ZLinkClientServerControlProtocol.EncodeUpdate(
            decodedAdmission with
            {
                DescriptorRevision = 8,
                Weight = 0,
                State = ZLinkFrameworkRuntimeState.Draining,
            }
        );
        Assert.True(ClientServerControlProbe.TryDecodeUpdate([update], out var decodedUpdate));
        Assert.Equal(8UL, decodedUpdate!.DescriptorRevision);
        Assert.Equal(0, decodedUpdate.Weight);
        Assert.Equal(ZLinkFrameworkRuntimeState.Draining, decodedUpdate.State);

        using var probe = ZLinkClientServerControlProtocol.EncodeLivenessProbe(11);
        Assert.Equal("01000000042A02080B", Convert.ToHexString(probe.AsReadOnlyMemory().Span));
        Assert.True(ClientServerControlProbe.TryDecodeLivenessProbe([probe], out var probeId));
        Assert.Equal(11UL, probeId);

        using var ack = ZLinkClientServerControlProtocol.EncodeLivenessAck(11);
        Assert.Equal("01000000043202080B", Convert.ToHexString(ack.AsReadOnlyMemory().Span));
        Assert.True(ClientServerControlProbe.TryDecodeLivenessAck([ack], out var ackId));
        Assert.Equal(11UL, ackId);

        using var reject = ZLinkClientServerControlProtocol.EncodeReject(
            Pb.RejectReason.ProtocolVersionUnsupported
        );
        Assert.Equal("01000000041A020802", Convert.ToHexString(reject.AsReadOnlyMemory().Span));
        Assert.True(ClientServerControlProbe.TryDecodeReject([reject], out var reason));
        Assert.Equal(Pb.RejectReason.ProtocolVersionUnsupported, reason);
    }

    [Fact]
    public void ClientServerControlProtocol_AdmissionDecode_NormalizesAdvertisedEndpoint()
    {
        // The advertised endpoint is accepted from the wire (a peer,
        // potentially another language or an older build). Notation is
        // normalized once at the point it is accepted so downstream Ordinal
        // comparisons (e.g. against the client's expected endpoint from the
        // location store) cannot fail on notation alone.
        using var admit = ZLinkClientServerControlProtocol.EncodeAdmission(
            new ZLinkClientServerControlProtocol.Admission(
                "work",
                RoutingId.From("server-notation"),
                1,
                1,
                100,
                ZLinkFrameworkRuntimeState.Serving,
                "plaintext",
                4096,
                "TCP://Host.Example.com:0443/"
            )
        );

        Assert.True(ClientServerControlProbe.TryDecodeAdmission([admit], out var decoded));
        Assert.Equal("tcp://host.example.com:443", decoded!.AdvertisedEndpoint);
    }

    [Fact]
    public async Task AutomaticClient_AdmitsDespiteAdvertisedEndpointNotationDifferingFromExpected()
    {
        // Pin for ZLinkClientServerClientRuntime.ApplyAdmission's hard-reject
        // branch: it does a raw Ordinal compare between admission
        // .AdvertisedEndpoint (decoded off the wire) and expected.Endpoint
        // (the automatic descriptor, e.g. sourced from the location store).
        // Drive the wire directly with a raw router so the two values can be
        // given different (but equivalent) notation while every other
        // admission field matches exactly -- isolating endpoint notation as
        // the only variable. Before ZLinkClientServerControlProtocol's
        // decode-side normalization existed, this made the client set
        // _rejected = true forever (a hard connection failure, not a silent
        // no-op).
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = CreateClientServerRouter(context);
        var serverRid = RoutingId.From("notation-server");
        router.SetRoutingId(serverRid);
        router.Bind("tcp://127.0.0.1:0");
        var endpoint = router.Options.LastEndpoint;
        var port = new Uri(endpoint).Port;

        var locationProvider = new ZLinkInMemoryProviderLocationStore();
        await using var client = CreateAutomaticClient(locationProvider);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            var expected = new ZLinkClientServerServerDescriptor(
                "work",
                serverRid,
                LifecycleGeneration: 1,
                DescriptorRevision: 1,
                endpoint, // canonical, dialable -- what the client connects to
                Weight: 100,
                ZLinkFrameworkRuntimeState.Serving,
                SecurityIdentity: "plaintext",
                OwnerId: "test-owner",
                LeaseGeneration: 1,
                UpdatedAt: default
            );
            await transport.ReplaceAutomaticAsync([expected]);

            using var hello = await PollReceivedAsync(
                storage => TryReceive(router, storage),
                TimeSpan.FromSeconds(5)
            );
            Assert.True(ClientServerControlProbe.TryDecodeHello(hello.Parts, out _));

            // Same physical target as `endpoint`, but different (equivalent)
            // notation: uppercase scheme, leading-zero port, trailing slash.
            var mismatchedNotation = $"TCP://127.0.0.1:0{port}/";
            var admission = ZLinkClientServerControlProtocol.EncodeAdmission(
                new ZLinkClientServerControlProtocol.Admission(
                    "work",
                    serverRid,
                    1,
                    1,
                    100,
                    ZLinkFrameworkRuntimeState.Serving,
                    "plaintext",
                    1024 * 1024,
                    mismatchedNotation
                )
            );
            hello.Reply().Message(admission).Submit();

            try
            {
                await WaitUntilAsync(
                    transport,
                    () => transport.ReadyCount == 1,
                    TimeSpan.FromSeconds(5)
                );
            }
            catch (TimeoutException exception)
            {
                throw new TimeoutException(transport.AdmissionDiagnostics, exception);
            }
            Assert.Equal(1, transport.ReadyCount);
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task AutomaticClient_AdmitsDespiteLocationStoreEndpointNotationDifference()
    {
        // Pin for row-intake normalization
        // (ZLinkClientServerDiscovery.ClientLoop.ListAllAsync):
        // a Location Store row written with different (but equivalent)
        // endpoint notation than the server's own canonical value must still
        // be usable as a dial target and match the server's live wire
        // admission once normalized on read.
        var locationProvider = new ZLinkInMemoryProviderLocationStore();
        var store = new ZLinkProviderLocationRepository(locationProvider);
        await using var server = CreateAutomaticServer(locationProvider, "notation");
        await using var client = CreateAutomaticClient(locationProvider);
        var serverLocations = server.GetRequiredService<ZLinkLocationRuntime>();
        var clientLocations = client.GetRequiredService<ZLinkLocationRuntime>();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        var serverDiscovery = server.GetRequiredService<ZLinkLocationAutoConnectHost>();
        var clientDiscovery = client.GetRequiredService<ZLinkLocationAutoConnectHost>();

        await serverLocations.StartAsync(RoutingId.From("notation-owner"));
        await clientLocations.StartAsync(RoutingId.From("notation-client"));
        await serverRuntime.StartAsync(CancellationToken.None);
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            await serverDiscovery.StartAsync(
                await serverRuntime.EnsureStartedStateAsync(CancellationToken.None)
            );
            var actual = Assert.Single(
                (await store.ListClientServersAsync("work", new ZLinkPageRequest(16))).Items
            );
            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                await store.RemoveClientServerAsync(
                    new ZLinkClientServerServerDescriptorKey(actual.ChannelName, actual.ServerRid),
                    serverLocations.OwnerToken
                )
            );

            // Same physical target, different (but equivalent) notation:
            // uppercase scheme, leading-zero port, trailing slash. The
            // server still binds and admits using its own canonical value.
            var mismatchedNotation =
                "TCP://"
                + new Uri(actual.Endpoint, UriKind.Absolute).Host
                + ":0"
                + new Uri(actual.Endpoint, UriKind.Absolute).Port
                + "/";
            var forged = actual with { Endpoint = mismatchedNotation };
            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                (
                    await store.UpdateClientServerAsync(forged, ZLinkLocationWriteIntent.NewClaim)
                ).Status
            );

            await clientDiscovery.StartAsync(
                await clientRuntime.EnsureStartedStateAsync(CancellationToken.None)
            );
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            try
            {
                await WaitUntilAsync(
                    transport,
                    () => transport.ReadyCount == 1,
                    TimeSpan.FromSeconds(5)
                );
            }
            catch (TimeoutException exception)
            {
                throw new TimeoutException(
                    $"forged={forged.Endpoint} {transport.AdmissionDiagnostics}",
                    exception
                );
            }
            Assert.Equal(1, transport.ReadyCount);

            var reply = await client
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new EchoRequest("notation"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoReply>();
            Assert.Equal("notation:notation", reply.Value);
        }
        finally
        {
            await clientDiscovery.StopAsync();
            await serverDiscovery.StopAsync();
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
            await clientLocations.StopAsync();
            await serverLocations.StopAsync();
        }
    }

    [Fact]
    public async Task BindingSockets_DeliverUnsolicitedLivenessProbe()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var router = context.CreateRouterSocket();
        await using var dealer = context.CreateDealerSocket();
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        poller.Add(dealer, PollEventFlags.PollCompletion, 1);
        poller.Add(router, PollEventFlags.PollCompletion, 2);
        var endpoint = $"inproc://liveness-probe-{Guid.NewGuid():N}";
        dealer.SetRoutingId(RoutingId.From("probe-client"));
        router.Bind(endpoint);
        dealer.Connect(endpoint);

        var hello = ZLinkClientServerControlProtocol.EncodeHello(
            new ZLinkClientServerControlProtocol.Hello("work", "plaintext", 4096)
        );
        var admissionTask = dealer
            .Request()
            .Message(hello)
            .Timeout(TimeSpan.FromSeconds(2))
            .Async(CancellationToken.None)
            .Reply;
        using var inbound = await PollReceivedAsync(
            storage => router.Recv(storage, RecvFlags.DontWait),
            TimeSpan.FromSeconds(2)
        );
        var sourceRid = Assert.IsType<RoutingId>(inbound.RoutingId);
        var replyToken = Assert.IsType<ReplyToken>(inbound.ReplyToken);
        var admit = ZLinkClientServerControlProtocol.EncodeAdmission(
            new ZLinkClientServerControlProtocol.Admission(
                "work",
                RoutingId.From("probe-server"),
                1,
                1,
                100,
                ZLinkFrameworkRuntimeState.Serving,
                "plaintext",
                4096,
                endpoint
            )
        );
        router.Reply(sourceRid, replyToken).Message(admit).Submit();
        var events = new PollEvent[2];
        Assert.True(poller.Wait(events, TimeSpan.FromSeconds(2)) > 0);
        ZLinkMessageParts.DisposeAll(await admissionTask);

        var probe = ZLinkClientServerControlProtocol.EncodeLivenessProbe(17);
        var probeAdmission = router
            .Send(sourceRid)
            .Message(probe)
            .Async(CancellationToken.None)
            .Admitted;
        if (!probeAdmission.IsCompleted)
            Assert.True(poller.Wait(events, TimeSpan.FromSeconds(2)) > 0);
        await probeAdmission;
        using var delivered = await PollReceivedAsync(
            storage => dealer.Recv(storage, RecvFlags.DontWait),
            TimeSpan.FromSeconds(2)
        );
        Assert.True(
            ClientServerControlProbe.TryDecodeLivenessProbe(delivered.Parts, out var probeId)
        );
        Assert.Equal(17UL, probeId);
    }

    [Fact]
    public async Task AdmissionReply_ProgressesBehindAPushedUpdate()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = CreateClientServerRouter(context);
        router.Bind("tcp://127.0.0.1:0");
        var endpoint = router.Options.LastEndpoint;
        await using var client = CreateClient(endpoint);
        var runtime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var transport = runtime.GetClientServerClientRuntime("work");
            using var hello = await PollReceivedAsync(
                storage => TryReceive(router, storage),
                TimeSpan.FromSeconds(5)
            );
            Assert.True(ClientServerControlProbe.TryDecodeHello(hello.Parts, out _));
            var clientRid =
                hello.RoutingId ?? throw new InvalidOperationException("missing client routing id");
            using var update = ZLinkClientServerControlProtocol.EncodeUpdate(
                new ZLinkClientServerControlProtocol.Admission(
                    "work",
                    RoutingId.From("manual-server"),
                    1,
                    1,
                    100,
                    ZLinkFrameworkRuntimeState.Serving,
                    "plaintext",
                    1024 * 1024,
                    endpoint
                )
            );
            await router.Send(clientRid).Message(update).Async(CancellationToken.None).Admitted;
            ReplyAdmission(router, hello, endpoint);

            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            Assert.Equal(1, transport.PhysicalConnectionCount);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task RequestedLivenessProbe_RepliesAndProcessesFollowingUpdate()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = CreateClientServerRouter(context);
        router.Bind("tcp://127.0.0.1:0");
        var endpoint = router.Options.LastEndpoint;
        await using var client = CreateClient(endpoint);
        var runtime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var transport = runtime.GetClientServerClientRuntime("work");
            using var hello = await PollReceivedAsync(
                storage => TryReceive(router, storage),
                TimeSpan.FromSeconds(5)
            );
            Assert.True(ClientServerControlProbe.TryDecodeHello(hello.Parts, out _));
            ReplyAdmission(router, hello, endpoint);
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            await ReceiveAdmissionProbeAsync(router);

            var clientRid =
                hello.RoutingId ?? throw new InvalidOperationException("missing client routing id");
            using var probe = ZLinkClientServerControlProtocol.EncodeLivenessProbe(17);
            await router.Send(clientRid).Message(probe).Async(CancellationToken.None).Admitted;
            using var reply = await PollReceivedAsync(
                storage => TryReceive(router, storage),
                TimeSpan.FromSeconds(3)
            );
            Assert.True(
                ClientServerControlProbe.TryDecodeLivenessAck(reply.Parts, out var probeId)
            );
            Assert.Equal(17UL, probeId);

            using var draining = ZLinkClientServerControlProtocol.EncodeUpdate(
                new ZLinkClientServerControlProtocol.Admission(
                    "work",
                    RoutingId.From("manual-server"),
                    1,
                    2,
                    0,
                    ZLinkFrameworkRuntimeState.Draining,
                    "plaintext",
                    1024 * 1024,
                    endpoint
                )
            );
            await router.Send(clientRid).Message(draining).Async(CancellationToken.None).Admitted;
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 0,
                TimeSpan.FromSeconds(3)
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task LivenessWithoutAcks_ProbesEveryFiveSecondsAndExpiresAtFifteenSeconds()
    {
        var time = new ControllableTimeProvider();
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = CreateClientServerRouter(context);
        router.Bind("tcp://127.0.0.1:0");
        var endpoint = router.Options.LastEndpoint;
        await using var client = CreateClient(endpoint, timeProvider: time);
        var runtime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var transport = runtime.GetClientServerClientRuntime("work");
            using var hello = await PollReceivedAsync(
                storage => TryReceive(router, storage),
                TimeSpan.FromSeconds(5)
            );
            ReplyAdmission(router, hello, endpoint);
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );

            // Transport liveness §3: the first request is sent at admission (T=0).
            using var admissionProbe = await PollReceivedAsync(
                storage => TryReceive(router, storage),
                TimeSpan.FromSeconds(5)
            );
            Assert.True(
                ClientServerControlProbe.TryDecodeLivenessProbe(
                    admissionProbe.Parts,
                    out var admissionProbeId
                )
            );
            Assert.NotNull(admissionProbe.ReplyToken);
            Assert.NotEqual(0UL, admissionProbeId);

            time.AdvanceMonotonic(TimeSpan.FromSeconds(5));
            using var first = await PollReceivedAsync(
                storage => TryReceive(router, storage),
                TimeSpan.FromSeconds(5)
            );
            Assert.True(
                ClientServerControlProbe.TryDecodeLivenessProbe(first.Parts, out var firstId)
            );
            Assert.NotNull(first.ReplyToken);
            Assert.NotEqual(0UL, firstId);
            Assert.Equal(admissionProbeId, firstId);

            time.AdvanceMonotonic(TimeSpan.FromSeconds(5));
            using var second = await PollReceivedAsync(
                storage => TryReceive(router, storage),
                TimeSpan.FromSeconds(5)
            );
            Assert.True(
                ClientServerControlProbe.TryDecodeLivenessProbe(second.Parts, out var secondId)
            );
            Assert.NotNull(second.ReplyToken);
            Assert.Equal(firstId, secondId);
            Assert.Equal(1, transport.ReadyCount);

            time.AdvanceMonotonic(TimeSpan.FromSeconds(5));
            try
            {
                await WaitUntilAsync(
                    transport,
                    () => transport.ReadyCount == 0,
                    TimeSpan.FromSeconds(5)
                );
            }
            catch (TimeoutException exception)
            {
                throw new TimeoutException(
                    $"elapsed={time.GetElapsedTime(0)}; sent={transport.SentLivenessProbeCount}; "
                        + $"acks={transport.LivenessAckCount}; {transport.AdmissionDiagnostics}",
                    exception
                );
            }
            Assert.Equal(0, transport.LivenessAckCount);
            Assert.Equal(3, transport.SentLivenessProbeCount);

            // The expired deadline ends only the logical admission. The
            // connect intent stays with Core, so the next Hello uses the same
            // selected route instead of a reconnected one.
            while (true)
            {
                using var next = await PollReceivedAsync(
                    storage => TryReceive(router, storage),
                    TimeSpan.FromSeconds(5)
                );
                if (!ClientServerControlProbe.TryDecodeHello(next.Parts, out _))
                    continue;
                Assert.NotEqual(0UL, hello.RouteGeneration);
                Assert.Equal(hello.RouteGeneration, next.RouteGeneration);
                break;
            }
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task LivenessDelayedAcks_DoNotShiftTheFiveSecondProbeCadence()
    {
        var time = new ControllableTimeProvider();
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = CreateClientServerRouter(context);
        router.Bind("tcp://127.0.0.1:0");
        var endpoint = router.Options.LastEndpoint;
        await using var client = CreateClient(endpoint, timeProvider: time);
        var runtime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var transport = runtime.GetClientServerClientRuntime("work");
            using var hello = await PollReceivedAsync(
                storage => TryReceive(router, storage),
                TimeSpan.FromSeconds(5)
            );
            ReplyAdmission(router, hello, endpoint);
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            var previousId = await ReceiveAdmissionProbeAsync(router);
            await WaitUntilAsync(
                transport,
                () => transport.LivenessAckCount == 1,
                TimeSpan.FromSeconds(1)
            );

            for (var index = 0; index < 3; index++)
            {
                time.AdvanceMonotonic(TimeSpan.FromSeconds(5));
                using var probe = await PollReceivedAsync(
                    storage => TryReceive(router, storage),
                    TimeSpan.FromSeconds(5)
                );
                Assert.True(
                    ClientServerControlProbe.TryDecodeLivenessProbe(probe.Parts, out var probeId)
                );
                Assert.NotEqual(previousId, probeId);
                Assert.NotEqual(0UL, probeId);
                Assert.NotNull(probe.ReplyToken);
                Assert.Equal(1, transport.ReadyCount);

                using var ack = ZLinkClientServerControlProtocol.EncodeLivenessAck(probeId);
                probe.Reply().Message(ack).Submit();
                var expectedAcks = index + 2;
                await WaitUntilAsync(
                    transport,
                    () => transport.LivenessAckCount == expectedAcks,
                    TimeSpan.FromSeconds(1)
                );
                previousId = probeId;
            }
            Assert.Equal(1, transport.ReadyCount);
            Assert.Equal(4, transport.SentLivenessProbeCount);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private static async Task<Received> PollReceivedAsync(
        Func<Received, bool> receive,
        TimeSpan timeout
    )
    {
        var received = Received.Create();
        try
        {
            var deadlineStarted = Stopwatch.GetTimestamp();
            while (Stopwatch.GetElapsedTime(deadlineStarted) < timeout)
            {
                if (receive(received))
                    return received;
                await Task.Delay(5);
            }
            throw new TimeoutException("Expected raw record was not received.");
        }
        catch
        {
            received.Dispose();
            throw;
        }
    }

    [Fact]
    public async Task AutomaticClient_RejectsDescriptorWhoseAdmissionIdentityDoesNotMatch()
    {
        var locationProvider = new ZLinkInMemoryProviderLocationStore();
        var store = new ZLinkProviderLocationRepository(locationProvider);
        await using var server = CreateAutomaticServer(locationProvider, "identity");
        await using var client = CreateAutomaticClient(locationProvider);
        var serverLocations = server.GetRequiredService<ZLinkLocationRuntime>();
        var clientLocations = client.GetRequiredService<ZLinkLocationRuntime>();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        var serverDiscovery = server.GetRequiredService<ZLinkLocationAutoConnectHost>();
        var clientDiscovery = client.GetRequiredService<ZLinkLocationAutoConnectHost>();

        await serverLocations.StartAsync(RoutingId.From("identity-owner"));
        await clientLocations.StartAsync(RoutingId.From("identity-client"));
        await serverRuntime.StartAsync(CancellationToken.None);
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            await serverDiscovery.StartAsync(
                await serverRuntime.EnsureStartedStateAsync(CancellationToken.None)
            );
            var actual = Assert.Single(
                (await store.ListClientServersAsync("work", new ZLinkPageRequest(16))).Items
            );
            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                await store.RemoveClientServerAsync(
                    new ZLinkClientServerServerDescriptorKey(actual.ChannelName, actual.ServerRid),
                    serverLocations.OwnerToken
                )
            );
            var forged = actual with
            {
                LifecycleGeneration = actual.LifecycleGeneration + 1,
                DescriptorRevision = 1,
                SecurityIdentity = "forged-security",
            };
            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                (
                    await store.UpdateClientServerAsync(forged, ZLinkLocationWriteIntent.NewClaim)
                ).Status
            );

            await clientDiscovery.StartAsync(
                await clientRuntime.EnsureStartedStateAsync(CancellationToken.None)
            );
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                transport,
                () => transport.AdmissionCompletedCount == 1,
                TimeSpan.FromSeconds(5)
            );
            Assert.Equal(0, transport.ReadyCount);
        }
        finally
        {
            await clientDiscovery.StopAsync();
            await serverDiscovery.StopAsync();
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
            await clientLocations.StopAsync();
            await serverLocations.StopAsync();
        }
    }

    [Fact]
    public async Task AdmissionTimeout_RetriesOnSamePhysicalConnectionAndBecomesReady()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = CreateClientServerRouter(context);
        router.Bind("tcp://127.0.0.1:0");
        var endpoint = router.Options.LastEndpoint;
        await using var client = CreateClient(endpoint);
        var runtime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var transport = runtime.GetClientServerClientRuntime("work");
            RoutingId clientRid;
            using (
                var firstHello = await PollReceivedAsync(
                    storage => TryReceive(router, storage),
                    TimeSpan.FromSeconds(5)
                )
            )
            {
                Assert.True(ClientServerControlProbe.TryDecodeHello(firstHello.Parts, out _));
                clientRid =
                    firstHello.RoutingId
                    ?? throw new InvalidOperationException("missing client routing id");
            }

            using var secondHello = await PollReceivedAsync(
                storage => TryReceive(router, storage),
                TimeSpan.FromSeconds(5)
            );
            Assert.True(ClientServerControlProbe.TryDecodeHello(secondHello.Parts, out _));
            Assert.Equal(clientRid, secondHello.RoutingId);
            ReplyAdmission(router, secondHello, endpoint);

            try
            {
                await WaitUntilAsync(
                    transport,
                    () => transport.ReadyCount == 1,
                    TimeSpan.FromSeconds(5)
                );
            }
            catch (TimeoutException exception)
            {
                throw new TimeoutException(transport.AdmissionDiagnostics, exception);
            }
            Assert.Equal(1, transport.PhysicalConnectionCount);
            Assert.Contains(
                "generation=1;",
                transport.AdmissionDiagnostics,
                StringComparison.Ordinal
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RemoteTransportClose_PreservesTargetUntilReadmitted(bool automatic)
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = CreateClientServerRouter(context);
        var serverRid = RoutingId.From("manual-server");
        router.SetRoutingId(serverRid);
        router.Bind("tcp://127.0.0.1:0");
        var endpoint = router.Options.LastEndpoint;
        var store = new ZLinkInMemoryProviderLocationStore();
        if (automatic)
        {
            var repository = new ZLinkProviderLocationRepository(store);
            var owner = Assert
                .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                    await repository.ClaimOwnerLeaseAsync(
                        "r4-clientserver-close",
                        TimeSpan.FromMinutes(2)
                    )
                )
                .Token;
            var written = await repository.UpdateClientServerAsync(
                new ZLinkClientServerServerDescriptor(
                    "work",
                    serverRid,
                    1,
                    1,
                    endpoint,
                    100,
                    ZLinkFrameworkRuntimeState.Serving,
                    "plaintext",
                    owner.OwnerId,
                    owner.LeaseGeneration,
                    default
                ),
                ZLinkLocationWriteIntent.NewClaim
            );
            Assert.Equal(ZLinkLocationWriteStatus.Stored, written.Status);
        }
        await using var client = automatic ? CreateAutomaticClient(store) : CreateClient(endpoint);
        var runtime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        var monitoring = client.GetRequiredService<IZLinkClientServerRuntime>();
        var hosted = client
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        try
        {
            using var hello = await ReceiveClientServerHelloAsync(router, TimeSpan.FromSeconds(5));
            ReplyAdmission(router, hello, endpoint);
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await using var observer = monitoring
                .ObserveAsync("work", timeout.Token)
                .GetAsyncEnumerator(timeout.Token);
            do
            {
                Assert.True(await observer.MoveNextAsync());
            } while (
                !observer.Current.Status.Targets.Any(static target =>
                    target.State == ZLinkPeerState.Ready
                )
            );
            var target = Assert.Single(observer.Current.Status.Targets);
            router.Dispose();
            do
            {
                Assert.True(await observer.MoveNextAsync());
            } while (
                observer.Current.Status.Targets.Any(static target =>
                    target.State == ZLinkPeerState.Ready
                )
            );
            var disconnected = Assert.Single(observer.Current.Status.Targets);
            Assert.Equal(target.NodeRid, disconnected.NodeRid);
            Assert.Equal(ZLinkPeerState.NotConnected, disconnected.State);
            Assert.Equal(ZLinkTopologyReason.NoReadyTarget, disconnected.UnavailableReason);
            Assert.Equal(0, observer.Current.Status.ReadyTargetCount);
            Assert.Equal(disconnected, Assert.Single(monitoring.GetStatus("work").Targets));

            using var replacement = CreateClientServerRouter(context);
            replacement.SetRoutingId(serverRid);
            replacement.Bind(endpoint);
            using var secondHello = await ReceiveClientServerHelloAsync(
                replacement,
                TimeSpan.FromSeconds(5)
            );
            ReplyAdmission(replacement, secondHello, endpoint);
            do
            {
                Assert.True(await observer.MoveNextAsync());
            } while (
                !observer.Current.Status.Targets.Any(static target =>
                    target.State == ZLinkPeerState.Ready
                )
            );
            Assert.Equal(target.NodeRid, Assert.Single(observer.Current.Status.Targets).NodeRid);
        }
        catch (Exception error)
        {
            throw new InvalidOperationException(
                runtime.GetClientServerClientRuntime("work").AdmissionDiagnostics,
                error
            );
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task TopologyStatusQueriesPublishChangedStatusWithNextSequence()
    {
        await using var provider = CreateLocalClientAndServer();
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        try
        {
            await provider
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new EchoRequest("ready"))
                .Async<EchoReply>();
            var monitoring = provider.GetRequiredService<IZLinkClientServerRuntime>();
            var initial = monitoring.GetStatus("work");
            Assert.Equal(1UL, initial.Sequence);
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await using var observer = monitoring
                .ObserveAsync("work", timeout.Token)
                .GetAsyncEnumerator(timeout.Token);
            Assert.True(await observer.MoveNextAsync());
            Assert.Equal(initial, observer.Current.Status);
            provider
                .GetRequiredService<ZLinkFrameworkHostLifecycleState>()
                .TransitionTo(ZLinkFrameworkRuntimeState.Relocating);
            var current = monitoring.GetStatus("work");
            Assert.Equal(ZLinkTopologyState.Stopping, current.State);
            Assert.Equal(initial.Sequence + 1, current.Sequence);
            Assert.Equal(current.Sequence, monitoring.GetStatus("work").Sequence);
            Assert.True(await observer.MoveNextAsync());
            Assert.Equal(current, observer.Current.Status);
            var lifecycle = provider.GetRequiredService<ZLinkFrameworkHostLifecycleState>();
            lifecycle.TransitionTo(ZLinkFrameworkRuntimeState.Stopped);
            var terminal = monitoring.GetStatus("work");
            Assert.Equal(ZLinkTopologyState.Stopped, terminal.State);
            Assert.Equal(current.Sequence + 1, terminal.Sequence);
            lifecycle.TransitionTo(ZLinkFrameworkRuntimeState.Serving);
            Assert.Equal(terminal, monitoring.GetStatus("work"));
            await observer.DisposeAsync();
            await hosted.StopAsync(CancellationToken.None);
            Assert.Equal(terminal, monitoring.GetStatus("work"));
            await using var lateObserver = monitoring
                .ObserveAsync("work", timeout.Token)
                .GetAsyncEnumerator(timeout.Token);
            Assert.True(await lateObserver.MoveNextAsync());
            Assert.Equal(terminal, lateObserver.Current.Status);
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task RemoteDisconnect_ReadmitsTheExistingClientConnection()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = CreateClientServerRouter(context);
        router.Bind("tcp://127.0.0.1:0");
        var endpoint = router.Options.LastEndpoint;
        await using var client = CreateClient(endpoint);
        var runtime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var transport = runtime.GetClientServerClientRuntime("work");
            using var firstHello = await PollReceivedAsync(
                storage => TryReceive(router, storage),
                TimeSpan.FromSeconds(5)
            );
            Assert.True(ClientServerControlProbe.TryDecodeHello(firstHello.Parts, out _));
            ReplyAdmission(router, firstHello, endpoint);
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            await ReceiveAdmissionProbeAsync(router);
            var clientRid =
                firstHello.RoutingId
                ?? throw new InvalidOperationException("missing client routing id");

            router.DisconnectRid(clientRid);

            using var secondHello = await PollReceivedAsync(
                storage => TryReceive(router, storage),
                TimeSpan.FromSeconds(5)
            );
            Assert.True(ClientServerControlProbe.TryDecodeHello(secondHello.Parts, out _));
            Assert.Equal(clientRid, secondHello.RoutingId);
            Assert.Equal(1, transport.PhysicalConnectionCount);
            Assert.Equal(0, transport.ReadyCount);
            ReplyAdmission(router, secondHello, endpoint);
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            await ReceiveAdmissionProbeAsync(router);

            // A physical reconnect performs one service handshake. No delayed
            // admission fallback may submit another Hello on the admitted peer.
            await Task.Delay(TimeSpan.FromMilliseconds(200));
            using var unexpected = Received.Create();
            Assert.False(TryReceive(router, unexpected));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task MalformedPushedControl_ReadmitsOnTheSameConnection()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = CreateClientServerRouter(context);
        router.Bind("tcp://127.0.0.1:0");
        var endpoint = router.Options.LastEndpoint;
        await using var client = CreateClient(endpoint);
        var runtime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var transport = runtime.GetClientServerClientRuntime("work");
            using var firstHello = await PollReceivedAsync(
                storage => TryReceive(router, storage),
                TimeSpan.FromSeconds(5)
            );
            Assert.True(ClientServerControlProbe.TryDecodeHello(firstHello.Parts, out _));
            ReplyAdmission(router, firstHello, endpoint);
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            await ReceiveAdmissionProbeAsync(router);

            var malformed = Message.From(new byte[] { 0x5a, 0x4d, 0x01, 0xff, 0x00 });
            await router
                .Send(
                    firstHello.RoutingId
                        ?? throw new InvalidOperationException("missing client routing id")
                )
                .Message(malformed)
                .Async(CancellationToken.None)
                .Admitted;

            Received secondHello;
            try
            {
                secondHello = await PollReceivedAsync(
                    storage => TryReceive(router, storage),
                    TimeSpan.FromSeconds(5)
                );
            }
            catch (TimeoutException exception)
            {
                throw new TimeoutException(
                    $"{exception.Message} diagnostics={transport.AdmissionDiagnostics}; "
                        + $"physical={transport.PhysicalConnectionCount}; "
                        + $"ready={transport.ReadyCount}",
                    exception
                );
            }
            using (secondHello)
            {
                Assert.True(ClientServerControlProbe.TryDecodeHello(secondHello.Parts, out _));
                // Core owns the endpoint reconnect (transport liveness §6): the
                // framework restarts only the service handshake, so the Hello
                // arrives on the same selected route.
                Assert.NotEqual(0UL, firstHello.RouteGeneration);
                Assert.Equal(firstHello.RouteGeneration, secondHello.RouteGeneration);
                ReplyAdmission(router, secondHello, endpoint);
            }
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            await ReceiveAdmissionProbeAsync(router);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ClientServerHelloFixture_AcknowledgesProbeBeforeHello()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = CreateClientServerRouter(context);
        using var dealer = context.CreateDealerSocket();
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        poller.Add(dealer, PollEventFlags.PollCompletion, 1);
        var endpoint = $"inproc://client-server-hello-{Guid.NewGuid():N}";
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var probe = ZLinkClientServerControlProtocol.EncodeLivenessProbe(17);
        var probeReply = dealer
            .Request()
            .Message(probe)
            .Timeout(TimeSpan.FromSeconds(5))
            .Async(timeout.Token)
            .Reply;
        var hello = ZLinkClientServerControlProtocol.EncodeHello(
            new ZLinkClientServerControlProtocol.Hello("work", "plaintext", 4096)
        );
        var admissionReply = dealer
            .Request()
            .Message(hello)
            .Timeout(TimeSpan.FromSeconds(5))
            .Async(timeout.Token)
            .Reply;
        using var received = await ReceiveClientServerHelloAsync(router, TimeSpan.FromSeconds(5));
        Assert.True(ClientServerControlProbe.TryDecodeHello(received.Parts, out _));
        ReplyAdmission(router, received, endpoint);
        var replies = Task.WhenAll(probeReply, admissionReply);
        var events = new PollEvent[1];
        while (!replies.IsCompleted)
        {
            timeout.Token.ThrowIfCancellationRequested();
            poller.Wait(events, TimeSpan.FromMilliseconds(5));
        }
        var parts = await replies;
        try
        {
            Assert.True(ClientServerControlProbe.TryDecodeLivenessAck(parts[0], out var probeId));
            Assert.Equal(17UL, probeId);
            Assert.True(ClientServerControlProbe.TryDecodeAdmission(parts[1], out _));
        }
        finally
        {
            foreach (var reply in parts)
                ZLinkMessageParts.DisposeAll(reply);
        }
    }

    private static Task<Received> ReceiveClientServerHelloAsync(
        IRouterSocket router,
        TimeSpan timeout
    ) =>
        PollReceivedAsync(
            storage =>
            {
                if (!TryReceive(router, storage))
                    return false;
                if (ClientServerControlProbe.TryDecodeHello(storage.Parts, out _))
                    return true;
                // A probe from the previous admission can precede the new Hello
                // after reconnect. Reply to it with its matching ACK.
                ReplyLivenessProbe(storage);
                storage.Dispose();
                return false;
            },
            timeout
        );

    private static IRouterSocket CreateClientServerRouter(IContext context)
    {
        var router = context.CreateRouterSocket();
        // Match the production ClientServer server's duplicate-RID policy.
        router.Options.Handover = true;
        return router;
    }

    private static bool TryReceive(IRouterSocket router, Received storage)
    {
        return router.Recv(storage, RecvFlags.DontWait);
    }

    // Transport liveness §3 (05-transport-liveness.ko.md:95): admission sends a
    // probe immediately. A raw server fixture must reply before its next record.
    private static async Task<ulong> ReceiveAdmissionProbeAsync(IRouterSocket router)
    {
        using var probe = await PollReceivedAsync(
            storage => TryReceive(router, storage),
            TimeSpan.FromSeconds(5)
        );
        return ReplyLivenessProbe(probe);
    }

    private static ulong ReplyLivenessProbe(Received probe)
    {
        Assert.True(ClientServerControlProbe.TryDecodeLivenessProbe(probe.Parts, out var probeId));
        Assert.NotEqual(0UL, probeId);
        Assert.NotNull(probe.ReplyToken);
        using var ack = ZLinkClientServerControlProtocol.EncodeLivenessAck(probeId);
        probe.Reply().Message(ack).Submit();
        return probeId;
    }

    private static void ReplyAdmission(IRouterSocket router, Received hello, string endpoint)
    {
        var admission = ZLinkClientServerControlProtocol.EncodeAdmission(
            new ZLinkClientServerControlProtocol.Admission(
                "work",
                RoutingId.From("manual-server"),
                1,
                1,
                100,
                ZLinkFrameworkRuntimeState.Serving,
                "plaintext",
                1024 * 1024,
                endpoint
            )
        );
        hello.Reply().Message(admission).Submit();
    }

    [Fact]
    public async Task MalformedReservedControlFrame_DoesNotReachApplicationHandler()
    {
        await using var server = CreateServer(0);
        var runtime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        var serverState = await runtime.EnsureStartedStateAsync(CancellationToken.None);
        var endpoint = (
            await GetServerBundle(serverState, "work").ClientServerServer!.ReadAsync()
        ).AdvertisedEndpoint;
        try
        {
            using var context = Systems.Zlink.Zlink.CreateContext();
            using var dealer = context.CreateDealerSocket();
            dealer.SetRoutingId(RoutingId.From("malformed-client"));
            dealer.Connect(endpoint);
            await Task.Delay(100);
            var malformed = Message.From(new byte[] { 0x5a, 0x4d, 0x01, 0xff, 0x00 });
            await dealer.Send().Message(malformed).Async(CancellationToken.None).Admitted;
            await Task.Delay(250);
            Assert.False(server.GetRequiredService<EchoProbe>().Received.Task.IsCompleted);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private static ServiceProvider CreateServer(
        int port,
        long maximumMessageBytes = 16L * 1024L * 1024L,
        int weight = 100,
        string? bindHost = null
    )
    {
        var services = new ServiceCollection();
        services.AddSingleton<EchoProbe>();
        services.AddSingleton(new ServerIdentity(string.Empty));
        services.AddZLinkFramework(options =>
        {
            var server = options.AddClientServerChannel("work").Server().Listen(port);
            if (bindHost is not null)
                server.SetBindHost(bindHost);
            server
                .SetWeight(weight)
                .AddSendHandler<EchoSendHandler, EchoSend>()
                .AddRequestHandler<EchoHandler, EchoRequest, EchoReply>();
        });
        var provider = services.BuildServiceProvider();
        provider
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .Channels["work"]
            .Server!.SocketConfig.MaxMessageSize = maximumMessageBytes;
        return provider;
    }

    private static ServiceProvider CreateLargeReplyServer(int port, long maximumMessageBytes)
    {
        var services = new ServiceCollection();
        services.AddSingleton(new ServerIdentity(string.Empty));
        services.AddZLinkFramework(options =>
        {
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(port)
                .AddRequestHandler<LargeReplyHandler, LargeReplyRequest, LargeReply>();
        });
        var provider = services.BuildServiceProvider();
        provider
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .Channels["work"]
            .Server!.SocketConfig.MaxMessageSize = maximumMessageBytes;
        return provider;
    }

    private static ServiceProvider CreateBlockingServer(int port)
    {
        var services = new ServiceCollection();
        services.AddSingleton<BlockingRequestProbe>();
        services.AddSingleton(new ServerIdentity(string.Empty));
        services.AddZLinkFramework(options =>
        {
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(port)
                .AddRequestHandler<BlockingRequestHandler, BlockingRequest, EchoReply>();
        });
        return services.BuildServiceProvider();
    }

    private static ServiceProvider CreateClient(
        string endpoint,
        long maximumMessageBytes = 16L * 1024L * 1024L,
        TimeProvider? timeProvider = null,
        string? additionalEndpoint = null,
        bool includeMessageFlowProvider = false
    )
    {
        var services = new ServiceCollection();
        if (includeMessageFlowProvider)
            services.AddLogging(logging => logging.AddProvider(NullLoggerProvider.Instance));
        services.AddZLinkFramework(options =>
        {
            var client = options.AddClientServerChannel("work").Client().Connect(endpoint);
            if (additionalEndpoint is not null)
                client.Connect(additionalEndpoint);
        });
        var provider = services.BuildServiceProvider();
        var registration = provider.GetRequiredService<ZLinkFrameworkRegistration>();
        registration.Channels["work"].Client!.SocketConfig.MaxMessageSize = maximumMessageBytes;
        if (timeProvider is not null)
            registration.TimeProvider = timeProvider;
        return provider;
    }

    private static System.Net.Sockets.Socket ReserveBoundTcpPort()
    {
        var socket = new System.Net.Sockets.Socket(
            System.Net.Sockets.AddressFamily.InterNetwork,
            System.Net.Sockets.SocketType.Stream,
            System.Net.Sockets.ProtocolType.Tcp
        );
        socket.Bind(
            new System.Net.IPEndPoint(System.Net.IPAddress.Parse(AdmissionTestServerHost), 0)
        );
        return socket;
    }

    private static ServiceProvider CreateAutomaticServer(
        IZLinkLocationStore store,
        string name,
        int weight = 100,
        int port = 0
    )
    {
        var services = new ServiceCollection();
        services.AddSingleton<EchoProbe>();
        services.AddSingleton(new ServerIdentity(name));
        services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(store);
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(port)
                .SetWeight(weight)
                .AddSendHandler<EchoSendHandler, EchoSend>()
                .AddRequestHandler<EchoHandler, EchoRequest, EchoReply>();
        });
        return services.BuildServiceProvider();
    }

    private static ServiceProvider CreateAutomaticClient(IZLinkLocationStore store)
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(store);
            options.AddClientServerChannel("work").Client();
        });
        return services.BuildServiceProvider();
    }

    private static ServiceProvider CreateAutomaticClientAndServer(
        IZLinkLocationStore store,
        string name,
        int weight = 100
    )
    {
        var services = new ServiceCollection();
        services.AddSingleton<EchoProbe>();
        services.AddSingleton(new ServerIdentity(name));
        services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(store);
            options.AddClientServerChannel("work").Client();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetWeight(weight)
                .AddSendHandler<EchoSendHandler, EchoSend>()
                .AddRequestHandler<EchoHandler, EchoRequest, EchoReply>();
        });
        return services.BuildServiceProvider();
    }

    private static ServiceProvider CreateLocalClientAndServer(int weight = 100)
    {
        var services = new ServiceCollection();
        services.AddSingleton<EchoProbe>();
        services.AddSingleton(new ServerIdentity("local"));
        services.AddZLinkFramework(options =>
        {
            options.AddClientServerChannel("work").Client();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetWeight(weight)
                .AddSendHandler<EchoSendHandler, EchoSend>()
                .AddRequestHandler<EchoHandler, EchoRequest, EchoReply>();
        });
        return services.BuildServiceProvider();
    }

    private sealed class SwitchableWriteFailureLocationStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        public bool FailWrites { get; set; }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        ) =>
            FailWrites
                ? ValueTask.FromException<ZLinkStoreWriteResult>(
                    new InvalidOperationException("store unavailable")
                )
                : inner.WriteAsync(request, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    private sealed class SingleAccessMessageParts : IReadOnlyList<Message>
    {
        private readonly int[] _accessCounts = new int[2];
        private readonly Message[] _parts =
        [
            Message.From(new byte[] { 1, 2, 3 }),
            Message.From(new byte[] { 4, 5, 6 }),
        ];

        public int Count => _parts.Length;

        public Message this[int index]
        {
            get
            {
                if (Interlocked.Increment(ref _accessCounts[index]) != 1)
                    throw new InvalidOperationException(
                        $"Message part {index} was consumed more than once."
                    );
                return _parts[index];
            }
        }

        public void AssertDisposedOnce()
        {
            Assert.All(_accessCounts, count => Assert.Equal(1, count));
            Assert.All(_parts, part => Assert.True(MessageTestAssertions.IsDisposed(part)));
        }

        public void DisposeRemaining()
        {
            foreach (var part in _parts)
            {
                if (!MessageTestAssertions.IsDisposed(part))
                    part.Dispose();
            }
        }

        public IEnumerator<Message> GetEnumerator()
        {
            for (var index = 0; index < Count; index++)
                yield return this[index];
        }

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }

    private sealed class MetadataTestSpotActivation(ZLinkMessageFlowTracer flow)
        : IZLinkCurrentSpotActivation
    {
        public void EnsureOperationAllowed() { }

        public string ChannelName => "entry";

        public string SpotId => "entry";

        public ZLinkUserSpotExecutionMode ExecutionMode => default;

        public TimeSpan DefaultRequestTimeout => TimeSpan.FromSeconds(1);

        public TimeProvider TimeProvider => TimeProvider.System;

        public ZLinkCodecRegistryBuilder Codecs { get; } = new();

        public ZLinkMessageFlowTracer Flow => flow;

        public IZLinkRuntimeFailureReporter ErrorSink => null!;

        public IZLinkSpotOutbound Outbound => null!;

        public ZLinkSpotOutboundEndpoint OutboundEndpoint { get; set; } = null!;
    }

    private sealed record EchoRequest(string Value);

    private sealed record EchoReply(string Value);

    private sealed record EchoSend(string Value);

    private sealed record LargeReplyRequest(string Value);

    private sealed record LargeReply(string Value);

    private sealed record BlockingRequest(string Value);

    private sealed record ServerIdentity(string Name);

    private sealed class EchoProbe
    {
        public int Requests;
        public TaskCompletionSource<string?> SendCorrelation { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<ZLinkMessageMetadata> MetadataReceived { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<string> Received { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed record FlowEchoRequest(string Value);

    private sealed class FlowProbe
    {
        public TaskCompletionSource<(string? FlowId, ZLinkFlowOrigin? Origin)> Handler { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class FlowEchoHandler(FlowProbe probe)
        : IZLinkRequestHandler<FlowEchoRequest, EchoReply>
    {
        public ValueTask<EchoReply> HandleAsync(
            FlowEchoRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            var flow = ZLinkFlowContext.Current;
            probe.Handler.TrySetResult((flow?.FlowId, flow?.Origin));
            return ValueTask.FromResult(new EchoReply(request.Value));
        }
    }

    private sealed class BlockingRequestProbe
    {
        public TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Completed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class BlockingRequestHandler(BlockingRequestProbe probe)
        : IZLinkRequestHandler<BlockingRequest, EchoReply>
    {
        public async ValueTask<EchoReply> HandleAsync(
            BlockingRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            Assert.Equal("work", context.ChannelName);
            probe.Entered.TrySetResult();
            await probe.Release.Task;
            try
            {
                return new EchoReply(request.Value);
            }
            finally
            {
                probe.Completed.TrySetResult();
            }
        }
    }

    private sealed class EchoSendHandler(EchoProbe probe) : IZLinkSendHandler<EchoSend>
    {
        public ValueTask HandleAsync(
            EchoSend message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            Assert.Equal("work", context.ChannelName);
            Assert.Throws<NotSupportedException>(() =>
                ((IDictionary<string, string>)context.Metadata.Values).Add("mutated", "value")
            );
            probe.MetadataReceived.TrySetResult(new ZLinkMessageMetadata(context.Metadata.Values));
            probe.SendCorrelation.TrySetResult(context.CorrelationId);
            probe.Received.TrySetResult(message.Value);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class EchoHandler(ServerIdentity identity, EchoProbe probe)
        : IZLinkRequestHandler<EchoRequest, EchoReply>
    {
        public ValueTask<EchoReply> HandleAsync(
            EchoRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            Interlocked.Increment(ref probe.Requests);
            Assert.Equal("work", context.ChannelName);
            return ValueTask.FromResult(
                new EchoReply(
                    context.Metadata.Find("tenant-id") is { } tenant ? $"{tenant}:{request.Value}"
                    : string.IsNullOrEmpty(identity.Name) ? request.Value
                    : $"{identity.Name}:{request.Value}"
                )
            );
        }
    }

    private sealed class LargeReplyHandler : IZLinkRequestHandler<LargeReplyRequest, LargeReply>
    {
        public ValueTask<LargeReply> HandleAsync(
            LargeReplyRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            Assert.Equal("work", context.ChannelName);
            return ValueTask.FromResult(new LargeReply(request.Value + new string('y', 2048)));
        }
    }
}

internal static class ClientServerControlProbe
{
    internal static bool TryDecodeHello(
        IReadOnlyList<Message> parts,
        out ZLinkClientServerControlProtocol.Hello? hello
    )
    {
        hello = ZLinkClientServerControlProtocol.TryDecodeRecord(parts, out var record)
            ? ZLinkClientServerControlProtocol.ReadHello(record)
            : null;
        return hello is not null;
    }

    internal static bool TryDecodeAdmission(
        IReadOnlyList<Message> parts,
        out ZLinkClientServerControlProtocol.Admission? admission
    )
    {
        admission = ZLinkClientServerControlProtocol.TryDecodeRecord(parts, out var record)
            ? ZLinkClientServerControlProtocol.ReadAdmission(record?.Admit?.Admission)
            : null;
        return admission is not null;
    }

    internal static bool TryDecodeUpdate(
        IReadOnlyList<Message> parts,
        out ZLinkClientServerControlProtocol.Admission? update
    )
    {
        update = ZLinkClientServerControlProtocol.TryDecodeRecord(parts, out var record)
            ? ZLinkClientServerControlProtocol.ReadAdmission(record?.Update?.Admission)
            : null;
        return update is not null;
    }

    internal static bool TryDecodeReject(IReadOnlyList<Message> parts, out Pb.RejectReason reason)
    {
        reason = ZLinkClientServerControlProtocol.TryDecodeRecord(parts, out var record)
            ? record?.Reject?.Reason ?? default
            : default;
        return reason != default;
    }

    internal static bool TryDecodeLivenessProbe(IReadOnlyList<Message> parts, out ulong id)
    {
        id = ZLinkClientServerControlProtocol.TryDecodeRecord(parts, out var record)
            ? record?.LivenessProbe?.ProbeId ?? 0
            : 0;
        return id != 0;
    }

    internal static bool TryDecodeLivenessAck(IReadOnlyList<Message> parts, out ulong id)
    {
        id = ZLinkClientServerControlProtocol.TryDecodeRecord(parts, out var record)
            ? record?.LivenessAck?.ProbeId ?? 0
            : 0;
        return id != 0;
    }
}
