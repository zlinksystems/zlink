using System.Collections;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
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
        var store = new ZLinkInMemoryLocationStore();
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
        var store = new ZLinkInMemoryLocationStore();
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
                Message invalidRecord;
                try
                {
                    invalidRecord = ZLinkRecordCodec.Encode(ZLinkRecordKind.Channel, invalidParts);
                }
                finally
                {
                    ZLinkMessageParts.DisposeAll(invalidParts);
                }
                var rejected = await clientRuntime
                    .GetClientServerClientRuntime("work")
                    .RequestRecordAsync(
                        invalidRecord,
                        TimeSpan.FromSeconds(2),
                        CancellationToken.None
                    );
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
        using var errors = new ZLinkRuntimeErrorSink();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
            timeProvider: time
        );

        var request = client
            .RequestRecordAsync(new Message(0), TimeSpan.FromSeconds(1), CancellationToken.None)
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
    public async Task OutboundDrainEndsBackpressuredClientServerSendAndRequestWithoutAReadyServer()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var draining = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );

        var send = client
            .SendRecordAsync(new Message(0), CancellationToken.None, draining.Token)
            .AsTask();
        var request = client
            .RequestRecordAsync(
                new Message(0),
                TimeSpan.FromSeconds(5),
                CancellationToken.None,
                outboundDrainingToken: draining.Token
            )
            .AsTask();
        draining.Cancel();

        Assert.Equal(ZLinkOneWaySubmitStatus.Shutdown, (await send).Status);
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => request);
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
    }

    [Fact]
    public async Task SecondOutboundDrainAfterReturnToServingEndsBackpressuredSendAndRequest()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var firstDraining = new CancellationTokenSource();
        using var secondDraining = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );

        var firstSend = client
            .SendRecordAsync(new Message(0), CancellationToken.None, firstDraining.Token)
            .AsTask();
        firstDraining.Cancel();
        Assert.Equal(
            ZLinkOneWaySubmitStatus.Shutdown,
            (await firstSend.WaitAsync(TimeSpan.FromSeconds(2))).Status
        );

        var secondSend = client
            .SendRecordAsync(new Message(0), CancellationToken.None, secondDraining.Token)
            .AsTask();
        var secondRequest = client
            .RequestRecordAsync(
                new Message(0),
                TimeSpan.FromSeconds(5),
                CancellationToken.None,
                outboundDrainingToken: secondDraining.Token
            )
            .AsTask();
        Assert.False(secondSend.IsCompleted);
        Assert.False(secondRequest.IsCompleted);

        secondDraining.Cancel();

        Assert.Equal(
            ZLinkOneWaySubmitStatus.Shutdown,
            (await secondSend.WaitAsync(TimeSpan.FromSeconds(2))).Status
        );
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            secondRequest.WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
    }

    [Fact]
    public async Task StaleCanceledDrainTokenDoesNotDisplaceLiveDrainTokenForSend()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var firstDraining = new CancellationTokenSource();
        using var secondDraining = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );

        firstDraining.Cancel();

        var liveSend = client
            .SendRecordAsync(new Message(0), CancellationToken.None, secondDraining.Token)
            .AsTask();
        Assert.False(liveSend.IsCompleted);

        var staleSend = client
            .SendRecordAsync(new Message(0), CancellationToken.None, firstDraining.Token)
            .AsTask();
        await Task.Yield();

        Assert.False(liveSend.IsCompleted);
        Assert.False(staleSend.IsCompleted);

        secondDraining.Cancel();

        Assert.Equal(
            ZLinkOneWaySubmitStatus.Shutdown,
            (await liveSend.WaitAsync(TimeSpan.FromSeconds(2))).Status
        );
        Assert.Equal(
            ZLinkOneWaySubmitStatus.Shutdown,
            (await staleSend.WaitAsync(TimeSpan.FromSeconds(2))).Status
        );
    }

    [Fact]
    public async Task StaleCanceledDrainTokenDoesNotDisplaceLiveDrainTokenForRequest()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var firstDraining = new CancellationTokenSource();
        using var secondDraining = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );

        firstDraining.Cancel();

        var liveRequest = client
            .RequestRecordAsync(
                new Message(0),
                TimeSpan.FromSeconds(5),
                CancellationToken.None,
                outboundDrainingToken: secondDraining.Token
            )
            .AsTask();
        Assert.False(liveRequest.IsCompleted);

        var staleRequest = client
            .RequestRecordAsync(
                new Message(0),
                TimeSpan.FromSeconds(5),
                CancellationToken.None,
                outboundDrainingToken: firstDraining.Token
            )
            .AsTask();
        await Task.Yield();

        Assert.False(liveRequest.IsCompleted);
        Assert.False(staleRequest.IsCompleted);

        secondDraining.Cancel();

        var liveFailure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            liveRequest.WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, liveFailure.Kind);

        var staleFailure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            staleRequest.WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, staleFailure.Kind);
    }

    [Fact]
    public async Task ReturnToServingStopsFirstDrainObservationWhenLastServerLeaves()
    {
        using var firstDraining = new CancellationTokenSource();
        using var secondDraining = new CancellationTokenSource();
        await using var server = CreateServer(0);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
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

            var firstSub = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
                CancellationToken.None
            );
            var firstAdmitted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var cancelFirst = firstSub.Token.Register(
                static state => ((TaskCompletionSource)state!).TrySetCanceled(),
                firstAdmitted
            );
            var firstWait = clientTransport
                .AwaitBackpressuredSendAsync(
                    firstAdmitted.Task,
                    null,
                    CancellationToken.None,
                    firstDraining.Token,
                    firstSub
                )
                .AsTask();

            firstDraining.Cancel();
            Assert.False(firstWait.IsCompleted);

            var secondSendSub = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
                CancellationToken.None
            );
            var secondSendAdmitted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var cancelSecondSend = secondSendSub.Token.Register(
                static state => ((TaskCompletionSource)state!).TrySetCanceled(),
                secondSendAdmitted
            );
            var secondSend = clientTransport
                .AwaitBackpressuredSendAsync(
                    secondSendAdmitted.Task,
                    null,
                    CancellationToken.None,
                    secondDraining.Token,
                    secondSendSub
                )
                .AsTask();

            var secondRequestSub =
                ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
                    CancellationToken.None
                );
            var secondRequestAdmitted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var secondRequestReply = new TaskCompletionSource<IReadOnlyList<Message>>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var cancelSecondRequest = secondRequestSub.Token.Register(
                static state => ((TaskCompletionSource)state!).TrySetCanceled(),
                secondRequestAdmitted
            );
            var secondRequest = clientTransport
                .AwaitBackpressuredReplyAsync(
                    secondRequestAdmitted.Task,
                    secondRequestReply.Task,
                    TimeSpan.FromSeconds(5),
                    CancellationToken.None,
                    null,
                    secondDraining.Token,
                    secondRequestSub
                )
                .AsTask();

            firstAdmitted.TrySetResult();
            Assert.Equal(
                ZLinkOneWaySubmitStatus.Submitted,
                (await firstWait.WaitAsync(TimeSpan.FromSeconds(2))).Status
            );

            await serverRuntime.StopAsync(CancellationToken.None);
            await WaitUntilAsync(
                clientTransport,
                () => clientTransport.ReadyCount == 0,
                TimeSpan.FromSeconds(10)
            );
            await Task.Yield();

            Assert.False(secondSend.IsCompleted);
            Assert.False(secondRequest.IsCompleted);

            secondSendAdmitted.TrySetResult();
            Assert.Equal(
                ZLinkOneWaySubmitStatus.Submitted,
                (await secondSend.WaitAsync(TimeSpan.FromSeconds(2))).Status
            );

            secondRequestAdmitted.TrySetResult();
            secondRequestReply.TrySetResult([new Message(0)]);
            var reply = await secondRequest.WaitAsync(TimeSpan.FromSeconds(2));
            try
            {
                Assert.Single(reply);
            }
            finally
            {
                foreach (var frame in reply)
                    frame.Dispose();
            }
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task OutboundDrainWaitsWhileReadyServerRemainsThenEndsWhenLastServerLeaves()
    {
        using var draining = new CancellationTokenSource();
        await using var server = CreateServer(0);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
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

            var sendSub = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
                CancellationToken.None
            );
            var sendAdmitted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var cancelSend = sendSub.Token.Register(
                static state => ((TaskCompletionSource)state!).TrySetCanceled(),
                sendAdmitted
            );
            var sendWait = clientTransport
                .AwaitBackpressuredSendAsync(
                    sendAdmitted.Task,
                    null,
                    CancellationToken.None,
                    draining.Token,
                    sendSub
                )
                .AsTask();

            var requestSub = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
                CancellationToken.None
            );
            var requestAdmitted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var requestReply = new TaskCompletionSource<IReadOnlyList<Message>>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var cancelRequest = requestSub.Token.Register(
                static state => ((TaskCompletionSource)state!).TrySetCanceled(),
                requestAdmitted
            );
            var requestWait = clientTransport
                .AwaitBackpressuredReplyAsync(
                    requestAdmitted.Task,
                    requestReply.Task,
                    TimeSpan.FromSeconds(5),
                    CancellationToken.None,
                    null,
                    draining.Token,
                    requestSub
                )
                .AsTask();

            draining.Cancel();
            await Task.Yield();
            Assert.False(sendWait.IsCompleted);
            Assert.False(requestWait.IsCompleted);

            await serverRuntime.StopAsync(CancellationToken.None);
            Assert.Equal(
                ZLinkOneWaySubmitStatus.Shutdown,
                (await sendWait.WaitAsync(TimeSpan.FromSeconds(5))).Status
            );
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                requestWait.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task SharedSendEpochRotatesBeforeCancelingSoNewSendSucceedsWhenServerRecoversInSameDrain()
    {
        using var draining = new CancellationTokenSource();
        await using var server = CreateServer(0);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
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

            // Disconnect the dealer explicitly so a stale writable route cannot admit the send.
            clientTransport.RemoveManual(endpoint);
            await serverRuntime.StopAsync(CancellationToken.None);
            await WaitUntilAsync(
                clientTransport,
                () => clientTransport.ReadyCount == 0,
                TimeSpan.FromSeconds(10)
            );

            var drainedSend = clientTransport
                .SendRecordAsync(new Message(0), CancellationToken.None, draining.Token)
                .AsTask();
            Assert.False(drainedSend.IsCompleted);
            draining.Cancel();
            Assert.Equal(
                ZLinkOneWaySubmitStatus.Shutdown,
                (await drainedSend.WaitAsync(TimeSpan.FromSeconds(30))).Status
            );
            Assert.False(clientTransport.ActiveSendDrainEpochTokenForTest.IsCancellationRequested);

            // Start a fresh server on a new endpoint and connect during the SAME drain token.
            await using var recoveredServer = CreateServer(0);
            var recoveredRuntime = recoveredServer.GetRequiredService<ZLinkFrameworkRuntime>();
            await recoveredRuntime.StartAsync(CancellationToken.None);
            try
            {
                var recoveredState = await recoveredRuntime.EnsureStartedStateAsync(
                    CancellationToken.None
                );
                var recoveredEndpoint = (
                    await GetServerBundle(recoveredState, "work").ClientServerServer!.ReadAsync()
                ).AdvertisedEndpoint;
                clientTransport.AddManual(recoveredEndpoint);
                await WaitUntilAsync(
                    clientTransport,
                    () => clientTransport.ReadyCount == 1,
                    TimeSpan.FromSeconds(10)
                );

                var recoveredSend = await clientTransport
                    .SendRecordAsync(new Message(0), CancellationToken.None, draining.Token)
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(30));
                Assert.Equal(ZLinkOneWaySubmitStatus.Submitted, recoveredSend.Status);
            }
            finally
            {
                await recoveredRuntime.StopAsync(CancellationToken.None);
            }
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task BackpressuredSharedSendSubmittedDuringActiveDrainWakesAndReturnsShutdown()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var draining = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );

        var firstSend = client
            .SendRecordAsync(new Message(0), CancellationToken.None, draining.Token)
            .AsTask();
        draining.Cancel();
        Assert.Equal(
            ZLinkOneWaySubmitStatus.Shutdown,
            (await firstSend.WaitAsync(TimeSpan.FromSeconds(30))).Status
        );

        // Second send reads the rotated uncanceled epoch while draining is already active and 0 servers are ready.
        var secondSend = client
            .SendRecordAsync(new Message(0), CancellationToken.None, draining.Token)
            .AsTask();
        Assert.Equal(
            ZLinkOneWaySubmitStatus.Shutdown,
            (await secondSend.WaitAsync(TimeSpan.FromSeconds(30))).Status
        );
    }

    [Fact]
    public async Task SharedSendWithAlreadyCanceledEpochTokenReturnsShutdownInsteadOfThrowing()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );

        // Simulate reading an epoch token that was just canceled before _dealer.Send().Async(token).
        client.CancelActiveSendDrainEpochForTest();
        var result = await client
            .SendRecordAsync(new Message(0), CancellationToken.None)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(30));
        Assert.Equal(ZLinkOneWaySubmitStatus.Shutdown, result.Status);
    }

    [Fact]
    public async Task StopTokenEndsBackpressuredSharedEpochSendWithShutdown()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var stop = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            stop.Token,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );

        var send = client.SendRecordAsync(new Message(0), stop.Token).AsTask();
        Assert.False(send.IsCompleted);
        stop.Cancel();
        Assert.Equal(
            ZLinkOneWaySubmitStatus.Shutdown,
            (await send.WaitAsync(TimeSpan.FromSeconds(30))).Status
        );
    }

    [Fact]
    public async Task ChannelSendCallAsyncCapturesPreparationAndEncodingFailuresInValueTask()
    {
        await using var server = CreateServer(0);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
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

            var route = client.GetRequiredService<IZLinkRouteClient>();

            // 1. Preparation failure: claiming the same send call twice must return a faulted ValueTask, not throw synchronously.
            var call = route.SendToChannel("work", new EchoSend("once"));
            await call.Async();
            var secondClaim = call.Async();
            Assert.True(secondClaim.IsFaulted);
            await Assert.ThrowsAsync<ZLinkFrameworkException>(() => secondClaim.AsTask());

            // 2. Encoding failure: unencodable message must return a faulted ValueTask, not throw synchronously.
            var badEncode = route.SendToChannel("work", new UnencodableSendPayload()).Async();
            Assert.True(badEncode.IsFaulted);
            await Assert.ThrowsAnyAsync<Exception>(() => badEncode.AsTask());

            // 3. Cancellation during encoding must return a canceled ValueTask preserving the original exception.
            var expectedCancel = new CustomSendCanceledException("encode canceled");
            var canceledEncode = route
                .SendToChannel("work", new CancelingSendPayload(expectedCancel))
                .Async();
            Assert.True(canceledEncode.IsCanceled);
            var actualCancel = await Assert.ThrowsAsync<CustomSendCanceledException>(() =>
                canceledEncode.AsTask()
            );
            Assert.Same(expectedCancel, actualCancel);
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class UnencodableSendPayload
    {
        public string Broken => throw new InvalidOperationException("encode boom");
    }

    private sealed class CustomSendCanceledException(string message)
        : OperationCanceledException(message);

    private sealed class CancelingSendPayload(OperationCanceledException exception)
    {
        public string Canceled => throw exception;
    }

    [Fact]
    public void CallerCancellationWithdrawsBeforeTheLaterEntryCallbackDisposesTheSubmission()
    {
        using var caller = new CancellationTokenSource();
        using var submission = new ZLinkClientServerClientRuntime.SubmissionCancellation(
            caller.Token
        );
        var submissionToken = submission.Token;
        var withdrawnBeforeEntryEnded = false;
        using var entryCancellation = caller.Token.Register(() =>
        {
            submission.Dispose();
            withdrawnBeforeEntryEnded = submissionToken.IsCancellationRequested;
        });

        caller.Cancel();

        Assert.True(withdrawnBeforeEntryEnded);
    }

    [Fact]
    public void CompletedSendDisconnectsItsCallerBeforeTheNextSend()
    {
        using var caller = new CancellationTokenSource();
        var first = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            caller.Token
        );
        var token = first.Token;
        first.Complete();
        using var next = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        Assert.Equal(token, next.Token);
        caller.Cancel();
        Assert.False(next.Token.IsCancellationRequested);
    }

    [Fact]
    public void CanceledSendCannotPassCancellationToTheNextSend()
    {
        using var caller = new CancellationTokenSource();
        var first = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            caller.Token
        );
        var token = first.Token;
        caller.Cancel();
        first.Complete();
        using var next = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        Assert.True(token.IsCancellationRequested);
        Assert.NotEqual(token, next.Token);
        Assert.False(next.Token.IsCancellationRequested);
    }

    [Fact]
    public void DrainSnapshotCannotCancelTheNextSend()
    {
        var first = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        var admission = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        first.SetAdmission(admission.Task);
        first.BeginDrainCancellation();
        admission.SetResult();
        var token = first.Token;
        first.Complete();
        using var next = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        Assert.NotEqual(token, next.Token);
        first.CancelForDrain();
        Assert.True(admission.Task.IsCompletedSuccessfully);
        Assert.False(next.Token.IsCancellationRequested);
    }

    [Fact]
    public void CallerCancellationAfterTheSubmissionFinishedDoesNotThrow()
    {
        var submission = new ZLinkClientServerClientRuntime.SubmissionCancellation(
            CancellationToken.None
        );
        submission.Dispose();

        submission.CancelForCaller();
    }

    [Fact]
    public async Task AcceptedRequestBetweenDrainCancellationsKeepsItsReplyAdmission()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var draining = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );
        using var first = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        using var second = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        var firstAdmission = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var secondAdmission = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var firstWait = client
            .AwaitBackpressuredSendAsync(
                firstAdmission.Task,
                null,
                CancellationToken.None,
                draining.Token,
                first
            )
            .AsTask();
        var secondWait = client
            .AwaitBackpressuredSendAsync(
                secondAdmission.Task,
                null,
                CancellationToken.None,
                draining.Token,
                second
            )
            .AsTask();
        using var acceptSecond = first.Token.Register(
            static state =>
            {
                var (firstPending, secondPending) = ((TaskCompletionSource, TaskCompletionSource))
                    state!;
                firstPending.TrySetCanceled();
                secondPending.TrySetResult();
            },
            (firstAdmission, secondAdmission)
        );

        draining.Cancel();

        Assert.Equal(ZLinkOneWaySubmitStatus.Shutdown, (await firstWait).Status);
        Assert.Equal(ZLinkOneWaySubmitStatus.Submitted, (await secondWait).Status);
        Assert.True(secondAdmission.Task.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task ResubmissionFailureAfterDrainCancellationKeepsItsOriginalError()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var draining = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );
        using var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        var admitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reply = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var cancellationStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var expected = new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected);
        var waiting = client
            .AwaitBackpressuredReplyAsync(
                admitted.Task,
                reply.Task,
                TimeSpan.FromSeconds(5),
                CancellationToken.None,
                null,
                draining.Token,
                submission
            )
            .AsTask();
        using var observeCancellation = submission.Token.Register(
            static state => ((TaskCompletionSource)state!).TrySetResult(),
            cancellationStarted
        );

        draining.Cancel();
        await cancellationStarted.Task;
        Assert.False(admitted.Task.IsCompleted);
        Assert.False(waiting.IsCompleted);

        admitted.SetException(expected);
        // Match CompletionOwner.Settle, which observes Admitted.Exception when faulting it.
        _ = admitted.Task.Exception;
        reply.SetException(expected);

        var observed = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => waiting);
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, observed.Kind);
        Assert.Same(expected, observed.InnerException);
    }

    [Fact]
    public async Task BackpressuredRequestExpiresBeforeAdmissionWithoutRecyclingCancellationSource()
    {
        var time = new ReadinessTimeProvider();
        using var errors = new ZLinkRuntimeErrorSink();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
            timeProvider: time
        );
        var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        var token = submission.Token;
        var admitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reply = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        var waiting = client
            .AwaitBackpressuredReplyAsync(
                admitted.Task,
                reply.Task,
                TimeSpan.FromMilliseconds(50),
                CancellationToken.None,
                null,
                CancellationToken.None,
                submission
            )
            .AsTask();
        time.AdvanceMonotonic(TimeSpan.FromMilliseconds(50));

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            waiting.WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
        using var next = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        Assert.NotEqual(token, next.Token);
    }

    [Fact]
    public async Task BackpressuredRequestCanceledByCallerBeforeAdmissionDoesNotRecycleSource()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var caller = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );
        var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            caller.Token
        );
        var token = submission.Token;
        var admitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reply = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        var waiting = client
            .AwaitBackpressuredReplyAsync(
                admitted.Task,
                reply.Task,
                TimeSpan.FromSeconds(5),
                caller.Token,
                null,
                CancellationToken.None,
                submission
            )
            .AsTask();
        caller.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            waiting.WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.True(token.IsCancellationRequested);
        using var next = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        Assert.NotEqual(token, next.Token);
        Assert.False(next.Token.IsCancellationRequested);
    }

    [Fact]
    public async Task BackpressuredRequestTakenByDrainFailsWithShutdownWithoutRecyclingSource()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var draining = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );
        var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        var token = submission.Token;
        var admitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reply = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var cancelAdmitted = token.Register(
            static state => ((TaskCompletionSource)state!).TrySetCanceled(),
            admitted
        );

        var waiting = client
            .AwaitBackpressuredReplyAsync(
                admitted.Task,
                reply.Task,
                TimeSpan.FromSeconds(5),
                CancellationToken.None,
                null,
                draining.Token,
                submission
            )
            .AsTask();
        draining.Cancel();

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            waiting.WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, error.Kind);
        using var next = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        Assert.NotEqual(token, next.Token);
        Assert.False(next.Token.IsCancellationRequested);
    }

    [Fact]
    public async Task CompletedBackpressuredRequestDisconnectsCallerBeforeNextSubmission()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var caller = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );
        var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            caller.Token
        );
        var admitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reply = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        var waiting = client
            .AwaitBackpressuredReplyAsync(
                admitted.Task,
                reply.Task,
                TimeSpan.FromSeconds(5),
                caller.Token,
                null,
                CancellationToken.None,
                submission
            )
            .AsTask();
        admitted.SetResult();
        reply.SetResult(Array.Empty<Message>());

        var result = await waiting.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Empty(result);
        using var next = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        Assert.NotSame(submission, next);
        caller.Cancel();
        Assert.False(next.Token.IsCancellationRequested);
    }

    [Fact]
    public void ImmediateSubmissionCancellation_RecyclesAcrossThreadsAndDiscardsOverflow()
    {
        ZLinkClientServerClientRuntime.SubmissionCancellation.ClearPoolForTests();
        using var caller = new CancellationTokenSource();
        var a = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(caller.Token);
        var b = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(caller.Token);
        var tokenB = b.Token;

        // Return two entries on one fresh worker thread: the first fills its thread-local
        // slot and the second enters the shared bounded pool.
        var completer = new Thread(() =>
        {
            a.Complete();
            b.Complete();
        });
        completer.Start();
        completer.Join();

        // Rent on a different fresh worker thread (empty thread-local slot) to prove
        // cross-thread reuse from the shared pool and caller cancellation detachment.
        ZLinkClientServerClientRuntime.SubmissionCancellation? rented = null;
        var renter = new Thread(() =>
        {
            rented = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
                CancellationToken.None
            );
        });
        renter.Start();
        renter.Join();

        using (rented!)
        {
            Assert.Same(b, rented);
            Assert.Equal(tokenB, rented.Token);
            caller.Cancel();
            Assert.False(rented.Token.IsCancellationRequested);
        }

        // Verify bounded pool capacity on a fresh thread: excess completed entries are
        // disposed rather than retained.
        var cap = ZLinkClientServerClientRuntime.SubmissionCancellation.MaxPooledSubmissions;
        var recycledCount = 0;
        var capCheck = new Thread(() =>
        {
            ZLinkClientServerClientRuntime.SubmissionCancellation.ClearPoolForTests();
            var total = cap + 5;
            var rentedAll = new ZLinkClientServerClientRuntime.SubmissionCancellation[total];
            var originals = new HashSet<ZLinkClientServerClientRuntime.SubmissionCancellation>(
                ReferenceEqualityComparer.Instance
            );
            for (var i = 0; i < total; i++)
            {
                rentedAll[i] = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
                    CancellationToken.None
                );
                originals.Add(rentedAll[i]);
            }
            for (var i = 0; i < total; i++)
                rentedAll[i].Complete();

            var reRented = new ZLinkClientServerClientRuntime.SubmissionCancellation[total];
            for (var i = 0; i < total; i++)
            {
                reRented[i] = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
                    CancellationToken.None
                );
                if (originals.Contains(reRented[i]))
                    recycledCount++;
            }
            for (var i = 0; i < total; i++)
                reRented[i].Dispose();
        });
        capCheck.Start();
        capCheck.Join();

        // 1 thread-local spare + MaxPooledSubmissions in the shared pool.
        Assert.Equal(cap + 1, recycledCount);
    }

    [Fact]
    public async Task CompletedBackpressuredSubmission_DoesNotReturnToPool()
    {
        ZLinkClientServerClientRuntime.SubmissionCancellation.ClearPoolForTests();
        using var errors = new ZLinkRuntimeErrorSink();
        using var draining = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );

        // 1. Backpressured request that succeeds must NOT return its SubmissionCancellation to the pool.
        var reqSubmission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        var reqToken = reqSubmission.Token;
        var reqAdmitted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var reqReply = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var reqWaiting = client
            .AwaitBackpressuredReplyAsync(
                reqAdmitted.Task,
                reqReply.Task,
                TimeSpan.FromSeconds(5),
                CancellationToken.None,
                null,
                draining.Token,
                reqSubmission
            )
            .AsTask();
        reqAdmitted.SetResult();
        reqReply.SetResult(Array.Empty<Message>());
        Assert.Empty(await reqWaiting.WaitAsync(TimeSpan.FromSeconds(2)));

        using var afterReq = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        Assert.NotSame(reqSubmission, afterReq);
        Assert.NotEqual(reqToken, afterReq.Token);

        // 2. Backpressured send that succeeds must NOT return its SubmissionCancellation to the pool.
        var sendSubmission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        var sendToken = sendSubmission.Token;
        var sendAdmitted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var sendWaiting = client
            .AwaitBackpressuredSendAsync(
                sendAdmitted.Task,
                "notice",
                CancellationToken.None,
                draining.Token,
                sendSubmission
            )
            .AsTask();
        sendAdmitted.SetResult();
        var sendResult = await sendWaiting.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(ZLinkOneWaySubmitStatus.Submitted, sendResult.Status);

        using var afterSend = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        Assert.NotSame(sendSubmission, afterSend);
        Assert.NotEqual(sendToken, afterSend.Token);
    }

    [Fact]
    public async Task ClientServerRequestAsync_PlacesErrorsOnAdmittedAndReplyWithoutThrowingSynchronously()
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect("tcp://127.0.0.1:1")
        );
        await using var provider = services.BuildServiceProvider();
        var registration = provider.GetRequiredService<ZLinkFrameworkRegistration>();
        registration.Codecs.AddSerializer(
            "application/x-throw",
            new ThrowingRequestSerializer(),
            static type => type == typeof(UnserializableRequest)
        );
        var clientRuntime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        var route = provider.GetRequiredService<IZLinkRouteClient>();

        try
        {
            // 1. No ready server: Async() does not throw synchronously; both Admitted and Reply fail.
            var noServerRequest = route
                .RequestToChannel("work", new EchoRequest("no-server"))
                .Timeout(TimeSpan.FromMilliseconds(50))
                .Async<EchoReply>();
            var noServerAdmittedError = await Assert.ThrowsAsync<ZLinkFrameworkException>(
                async () =>
                    await noServerRequest.Admitted
            );
            var noServerReplyError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await noServerRequest
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, noServerAdmittedError.Kind);
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, noServerReplyError.Kind);

            // 2. Serialization failure: Async() does not throw synchronously; both Admitted and Reply fail.
            var serializeRequest = route
                .RequestToChannel("work", new UnserializableRequest())
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoReply>();
            var serializeAdmittedError = await Assert.ThrowsAsync<InvalidOperationException>(
                async () =>
                    await serializeRequest.Admitted
            );
            var serializeReplyError = await Assert.ThrowsAsync<InvalidOperationException>(
                async () =>
                    await serializeRequest
            );
            Assert.Contains("boom-serialize", serializeAdmittedError.Message);
            Assert.Contains("boom-serialize", serializeReplyError.Message);

            // 3. Pre-canceled token: Async() does not throw synchronously; both Admitted and Reply cancel.
            using var canceled = new CancellationTokenSource();
            canceled.Cancel();
            var canceledRequest = route
                .RequestToChannel("work", new EchoRequest("canceled"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoReply>(canceled.Token);
            var canceledReplyTask = canceledRequest.AsTask();
            Assert.True(canceledReplyTask.IsCanceled);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await canceledRequest.Admitted
            );
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await canceledReplyTask
            );
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
        }

        // 4. Shutting down / stopped runtime: Async() does not throw synchronously; both Admitted and Reply fail with ShuttingDown.
        var shutdownRequest = route
            .RequestToChannel("work", new EchoRequest("stopped"))
            .Timeout(TimeSpan.FromSeconds(5))
            .Async<EchoReply>();
        var shutdownAdmittedError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await shutdownRequest.Admitted
        );
        var shutdownReplyError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await shutdownRequest
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, shutdownAdmittedError.Kind);
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, shutdownReplyError.Kind);
    }

    private sealed record UnserializableRequest;

    private sealed class ThrowingRequestSerializer
        : Zlink.Framework.Contracts.Codecs.IZLinkMessageSerializer
    {
        public Zlink.Framework.Contracts.Codecs.ZLinkEncodedPayload Serialize(
            object value,
            Type type
        ) => throw new InvalidOperationException("boom-serialize");

        public object? Deserialize(
            Zlink.Framework.Contracts.Codecs.ZLinkEncodedPayload payload,
            Type type
        ) => throw new NotSupportedException();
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
        using var errors = new ZLinkRuntimeErrorSink();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
            timeProvider: time
        );
        var calls = Enumerable
            .Range(0, 1000)
            .Select(_ =>
                client
                    .RequestRecordAsync(
                        new Message(0),
                        TimeSpan.FromSeconds(1),
                        CancellationToken.None
                    )
                    .AsTask()
            )
            .ToArray();
        Assert.Equal(1000, client.ActiveDeadlineCount);
        Assert.Equal(1, time.TimerCreations);
        time.AdvanceMonotonic(TimeSpan.FromSeconds(1));
        foreach (var call in calls)
        {
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                call.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
        }
        Assert.Equal(0, client.ActiveDeadlineCount);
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
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );
        await client.DisposeAsync();
        var part = Message.From("rejected-registration");
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            client
                .RequestRecordAsync(part, TimeSpan.FromSeconds(1), CancellationToken.None)
                .AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
        Assert.True(MessageTestAssertions.IsDisposed(part));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RequestSourcePartsAreReleasedWhenCancellationPreventsProduction(
        bool cancelDuringCall
    )
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ClientServerChannelRuntimeTests),
                nameof(RequestSourcePartsAreReleasedWhenCancellationPreventsProduction)
            )
        )
            return;

        await using var pollerLease = TestUnderlyingSocketPoller.CreateLease();
        using var errors = new ZLinkRuntimeErrorSink();
        await using var baseContext = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        var holdLane = 0;
        var laneEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var laneRelease = new ManualResetEventSlim(false);
        var spyContext = new SingleDealerClientTests.InterceptingDealerRuntimeContext(
            baseContext,
            inner =>
            {
                if (Volatile.Read(ref holdLane) != 0)
                {
                    laneEntered.TrySetResult();
                    laneRelease.Wait(TimeSpan.FromSeconds(5));
                }
                return inner.ConnectionAttemptsSnapshot();
            }
        );
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            spyContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );
        using var cancellation = new CancellationTokenSource();
        Volatile.Write(ref holdLane, 1);
        var ownerTurn = Task.Run(() => _ = client.SnapshotConnections());
        await laneEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        if (!cancelDuringCall)
            cancellation.Cancel();
        var part = Message.From("canceled-production");
        var request = client
            .RequestRecordAsync(part, TimeSpan.FromSeconds(1), cancellation.Token)
            .AsTask();
        if (cancelDuringCall)
            cancellation.Cancel();
        Volatile.Write(ref holdLane, 0);
        laneRelease.Set();
        await ownerTurn;
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => request);
        Assert.True(
            SpinWait.SpinUntil(
                () => MessageTestAssertions.IsDisposed(part),
                TimeSpan.FromSeconds(5)
            )
        );
        Assert.Equal(0, client.ActiveDeadlineCount);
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
    [RepeatData(5)]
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
    [RepeatData(5)]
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
    [RepeatData(5)]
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

    [Fact]
    public async Task ClientSendWaitingForReadyEndsOnClientDisposal()
    {
        await using var client = CreateClient("tcp://127.0.0.1:0");
        var runtime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var transport = runtime.GetClientServerClientRuntime("work");
            Assert.Equal(1, transport.ConnectedEndpointCount);
            var send = client
                .GetRequiredService<IZLinkRouteClient>()
                .SendToChannel("work", new EchoSend("client-disposal"))
                .Async()
                .AsTask();
            Assert.False(send.IsCompleted);
            await transport.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, transport.ReadyCount);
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
            Assert.Equal(1, clientTransport.ReadyCount);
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
    [InlineData("send", 512, 512, 4096)]
    [InlineData("request", 512, 512, 4096)]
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

            static Message EncodeRecord(IReadOnlyList<Message> parts)
            {
                try
                {
                    return ZLinkRecordCodec.Encode(ZLinkRecordKind.Channel, parts);
                }
                finally
                {
                    ZLinkMessageParts.DisposeAll(parts);
                }
            }

            if (path == "send")
            {
                var sendDenied = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                    await transport.SendRecordAsync(
                        EncodeRecord(Parts(sendHead, bound + 1)),
                        CancellationToken.None
                    )
                );
                Assert.Equal(ZLinkFrameworkErrorKind.Rejected, sendDenied.Kind);
                Assert.False(probe.Received.Task.IsCompleted);

                await transport.SendRecordAsync(
                    EncodeRecord(Parts(sendHead, bound)),
                    CancellationToken.None
                );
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
                    var unexpected = await transport.RequestRecordAsync(
                        EncodeRecord(Parts(requestHead, bound + 1)),
                        timeout,
                        CancellationToken.None
                    );
                    ZLinkMessageParts.DisposeAll(unexpected);
                });
                Assert.Equal(ZLinkFrameworkErrorKind.Rejected, requestDenied.Kind);
                Assert.Equal(0, probe.Requests);

                var accepted = await transport.RequestRecordAsync(
                    EncodeRecord(Parts(requestHead, bound)),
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
        await using var server = CreateLargeReplyServer(0, maximumMessageBytes: 4096);
        server
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .DispatchOptions.Diagnostics.SetLevel(diagnosticsLevel);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();

        await serverRuntime.StartAsync(CancellationToken.None);
        var serverState = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
        var endpoint = (
            await GetServerBundle(serverState, "work").ClientServerServer!.ReadAsync()
        ).AdvertisedEndpoint;
        await using var client = CreateClient(endpoint, maximumMessageBytes: 512);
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
    public async Task CancellationIgnoringRequestHandler_RepliesBeforeForcedStopReturns()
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
            Assert.False(stop.IsCompleted);
            blocking.Release.TrySetResult();
            await blocking.Completed.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal("late", (await request).Value);
            await stop.WaitAsync(TimeSpan.FromSeconds(3));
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

            Assert.Equal(1, transport.ConnectedEndpointCount);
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
                () => transport.SnapshotConnections().Single().Weight == 0,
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
            // Spec 01-runtime-monitoring §5: ReadyTargetCount counts every ready target
            // including weight 0; IsReady requires weight > 0.
            Assert.Equal(1, status.ReadyTargetCount);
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
            // Spec 01-runtime-monitoring §5 (d9ec0d8369): a Store-less ClientAndServer
            // preparing to stop appears to its own DEALER as weight 0 (not Draining),
            // keeping State == Ready and ReadyTargetCount == 1 while IsReady becomes false.
            var firstChange = WaitForTargetWeightAsync(events, 0);
            var secondChange = WaitForTargetWeightAsync(secondEvents, 0);
            var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
            await GetServerBundle(state, "work").ClientServerServer!.MarkDrainingAsync();

            Assert.True(await firstChange);
            Assert.True(await secondChange);
            var firstTarget = Assert.Single(events.Current.Status.Targets);
            var secondTarget = Assert.Single(secondEvents.Current.Status.Targets);
            Assert.Equal(ZLinkPeerState.Ready, firstTarget.State);
            Assert.Equal(0, firstTarget.Weight);
            Assert.Null(firstTarget.UnavailableReason);
            Assert.Equal(1, events.Current.Status.ReadyTargetCount);
            Assert.Equal(ZLinkPeerState.Ready, secondTarget.State);
            Assert.Equal(0, secondTarget.Weight);
            Assert.False(events.Current.Status.IsReady);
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
        var locationProvider = new ZLinkInMemoryLocationStore();
        await using var provider = CreateAutomaticClientAndServer(locationProvider, "local");
        var locationRuntime = provider.GetRequiredService<ZLinkLocationRuntime>();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var discovery = provider.GetRequiredService<ZLinkLocationAutoConnectHost>();
        var monitoring = provider.GetRequiredService<IZLinkClientServerRuntime>();
        provider
            .GetRequiredService<ZLinkFrameworkHostLifecycleState>()
            .TransitionTo(ZLinkFrameworkRuntimeState.Serving);
        await locationRuntime.StartAsync(RoutingId.From("retire-owner"));
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var started = await runtime.EnsureStartedStateAsync(CancellationToken.None);
            await discovery.StartAsync(started);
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
            Assert.True(await discovery.MarkDrainingAsync());
            Assert.True(await WaitForTargetStateAsync(observer, ZLinkPeerState.Draining));
            var target = Assert.Single(observer.Current.Status.Targets);
            Assert.Equal(ZLinkTopologyReason.Draining, target.UnavailableReason);
            Assert.False(observer.Current.Status.IsReady);
            await WaitUntilAsync(
                transport,
                () => transport.SnapshotConnections().Single().Weight == 0,
                TimeSpan.FromSeconds(2)
            );
            var route = provider.GetRequiredService<IZLinkRouteClient>();
            var requestError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await route
                    .RequestToChannel("work", new EchoRequest("retiring"))
                    .Timeout(TimeSpan.FromMilliseconds(200))
                    .Async<EchoReply>()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, requestError.Kind);
        }
        finally
        {
            await discovery.StopAsync();
            await runtime.StopAsync(CancellationToken.None);
            await locationRuntime.StopAsync();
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
            Assert.Equal(1, excluded.ReadyTargetCount);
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
            await WaitUntilAsync(
                transport,
                () => transport.SnapshotConnections().Single().Weight == 0,
                TimeSpan.FromSeconds(5)
            );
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

    private static async Task<bool> WaitForTargetWeightAsync(
        IAsyncEnumerator<ZLinkObservedStatus<ZLinkClientServerStatus>> observer,
        int expectedWeight
    )
    {
        while (await observer.MoveNextAsync())
            if (observer.Current.Status.Targets.Any(target => target.Weight == expectedWeight))
                return true;
        return false;
    }

    [Fact]
    public async Task AutomaticClient_UsesDedicatedDescriptorAndActualBoundEndpoint()
    {
        var locationProvider = new ZLinkInMemoryLocationStore();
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
        var inner = new ZLinkInMemoryLocationStore();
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
        var inner = new ZLinkInMemoryLocationStore();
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

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AutomaticClient_SelectsAcrossPositiveWeightReadyServers(
        bool secondWeightArrivesLate
    )
    {
        var locationProvider = new ZLinkInMemoryLocationStore();
        var store = new ZLinkProviderLocationRepository(locationProvider);
        await using var first = CreateAutomaticServer(locationProvider, "first", weight: 100);
        await using var second = CreateAutomaticServer(
            locationProvider,
            "second",
            weight: secondWeightArrivesLate ? 100 : 300
        );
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
            if (secondWeightArrivesLate)
                await WaitUntilAsync(
                    clientTransport,
                    () =>
                        clientTransport.ReadyCount == 3
                        && HasAppliedPeerWeights(clientTransport, 0, 100, 100),
                    TimeSpan.FromSeconds(10)
                );
            var weightsApplied = WaitUntilAsync(
                clientTransport,
                () =>
                    clientTransport.ReadyCount == 3
                    && HasAppliedPeerWeights(clientTransport, 0, 100, 300),
                TimeSpan.FromSeconds(10)
            );
            if (secondWeightArrivesLate)
            {
                // Three Ready servers, two of them positive, are not enough: a selection made
                // now would still use the default weight for the second server.
                Assert.False(weightsApplied.IsCompleted);
                second.GetRequiredService<IZLinkRouteMeshRuntimeOptions>().Channel("work").Weight =
                    300;
            }
            await weightsApplied;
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
                () => HasAppliedPeerWeights(clientTransport, 0, 0, 300),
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
    public async Task AutomaticClient_RetainsZeroWeightConnectionUntilFinalReplyThenRemovesIntent()
    {
        var store = new ZLinkInMemoryLocationStore();
        var repository = new ZLinkProviderLocationRepository(store);
        var probe = new BlockingRequestProbe();
        await using var server = CreateAutomaticBlockingServer(store, probe, "draining");
        await using var client = CreateAutomaticClient(store, TimeSpan.FromMilliseconds(10));
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        var serverLocations = server.GetRequiredService<ZLinkLocationRuntime>();
        var clientLocations = client.GetRequiredService<ZLinkLocationRuntime>();
        var serverDiscovery = server.GetRequiredService<ZLinkLocationAutoConnectHost>();
        var clientDiscovery = client.GetRequiredService<ZLinkLocationAutoConnectHost>();
        await serverLocations.StartAsync(RoutingId.From("draining-owner"));
        await clientLocations.StartAsync(RoutingId.From("draining-client"));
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
                (await repository.ListClientServersAsync("work", new ZLinkPageRequest(16))).Items
            );
            server
                .GetRequiredService<ZLinkFrameworkRegistration>()
                .Channels["work"]
                .Server!.ListenPort = new Uri(descriptor.Endpoint).Port;
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );

            var request = client
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new BlockingRequest("last-reply"))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async<EchoReply>()
                .AsTask();
            await probe.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            server.GetRequiredService<IZLinkRouteMeshRuntimeOptions>().Channel("work").Weight = 0;
            await WaitUntilAsync(
                transport,
                () => HasAppliedPeerWeights(transport, 0),
                TimeSpan.FromSeconds(5)
            );
            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                await repository.RemoveClientServerAsync(
                    new ZLinkClientServerServerDescriptorKey("work", descriptor.ServerRid),
                    serverLocations.OwnerToken
                )
            );

            await WaitUntilAsync(
                transport,
                () =>
                    transport.SnapshotConnections().SingleOrDefault()
                        is null
                            or { DescriptorRevision: 0 },
                TimeSpan.FromSeconds(5)
            );
            Assert.True(transport.SnapshotConnections().Single().Ready);
            Assert.Equal(1, transport.ReadyCount);
            Assert.False(request.IsCompleted);
            probe.Release.TrySetResult();
            Assert.Equal("last-reply", (await request.WaitAsync(TimeSpan.FromSeconds(5))).Value);

            server.GetRequiredService<IZLinkRouteMeshRuntimeOptions>().Channel("work").Weight = 100;
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 0,
                TimeSpan.FromSeconds(5)
            );
        }
        finally
        {
            probe.Release.TrySetResult();
            await clientDiscovery.StopAsync();
            await serverDiscovery.StopAsync();
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
            await clientLocations.StopAsync();
            await serverLocations.StopAsync();
        }
    }

    [Fact]
    public async Task AutomaticClient_LocalAliasDoesNotDisconnectRemoteZeroWeightFinalReply()
    {
        var store = new ZLinkInMemoryLocationStore();
        var repository = new ZLinkProviderLocationRepository(store);
        var probe = new BlockingRequestProbe();
        await using var local = CreateAutomaticClientAndServer(store, "local", weight: 0);
        await using var remote = CreateAutomaticBlockingServer(store, probe, "remote");
        var providers = new[] { local, remote };
        var runtimes = providers
            .Select(provider => provider.GetRequiredService<ZLinkFrameworkRuntime>())
            .ToArray();
        var locations = providers
            .Select(provider => provider.GetRequiredService<ZLinkLocationRuntime>())
            .ToArray();
        var discoveries = providers
            .Select(provider => provider.GetRequiredService<ZLinkLocationAutoConnectHost>())
            .ToArray();
        foreach (var location in locations)
            await location.StartAsync(RoutingId.From(Guid.NewGuid().ToString("N")));
        foreach (var runtime in runtimes)
            await runtime.StartAsync(CancellationToken.None);
        try
        {
            for (var index = 0; index < providers.Length; index++)
                await discoveries[index]
                    .StartAsync(
                        await runtimes[index].EnsureStartedStateAsync(CancellationToken.None)
                    );

            var remoteDescriptor = Assert.Single(
                (
                    await repository.ListClientServersAsync("work", new ZLinkPageRequest(16))
                ).Items.Where(row => row.OwnerId == locations[1].OwnerId)
            );
            var localRuntime = runtimes[0];
            var localEndpoint = localRuntime
                .GetListenerStatus(ZLinkListenerKind.ClientServer, "work")
                .Endpoint!;
            var manualLocalAlias = $"tcp://localhost:{new Uri(localEndpoint).Port}";
            var transport = localRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 2 && HasAppliedPeerWeights(transport, 0, 100),
                TimeSpan.FromSeconds(5)
            );

            var request = local
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new BlockingRequest("remote-final-reply"))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async<EchoReply>()
                .AsTask();
            await probe.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            remote.GetRequiredService<IZLinkRouteMeshRuntimeOptions>().Channel("work").Weight = 0;
            await WaitUntilAsync(
                transport,
                () => HasAppliedPeerWeights(transport, 0, 0),
                TimeSpan.FromSeconds(5)
            );
            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                await repository.RemoveClientServerAsync(
                    new ZLinkClientServerServerDescriptorKey("work", remoteDescriptor.ServerRid),
                    locations[1].OwnerToken
                )
            );
            await WaitUntilAsync(
                transport,
                () =>
                    transport
                        .SnapshotConnections()
                        .Any(row =>
                            row.Endpoint == remoteDescriptor.Endpoint && row.DescriptorRevision == 0
                        ),
                TimeSpan.FromSeconds(5)
            );

            transport.AddManual(manualLocalAlias);
            await WaitUntilAsync(
                transport,
                () =>
                    transport.ConnectedEndpointCount == 2
                    && transport
                        .SnapshotConnections()
                        .Any(row => row.Endpoint == manualLocalAlias && row.Ready)
                    && transport
                        .SnapshotConnections()
                        .Any(row => row.Endpoint == remoteDescriptor.Endpoint && row.Ready),
                TimeSpan.FromSeconds(5)
            );
            probe.Release.TrySetResult();
            Assert.Equal(
                "remote-final-reply",
                (await request.WaitAsync(TimeSpan.FromSeconds(5))).Value
            );
        }
        finally
        {
            probe.Release.TrySetResult();
            foreach (var discovery in discoveries.Reverse())
                await discovery.StopAsync();
            foreach (var runtime in runtimes.Reverse())
                await runtime.StopAsync(CancellationToken.None);
            foreach (var location in locations.Reverse())
                await location.StopAsync();
        }
    }

    [Fact]
    public async Task AutomaticClient_RemovingManualEndpointDoesNotDisconnectDrainingAutomaticEndpoint()
    {
        var automaticStore = new ZLinkInMemoryLocationStore();
        var manualStore = new ZLinkInMemoryLocationStore();
        var automaticRepository = new ZLinkProviderLocationRepository(automaticStore);
        var manualRepository = new ZLinkProviderLocationRepository(manualStore);
        var probe = new BlockingRequestProbe();
        await using var automaticServer = CreateAutomaticBlockingServer(
            automaticStore,
            probe,
            "manual-drain"
        );
        await using var manualServer = CreateAutomaticServer(
            manualStore,
            "manual-target",
            weight: 0
        );
        await using var client = CreateAutomaticClient(
            automaticStore,
            TimeSpan.FromMilliseconds(10)
        );
        var providers = new[] { automaticServer, manualServer, client };
        var discoveries = providers
            .Select(provider => provider.GetRequiredService<ZLinkLocationAutoConnectHost>())
            .ToArray();
        var runtimes = providers
            .Select(provider => provider.GetRequiredService<ZLinkFrameworkRuntime>())
            .ToArray();
        var locations = providers
            .Select(provider => provider.GetRequiredService<ZLinkLocationRuntime>())
            .ToArray();
        foreach (var location in locations)
            await location.StartAsync(RoutingId.From(Guid.NewGuid().ToString("N")));
        foreach (var runtime in runtimes)
            await runtime.StartAsync(CancellationToken.None);
        try
        {
            for (var index = 0; index < providers.Length; index++)
                await discoveries[index]
                    .StartAsync(
                        await runtimes[index].EnsureStartedStateAsync(CancellationToken.None)
                    );
            var automaticDescriptor = Assert.Single(
                (
                    await automaticRepository.ListClientServersAsync(
                        "work",
                        new ZLinkPageRequest(16)
                    )
                ).Items
            );
            var manualDescriptor = Assert.Single(
                (
                    await manualRepository.ListClientServersAsync("work", new ZLinkPageRequest(16))
                ).Items
            );
            automaticServer
                .GetRequiredService<ZLinkFrameworkRegistration>()
                .Channels["work"]
                .Server!.ListenPort = new Uri(automaticDescriptor.Endpoint).Port;
            manualServer
                .GetRequiredService<ZLinkFrameworkRegistration>()
                .Channels["work"]
                .Server!.ListenPort = new Uri(manualDescriptor.Endpoint).Port;
            var transport = runtimes[2].GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            transport.AddManual(manualDescriptor.Endpoint);
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 2,
                TimeSpan.FromSeconds(5)
            );

            var request = client
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new BlockingRequest("manual-remove-drain"))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async<EchoReply>()
                .AsTask();
            await probe.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            automaticServer
                .GetRequiredService<IZLinkRouteMeshRuntimeOptions>()
                .Channel("work")
                .Weight = 0;
            await WaitUntilAsync(
                transport,
                () => HasAppliedPeerWeights(transport, 0, 0),
                TimeSpan.FromSeconds(5)
            );
            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                await automaticRepository.RemoveClientServerAsync(
                    new ZLinkClientServerServerDescriptorKey("work", automaticDescriptor.ServerRid),
                    locations[0].OwnerToken
                )
            );
            await WaitUntilAsync(
                transport,
                () =>
                    transport
                        .SnapshotConnections()
                        .Any(row =>
                            row.Endpoint == automaticDescriptor.Endpoint
                            && row.DescriptorRevision == 0
                        ),
                TimeSpan.FromSeconds(5)
            );

            transport.RemoveManual(manualDescriptor.Endpoint);
            await WaitUntilAsync(
                transport,
                () =>
                    transport
                        .SnapshotConnections()
                        .Any(row =>
                            row.Endpoint == automaticDescriptor.Endpoint
                            && row.DescriptorRevision == 0
                        )
                    && transport
                        .SnapshotConnections()
                        .All(row => row.Endpoint != manualDescriptor.Endpoint),
                TimeSpan.FromSeconds(5)
            );
            Assert.Contains(
                transport.SnapshotConnections(),
                row => row.Endpoint == automaticDescriptor.Endpoint && row.DescriptorRevision == 0
            );
            Assert.DoesNotContain(
                transport.SnapshotConnections(),
                row => row.Endpoint == manualDescriptor.Endpoint
            );
            probe.Release.TrySetResult();
            Assert.Equal(
                "manual-remove-drain",
                (await request.WaitAsync(TimeSpan.FromSeconds(5))).Value
            );
        }
        finally
        {
            probe.Release.TrySetResult();
            foreach (var discovery in discoveries.Reverse())
                await discovery.StopAsync();
            foreach (var runtime in runtimes.Reverse())
                await runtime.StopAsync(CancellationToken.None);
            foreach (var location in locations.Reverse())
                await location.StopAsync();
        }
    }

    [Fact]
    public async Task AutomaticClient_AppliesOwnerLeaseTtlAfterStoreRecoveryBeforeRemovingMissingEndpoint()
    {
        var inner = new ZLinkInMemoryLocationStore();
        var repository = new ZLinkProviderLocationRepository(inner);
        var store = new SwitchableScanFailureLocationStore(inner);
        var time = new ControllableTimeProvider();
        var pollInterval = TimeSpan.FromMilliseconds(13);
        await using var server = CreateAutomaticServer(inner, "recovering");
        await using var client = CreateAutomaticClient(store, pollInterval, time);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        var serverLocations = server.GetRequiredService<ZLinkLocationRuntime>();
        var clientLocations = client.GetRequiredService<ZLinkLocationRuntime>();
        var serverDiscovery = server.GetRequiredService<ZLinkLocationAutoConnectHost>();
        var clientDiscovery = client.GetRequiredService<ZLinkLocationAutoConnectHost>();
        ServiceProvider? addedServer = null;
        await serverLocations.StartAsync(RoutingId.From("recovery-owner"));
        await clientLocations.StartAsync(RoutingId.From("recovery-client"));
        await serverRuntime.StartAsync(CancellationToken.None);
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            await serverDiscovery.StartAsync(
                await serverRuntime.EnsureStartedStateAsync(CancellationToken.None)
            );
            var firstPollArmed = time.WaitForNextTimerAsync(pollInterval);
            await clientDiscovery.StartAsync(
                await clientRuntime.EnsureStartedStateAsync(CancellationToken.None)
            );
            await firstPollArmed.WaitAsync(TimeSpan.FromSeconds(5));
            var descriptor = Assert.Single(
                (await repository.ListClientServersAsync("work", new ZLinkPageRequest(16))).Items
            );
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );

            store.FailScans = true;
            time.Advance(pollInterval);
            await store.FailureObserved.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                await repository.RemoveClientServerAsync(
                    new ZLinkClientServerServerDescriptorKey("work", descriptor.ServerRid),
                    serverLocations.OwnerToken
                )
            );
            addedServer = CreateAutomaticServer(inner, "recovery-new");
            var addedLocations = addedServer.GetRequiredService<ZLinkLocationRuntime>();
            var addedRuntime = addedServer.GetRequiredService<ZLinkFrameworkRuntime>();
            var addedDiscovery = addedServer.GetRequiredService<ZLinkLocationAutoConnectHost>();
            await addedLocations.StartAsync(RoutingId.From("recovery-new-owner"));
            await addedRuntime.StartAsync(CancellationToken.None);
            await addedDiscovery.StartAsync(
                await addedRuntime.EnsureStartedStateAsync(CancellationToken.None)
            );
            var addedDescriptor = Assert.Single(
                (await repository.ListClientServersAsync("work", new ZLinkPageRequest(16))).Items,
                row => row.OwnerId == addedLocations.OwnerId
            );
            async Task<ZLinkClientServerServerDescriptor> UpdateAddedWeightAsync(
                int weight,
                ulong priorRevision
            )
            {
                addedServer
                    .GetRequiredService<IZLinkRouteMeshRuntimeOptions>()
                    .Channel("work")
                    .Weight = weight;
                var started = Stopwatch.GetTimestamp();
                while (Stopwatch.GetElapsedTime(started) < TimeSpan.FromSeconds(5))
                {
                    var row = (
                        await repository.ListClientServersAsync("work", new ZLinkPageRequest(16))
                    ).Items.Single(candidate => candidate.OwnerId == addedLocations.OwnerId);
                    if (row.Weight == weight && row.DescriptorRevision > priorRevision)
                        return row;
                    await Task.Delay(10);
                }
                throw new TimeoutException("Updated recovery descriptor was not published.");
            }
            async Task WaitForSnapshotRevisionAsync(ZLinkClientServerServerDescriptor expected) =>
                await WaitUntilAsync(
                    transport,
                    () =>
                        transport
                            .SnapshotConnections()
                            .Any(row =>
                                row.Endpoint == expected.Endpoint
                                && row.DescriptorRevision == expected.DescriptorRevision
                            ),
                    TimeSpan.FromSeconds(5)
                );
            addedServer
                .GetRequiredService<ZLinkFrameworkRegistration>()
                .Channels["work"]
                .Server!.ListenPort = new Uri(addedDescriptor.Endpoint).Port;
            store.FailScans = false;
            time.Advance(pollInterval);
            await store.SuccessObserved.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await WaitForSnapshotRevisionAsync(addedDescriptor);
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 2,
                TimeSpan.FromSeconds(5)
            );
            Assert.Equal(2, transport.ReadyCount);

            time.AdvanceMonotonicWithoutTimers(TimeSpan.FromSeconds(20));
            store.FailScans = true;
            time.Advance(pollInterval);
            await WaitUntilAsync(transport, () => store.FailureCount >= 2, TimeSpan.FromSeconds(5));
            var secondRecoveryDescriptor = await UpdateAddedWeightAsync(
                90,
                addedDescriptor.DescriptorRevision
            );
            store.FailScans = false;
            time.Advance(pollInterval);
            await WaitUntilAsync(transport, () => store.SuccessCount >= 2, TimeSpan.FromSeconds(5));
            await WaitForSnapshotRevisionAsync(secondRecoveryDescriptor);

            // Recovery 1's TTL ends around fake t=30s. Recovery 2 started around
            // t=20s, so this scan starts and completes after the first deadline but
            // before recovery 2's t=50s deadline; the old endpoint must remain.
            time.AdvanceMonotonicWithoutTimers(TimeSpan.FromSeconds(10));
            store.BlockNextSuccessfulScan();
            time.Advance(pollInterval);
            await store.ScanStarted.WaitAsync(TimeSpan.FromSeconds(5));
            var betweenRecoveryDeadlines = await UpdateAddedWeightAsync(
                80,
                secondRecoveryDescriptor.DescriptorRevision
            );
            store.ReleaseScan();
            await WaitForSnapshotRevisionAsync(betweenRecoveryDeadlines);
            Assert.Equal(2, transport.ReadyCount);

            store.BlockNextSuccessfulScan();
            time.Advance(pollInterval);
            await store.ScanStarted.WaitAsync(TimeSpan.FromSeconds(5));
            var boundaryRevision = await UpdateAddedWeightAsync(
                70,
                betweenRecoveryDeadlines.DescriptorRevision
            );
            time.AdvanceMonotonicWithoutTimers(TimeSpan.FromSeconds(30));
            store.ReleaseScan();
            await WaitForSnapshotRevisionAsync(boundaryRevision);
            Assert.Equal(2, transport.ReadyCount);

            var expiredGraceRevision = await UpdateAddedWeightAsync(
                60,
                boundaryRevision.DescriptorRevision
            );
            time.Advance(pollInterval);
            await WaitForSnapshotRevisionAsync(expiredGraceRevision);
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
        }
        finally
        {
            if (addedServer is not null)
            {
                await addedServer.GetRequiredService<ZLinkLocationAutoConnectHost>().StopAsync();
                await addedServer
                    .GetRequiredService<ZLinkFrameworkRuntime>()
                    .StopAsync(CancellationToken.None);
                await addedServer.GetRequiredService<ZLinkLocationRuntime>().StopAsync();
                await addedServer.DisposeAsync();
            }
            await clientDiscovery.StopAsync();
            await serverDiscovery.StopAsync();
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
            await clientLocations.StopAsync();
            await serverLocations.StopAsync();
        }
    }

    [Fact]
    public async Task AutomaticClient_DisconnectsRemovedPositiveWeightEndpointAndRoutesToRemainingServer()
    {
        var locationStore = new ZLinkInMemoryLocationStore();
        var repository = new ZLinkProviderLocationRepository(locationStore);
        await using var removed = CreateAutomaticServer(locationStore, "removed");
        await using var remaining = CreateAutomaticServer(locationStore, "remaining");
        await using var client = CreateAutomaticClient(
            locationStore,
            TimeSpan.FromMilliseconds(10)
        );
        var providers = new[] { removed, remaining, client };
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
            var descriptors = (
                await repository.ListClientServersAsync("work", new ZLinkPageRequest(16))
            ).Items;
            var removedDescriptor = Assert.Single(
                descriptors,
                row => row.OwnerId == removed.GetRequiredService<ZLinkLocationRuntime>().OwnerId
            );
            var remainingDescriptor = Assert.Single(
                descriptors,
                row => row.OwnerId == remaining.GetRequiredService<ZLinkLocationRuntime>().OwnerId
            );
            foreach (
                var (provider, descriptor) in new[]
                {
                    (removed, removedDescriptor),
                    (remaining, remainingDescriptor),
                }
            )
                provider
                    .GetRequiredService<ZLinkFrameworkRegistration>()
                    .Channels["work"]
                    .Server!.ListenPort = new Uri(descriptor.Endpoint).Port;

            var runtime = client.GetRequiredService<ZLinkFrameworkRuntime>();
            var transport = runtime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 2,
                TimeSpan.FromSeconds(5)
            );
            Assert.Equal(
                ZLinkOwnerLeaseReleaseResult.Released,
                await repository.ReleaseOwnerLeaseAsync(
                    removed.GetRequiredService<ZLinkLocationRuntime>().OwnerToken
                )
            );
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            Assert.Contains(
                (await repository.ListClientServersAsync("work", new ZLinkPageRequest(16))).Items,
                row => row.ServerRid == removedDescriptor.ServerRid
            );
            Assert.Equal(
                remainingDescriptor.ServerRid,
                Assert.Single(transport.SnapshotConnections()).ServerRid
            );
            var reply = await client
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new EchoRequest("after-remove"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoReply>();
            Assert.Equal("remaining:after-remove", reply.Value);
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
    public async Task AutomaticClient_DoesNotReconnectAfterRemovedZeroWeightConnectionEnds()
    {
        var store = new ZLinkInMemoryLocationStore();
        var repository = new ZLinkProviderLocationRepository(store);
        await using var server = CreateAutomaticServer(store, "ended");
        await using var client = CreateAutomaticClient(store, TimeSpan.FromMilliseconds(10));
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        var serverLocations = server.GetRequiredService<ZLinkLocationRuntime>();
        var clientLocations = client.GetRequiredService<ZLinkLocationRuntime>();
        var serverDiscovery = server.GetRequiredService<ZLinkLocationAutoConnectHost>();
        var clientDiscovery = client.GetRequiredService<ZLinkLocationAutoConnectHost>();
        await serverLocations.StartAsync(RoutingId.From("ended-owner"));
        await clientLocations.StartAsync(RoutingId.From("ended-client"));
        await serverRuntime.StartAsync(CancellationToken.None);
        await clientRuntime.StartAsync(CancellationToken.None);
        var serverDiscoveryStopped = false;
        var serverRuntimeStopped = false;
        try
        {
            await serverDiscovery.StartAsync(
                await serverRuntime.EnsureStartedStateAsync(CancellationToken.None)
            );
            await clientDiscovery.StartAsync(
                await clientRuntime.EnsureStartedStateAsync(CancellationToken.None)
            );
            var descriptor = Assert.Single(
                (await repository.ListClientServersAsync("work", new ZLinkPageRequest(16))).Items
            );
            var port = new Uri(descriptor.Endpoint).Port;
            server
                .GetRequiredService<ZLinkFrameworkRegistration>()
                .Channels["work"]
                .Server!.ListenPort = port;
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 1,
                TimeSpan.FromSeconds(5)
            );
            server.GetRequiredService<IZLinkRouteMeshRuntimeOptions>().Channel("work").Weight = 0;
            await WaitUntilAsync(
                transport,
                () => HasAppliedPeerWeights(transport, 0),
                TimeSpan.FromSeconds(5)
            );
            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                await repository.RemoveClientServerAsync(
                    new ZLinkClientServerServerDescriptorKey("work", descriptor.ServerRid),
                    serverLocations.OwnerToken
                )
            );
            await WaitUntilAsync(
                transport,
                () =>
                    transport.SnapshotConnections().SingleOrDefault() is { DescriptorRevision: 0 },
                TimeSpan.FromSeconds(5)
            );
            Assert.Equal(1, transport.ReadyCount);

            await serverDiscovery.StopAsync();
            serverDiscoveryStopped = true;
            await serverRuntime.StopAsync(CancellationToken.None);
            serverRuntimeStopped = true;
            await WaitUntilAsync(
                transport,
                () => transport.ReadyCount == 0 && transport.SnapshotConnections().Count == 0,
                TimeSpan.FromSeconds(5)
            );

            await using var replacement = CreateBlockingServer(port);
            await replacement
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .StartAsync(CancellationToken.None);
            await Task.Delay(TimeSpan.FromMilliseconds(400));
            Assert.Equal(0, transport.ReadyCount);
            Assert.Empty(transport.SnapshotConnections());
        }
        finally
        {
            if (!serverDiscoveryStopped)
                await serverDiscovery.StopAsync();
            if (!serverRuntimeStopped)
                await serverRuntime.StopAsync(CancellationToken.None);
            await clientDiscovery.StopAsync();
            await clientRuntime.StopAsync(CancellationToken.None);
            await clientLocations.StopAsync();
            await serverLocations.StopAsync();
        }
    }

    [Fact]
    public async Task ManualAndAutomaticIntents_ShareAdmittedServerIdentity()
    {
        var locationProvider = new ZLinkInMemoryLocationStore();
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
            Assert.Equal(1, transport.ConnectedEndpointCount);

            transport.RemoveManual(descriptor.Endpoint);
            Assert.Equal(1, transport.ConnectedEndpointCount);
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
        var locationProvider = new ZLinkInMemoryLocationStore();
        var store = new ZLinkProviderLocationRepository(locationProvider);
        await using var server = CreateAutomaticServer(locationProvider, "restart");
        await using var client = CreateAutomaticClient(
            locationProvider,
            TimeSpan.FromMilliseconds(10)
        );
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

            await WaitUntilAsync(
                clientTransport,
                () =>
                    clientTransport
                        .SnapshotConnections()
                        .Where(static connection => connection.Ready)
                        .Select(static connection => connection.LifecycleGeneration)
                        .SequenceEqual([second.LifecycleGeneration]),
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

    // The weights the Core DEALER selects with, in ascending order. SnapshotConnections cannot
    // tell them apart from the descriptor weight it shows before a connection's first monitor
    // event. Core emits each weight event after it has applied the weight.
    private static bool HasAppliedPeerWeights(
        ZLinkClientServerClientRuntime transport,
        params int[] expected
    ) =>
        ZLinkStateLaneWait
            .AwaitStateLane(
                ClientLane(transport)
                    .RunAsync(() =>
                        MonitoredPeers(transport)
                            .Values.Where(static peer => peer.ConnectionId != 0)
                            .Select(static peer => peer.Weight)
                            .Order()
                            .ToArray()
                    )
            )
            .SequenceEqual(expected);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_lane")]
    private static extern ref ZLinkStateLane ClientLane(ZLinkClientServerClientRuntime transport);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_monitorByEndpoint")]
    private static extern ref Dictionary<
        string,
        ZLinkClientServerClientRuntime.EndpointMonitorState
    > MonitoredPeers(ZLinkClientServerClientRuntime transport);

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
        var locationProvider = new ZLinkInMemoryLocationStore();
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

            Assert.True(
                await local.GetRequiredService<ZLinkLocationAutoConnectHost>().MarkDrainingAsync()
            );
            // Waiting only on Ready is insufficient: SnapshotConnections flips Ready to false
            // as soon as Location Store polling delivers the Draining descriptor, while Core
            // DEALER continues routing to the local server until PeerWeightChanged(0) arrives
            // over the socket. Wait for both the Draining state and Core weight 0.
            var repository = new ZLinkProviderLocationRepository(locationProvider);
            var descriptors = await repository.ListClientServersAsync(
                "work",
                new ZLinkPageRequest(16)
            );
            var remoteRid = Assert
                .Single(
                    descriptors.Items,
                    static descriptor => descriptor.State == ZLinkFrameworkRuntimeState.Serving
                )
                .ServerRid;
            var drainingRid = Assert
                .Single(
                    descriptors.Items,
                    static descriptor => descriptor.State == ZLinkFrameworkRuntimeState.Draining
                )
                .ServerRid;
            await WaitUntilAsync(
                transport,
                () =>
                    IsDrainingTargetExcludedByCore(
                        transport.SnapshotConnections(),
                        remoteRid,
                        drainingRid
                    ),
                TimeSpan.FromSeconds(30)
            );
            var afterDrain = await route
                .RequestToChannel("work", new EchoRequest("after-drain"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoReply>();
            Assert.Equal("remote:after-drain", afterDrain.Value);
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

    internal static bool IsDrainingTargetExcludedByCore(
        IReadOnlyList<ZLinkClientServerConnectionSnapshot> connections,
        RoutingId servingRid,
        RoutingId drainingRid
    )
    {
        var ready = connections
            .Where(static connection => connection.Ready && connection.Weight > 0)
            .ToArray();
        if (ready.Length != 1 || !Equals(ready[0].ServerRid, servingRid))
            return false;

        var draining = connections
            .Where(connection => Equals(connection.ServerRid, drainingRid))
            .ToArray();
        return draining.Length == 1
            && draining[0].State == ZLinkClientServerServerState.Draining
            && !draining[0].Ready
            && draining[0].Weight == 0;
    }

    [Fact]
    public async Task AutomaticClient_DrainingDescriptorBeforeCorePeerWeightZero_StillLeavesTargetWeightedInCore()
    {
        using var routerContext = Systems.Zlink.Zlink.CreateContext();
        using var localRouter = CreateClientServerRouter(routerContext);
        using var remoteRouter = CreateClientServerRouter(routerContext);
        var localRid = RoutingId.From("drain-local");
        var remoteRid = RoutingId.From("drain-remote");
        localRouter.SetRoutingId(localRid);
        remoteRouter.SetRoutingId(remoteRid);
        localRouter.Options.PeerWeight = 100;
        remoteRouter.Options.PeerWeight = 100;
        localRouter.Bind("tcp://127.0.0.1:0");
        remoteRouter.Bind("tcp://127.0.0.1:0");
        var localEndpoint = localRouter.Options.LastEndpoint;
        var remoteEndpoint = remoteRouter.Options.LastEndpoint;

        await using var pollerLease = TestUnderlyingSocketPoller.CreateLease();
        await using var clientContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        var errors = new ZLinkRuntimeErrorSink();
        using var stop = new CancellationTokenSource();
        var taskRunner = new ZLinkRuntimeTaskRunner(errors, stop.Token);
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            clientContext,
            new ZLinkSocketConfig(),
            stop.Token,
            errors,
            taskRunner
        );

        var localServing = new ZLinkClientServerServerDescriptor(
            "work",
            localRid,
            1UL,
            1UL,
            localEndpoint,
            100,
            ZLinkFrameworkRuntimeState.Serving,
            string.Empty,
            "owner-local",
            1L,
            default
        );
        var remoteServing = new ZLinkClientServerServerDescriptor(
            "work",
            remoteRid,
            1UL,
            1UL,
            remoteEndpoint,
            100,
            ZLinkFrameworkRuntimeState.Serving,
            string.Empty,
            "owner-remote",
            1L,
            default
        );
        await client.ReplaceAutomaticAsync([localServing, remoteServing]);
        await WaitUntilAsync(client, () => client.ReadyCount == 2, TimeSpan.FromSeconds(30));

        // Deliver the Draining descriptor before the local ROUTER sends PeerWeight=0.
        // Ready drops to the remote server immediately, but Core DEALER still has local at weight 100.
        var localDraining = localServing with
        {
            DescriptorRevision = 2UL,
            Weight = 0,
            State = ZLinkFrameworkRuntimeState.Draining,
        };
        await client.ReplaceAutomaticAsync([localDraining, remoteServing]);

        var intermediate = client.SnapshotConnections();
        var readyOnly = intermediate.Where(static connection => connection.Ready).ToArray();
        Assert.Single(readyOnly);
        Assert.Equal(remoteRid, readyOnly[0].ServerRid);
        var localIntermediate = Assert.Single(
            intermediate,
            connection => Equals(connection.ServerRid, localRid)
        );
        Assert.Equal(ZLinkClientServerServerState.Draining, localIntermediate.State);
        Assert.Equal(100, localIntermediate.Weight);
        Assert.False(IsDrainingTargetExcludedByCore(intermediate, remoteRid, localRid));

        // Only after Core DEALER receives PeerWeight=0 from the local ROUTER is the target excluded.
        localRouter.Options.PeerWeight = 0;
        await WaitUntilAsync(
            client,
            () => IsDrainingTargetExcludedByCore(client.SnapshotConnections(), remoteRid, localRid),
            TimeSpan.FromSeconds(30)
        );
    }

    [Fact]
    public async Task AutomaticClient_DrainingDescriptorBeforeAnyMonitorEvent_ReportsDefaultPeerWeight()
    {
        var serverRid = RoutingId.From("srv-draining-unobserved");
        var endpoint = "tcp://127.0.0.1:1";

        await using var clientContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        var errors = new ZLinkRuntimeErrorSink();
        using var stop = new CancellationTokenSource();
        var taskRunner = new ZLinkRuntimeTaskRunner(errors, stop.Token);
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            clientContext,
            new ZLinkSocketConfig(),
            stop.Token,
            errors,
            taskRunner
        );

        var draining = new ZLinkClientServerServerDescriptor(
            "work",
            serverRid,
            1UL,
            1UL,
            endpoint,
            0,
            ZLinkFrameworkRuntimeState.Draining,
            string.Empty,
            "owner-local",
            1L,
            default
        );
        await client.ReplaceAutomaticAsync([draining]);

        var drainingSnapshot = Assert.Single(client.SnapshotConnections());
        Assert.Equal(ZLinkClientServerServerState.Draining, drainingSnapshot.State);
        Assert.Equal(100, drainingSnapshot.Weight);

        var servingZeroWeight = draining with
        {
            DescriptorRevision = 2UL,
            State = ZLinkFrameworkRuntimeState.Serving,
        };
        await client.ReplaceAutomaticAsync([servingZeroWeight]);

        var servingSnapshot = Assert.Single(client.SnapshotConnections());
        Assert.Equal(100, servingSnapshot.Weight);
    }

    [Fact]
    public async Task AutomaticClient_ExcludesSameProcessZeroWeightServer()
    {
        var locationProvider = new ZLinkInMemoryLocationStore();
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
                () => transport.ReadyCount == 2 && HasAppliedPeerWeights(transport, 0, 100),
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
        var store = new ZLinkInMemoryLocationStore();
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

    private static IRouterSocket CreateClientServerRouter(IContext context)
    {
        var router = context.CreateRouterSocket();
        // Match the production ClientServer server's duplicate-RID policy.
        router.Options.Handover = true;
        return router;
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
            using var monitor = dealer.MonitorOpen(SocketEvent.ConnectionReady);
            dealer.Connect(endpoint);
            using var poller = Systems.Zlink.Zlink.CreatePoller();
            poller.Add(monitor, PollEventFlags.PollIn, 1);
            Assert.True(poller.Wait(new PollEvent[1], TimeSpan.FromSeconds(5)) > 0);
            Assert.Equal(MonitorEventType.ConnectionReady, monitor.Recv(RecvFlags.DontWait)?.Event);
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

    private static ServiceProvider CreateAutomaticClient(
        IZLinkLocationStore store,
        TimeSpan? pollingInterval = null,
        TimeProvider? timeProvider = null
    )
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            if (timeProvider is not null)
                options.UseTestTimeProvider(timeProvider);
            options.AddLocationStore(store);
            if (pollingInterval is { } interval)
                options.ConfigureLocations().PollingInterval = interval;
            options.AddClientServerChannel("work").Client();
        });
        return services.BuildServiceProvider();
    }

    private static ServiceProvider CreateAutomaticBlockingServer(
        IZLinkLocationStore store,
        BlockingRequestProbe probe,
        string name
    )
    {
        var services = new ServiceCollection();
        services.AddSingleton(probe);
        services.AddSingleton(new ServerIdentity(name));
        services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(store);
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .AddRequestHandler<BlockingRequestHandler, BlockingRequest, EchoReply>();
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
            options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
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

    private sealed class SwitchableScanFailureLocationStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        private int _observedFailure;
        private int _failureCount;
        private int _successCount;
        private TaskCompletionSource? _scanRelease;
        private TaskCompletionSource _scanStarted = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        internal bool FailScans { get; set; }
        internal TaskCompletionSource FailureObserved { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource SuccessObserved { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal Task ScanStarted => Volatile.Read(ref _scanStarted).Task;
        internal int FailureCount => Volatile.Read(ref _failureCount);
        internal int SuccessCount => Volatile.Read(ref _successCount);

        internal void BlockNextSuccessfulScan()
        {
            Interlocked.Exchange(
                ref _scanStarted,
                new(TaskCreationOptions.RunContinuationsAsynchronously)
            );
            _scanRelease = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        internal void ReleaseScan() => Interlocked.Exchange(ref _scanRelease, null)?.TrySetResult();

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        ) => inner.WriteAsync(request, cancellationToken);

        public async ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (FailScans)
            {
                Volatile.Write(ref _observedFailure, 1);
                Interlocked.Increment(ref _failureCount);
                FailureObserved.TrySetResult();
                throw new InvalidOperationException("store unavailable");
            }

            if (Volatile.Read(ref _observedFailure) != 0)
            {
                Interlocked.Increment(ref _successCount);
                SuccessObserved.TrySetResult();
            }
            var release = Volatile.Read(ref _scanRelease);
            if (release is not null)
            {
                Volatile.Read(ref _scanStarted).TrySetResult();
                await release.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            return await inner.ScanAsync(request, cancellationToken).ConfigureAwait(false);
        }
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

    [Fact]
    public async Task DefaultClientServerAllows17MiBSendRequestAndReply()
    {
        const int payloadBytes = 17 * 1024 * 1024;
        const int sampleBytes = 16;
        var timeout = TimeSpan.FromSeconds(30);
        var expected = CreateDeterministicPayload(payloadBytes);
        var expectedHash = SHA256.HashData(expected);
        var expectedHead = expected.AsSpan(0, sampleBytes).ToArray();
        var expectedMiddle = expected.AsSpan(payloadBytes / 2, sampleBytes).ToArray();
        var expectedTail = expected.AsSpan(payloadBytes - sampleBytes, sampleBytes).ToArray();

        static void AssertPayloadMatches(
            byte[] actual,
            byte[] expectedHead,
            byte[] expectedMiddle,
            byte[] expectedTail,
            byte[] expectedHash
        )
        {
            Assert.Equal(payloadBytes, actual.Length);
            Assert.Equal(expectedHead, actual.AsSpan(0, sampleBytes).ToArray());
            Assert.Equal(expectedMiddle, actual.AsSpan(payloadBytes / 2, sampleBytes).ToArray());
            Assert.Equal(
                expectedTail,
                actual.AsSpan(payloadBytes - sampleBytes, sampleBytes).ToArray()
            );
            Assert.Equal(expectedHash, SHA256.HashData(actual));
        }

        var probe = new LargePayloadProbe();
        var serverServices = new ServiceCollection();
        serverServices.AddSingleton(probe);
        serverServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost(AdmissionTestServerHost)
                .AddSendHandler<LargePayloadSendHandler, LargePayloadSend>()
                .AddRequestHandler<
                    LargePayloadRequestHandler,
                    LargePayloadRequest,
                    LargePayloadDigest
                >()
                .AddRequestHandler<
                    LargePayloadReplyRequestHandler,
                    LargePayloadReplyRequest,
                    LargePayloadReply
                >();
        });
        await using var server = serverServices.BuildServiceProvider();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        var serverState = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
        var endpoint = (
            await GetServerBundle(serverState, "work").ClientServerServer!.ReadAsync()
        ).AdvertisedEndpoint;

        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(endpoint)
        );
        await using var client = clientServices.BuildServiceProvider();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(transport, () => transport.ReadyCount == 1, timeout);
            var route = client.GetRequiredService<IZLinkRouteClient>();

            // 1) One-way 17 MiB send
            await route
                .SendToChannel("work", new LargePayloadSend(expected))
                .Async()
                .AsTask()
                .WaitAsync(timeout);
            var sendReceived = await probe.SendReceived.Task.WaitAsync(timeout);
            AssertPayloadMatches(
                sendReceived,
                expectedHead,
                expectedMiddle,
                expectedTail,
                expectedHash
            );

            // 2) 17 MiB request -> digest reply
            var requestDigest = await route
                .RequestToChannel("work", new LargePayloadRequest(expected))
                .Timeout(timeout)
                .Async<LargePayloadDigest>()
                .AsTask()
                .WaitAsync(timeout);
            Assert.Equal(payloadBytes, requestDigest.Length);
            Assert.Equal(expectedHead, requestDigest.Head);
            Assert.Equal(expectedMiddle, requestDigest.Middle);
            Assert.Equal(expectedTail, requestDigest.Tail);
            Assert.Equal(expectedHash, requestDigest.Sha256);

            // 3) Small request -> 17 MiB reply
            var largeReply = await route
                .RequestToChannel("work", new LargePayloadReplyRequest(payloadBytes))
                .Timeout(timeout)
                .Async<LargePayloadReply>()
                .AsTask()
                .WaitAsync(timeout);
            AssertPayloadMatches(
                largeReply.Payload,
                expectedHead,
                expectedMiddle,
                expectedTail,
                expectedHash
            );
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public void DefaultClientServerSocketConfigIsUnlimitedAndBoundariesUnchanged()
    {
        var registration = new ZLinkFrameworkRegistration();
        var builder = new ZLinkFrameworkOptionsBuilder(registration);
        var work = builder.AddClientServerChannel("work");
        work.Server().Listen(0);
        work.Client().Connect("tcp://127.0.0.1:0");
        builder.AddStreamNode("stream").Bind(0);

        Assert.Equal(0L, registration.Channels["work"].Server!.SocketConfig.MaxMessageSize);
        Assert.Equal(0L, registration.Channels["work"].Client!.SocketConfig.MaxMessageSize);
        Assert.Equal(64L * 1024L, registration.StreamNodes["stream"].SocketConfig.MaxMessageSize);
        Assert.Equal(16L * 1024L * 1024L, ZLinkSocketConfig.DefaultMaxMessageSize);

        var clientServerOnly = new ZLinkFrameworkRegistration();
        var clientServerOnlyBuilder = new ZLinkFrameworkOptionsBuilder(clientServerOnly);
        var csWork = clientServerOnlyBuilder.AddClientServerChannel("work");
        csWork.Server().Listen(0);
        csWork.Client().Connect("tcp://127.0.0.1:0");
        Assert.Equal(
            16UL * 1024UL * 1024UL,
            clientServerOnly.ResolveMaximumApplicationMessageBytes()
        );
    }

    private static byte[] CreateDeterministicPayload(int length)
    {
        var data = new byte[length];
        for (var i = 0; i < data.Length; i++)
            data[i] = (byte)(((i * 31) + 17) & 0xFF);
        return data;
    }

    private sealed class LargePayloadProbe
    {
        public TaskCompletionSource<byte[]> SendReceived { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed record LargePayloadSend(byte[] Payload);

    private sealed record LargePayloadRequest(byte[] Payload);

    private sealed record LargePayloadDigest(
        int Length,
        byte[] Head,
        byte[] Middle,
        byte[] Tail,
        byte[] Sha256
    );

    private sealed record LargePayloadReplyRequest(int Length);

    private sealed record LargePayloadReply(byte[] Payload);

    private sealed class LargePayloadSendHandler(LargePayloadProbe probe)
        : IZLinkSendHandler<LargePayloadSend>
    {
        public ValueTask HandleAsync(
            LargePayloadSend message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            probe.SendReceived.TrySetResult(message.Payload);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class LargePayloadRequestHandler
        : IZLinkRequestHandler<LargePayloadRequest, LargePayloadDigest>
    {
        public ValueTask<LargePayloadDigest> HandleAsync(
            LargePayloadRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            const int sampleBytes = 16;
            var payload = request.Payload;
            var digest = new LargePayloadDigest(
                payload.Length,
                payload.AsSpan(0, sampleBytes).ToArray(),
                payload.AsSpan(payload.Length / 2, sampleBytes).ToArray(),
                payload.AsSpan(payload.Length - sampleBytes, sampleBytes).ToArray(),
                SHA256.HashData(payload)
            );
            return ValueTask.FromResult(digest);
        }
    }

    private sealed class LargePayloadReplyRequestHandler
        : IZLinkRequestHandler<LargePayloadReplyRequest, LargePayloadReply>
    {
        public ValueTask<LargePayloadReply> HandleAsync(
            LargePayloadReplyRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            var data = CreateDeterministicPayload(request.Length);
            return ValueTask.FromResult(new LargePayloadReply(data));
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
