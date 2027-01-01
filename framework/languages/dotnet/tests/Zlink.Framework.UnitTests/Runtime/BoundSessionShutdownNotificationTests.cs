using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.BoundSessionShutdownNotification;

/// <summary>
/// Session-Actor binding §7/§10 disconnect notification completion during host
/// shutdown and mesh ROUTER shutdown deadline behavior across separate hosts.
/// </summary>
public sealed class BoundSessionShutdownNotificationTests
{
    private const string Mesh = "shutdown-notify";
    private static readonly TimeSpan ReadyTimeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan ShutdownTimeout = TimeSpan.FromSeconds(3);
    private static readonly TimeSpan ObserveTimeout = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Graceful_shutdown_delivers_accepted_relay_before_single_disconnect_and_clears_binding(
        bool autoConnect
    )
    {
        var probe = new Probe();
        var locations = new ZLinkInMemoryProviderLocationStore();
        using var owner = BuildOwnerHost(probe, locations);
        await owner.StartAsync();
        IHost? gateway = null;
        GatewayOptions? gatewayOptions = null;
        try
        {
            try
            {
                gateway = await StartGatewayAsync(
                    owner,
                    locations,
                    autoConnect: autoConnect,
                    gateRelay: true
                );
                gatewayOptions = gateway.Services.GetRequiredService<GatewayOptions>();
                var actorId = "actor-" + Guid.NewGuid().ToString("N");
                await using var client = await ConnectAndBindAsync(gateway, actorId);
                var actors = owner.Services.GetRequiredService<IZLinkActorClient>();
                var gatewayFramework =
                    gateway.Services.GetRequiredService<IZLinkFrameworkRuntime>();

                // Confirm the actor is bound and reachable before starting shutdown.
                await actors
                    .RequestToActor(actorId, new Ping())
                    .Async<Ack>()
                    .AsTask()
                    .WaitAsync(ObserveTimeout);

                // Hold an accepted relay before RelayAsync so it overlaps with graceful shutdown.
                await client.Send(new RelayNote(1)).Async().AsTask().WaitAsync(ObserveTimeout);
                await gatewayOptions.RelayAccepted.Task.WaitAsync(ObserveTimeout);

                var shutdownTask = gatewayFramework.ShutdownAsync(ShutdownTimeout).AsTask();
                Assert.Equal(ZLinkFrameworkRuntimeState.Draining, gatewayFramework.Status.State);

                gatewayOptions.ReleaseRelay.TrySetResult();
                var result = await shutdownTask.WaitAsync(ObserveTimeout);

                Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
                Assert.Equal(ZLinkFrameworkTerminationReason.None, result.Reason);

                await probe.Disconnected.Task.WaitAsync(ObserveTimeout);
                var actorContext = Volatile.Read(ref probe.ActorContext);
                Assert.NotNull(actorContext);

                // Serialize behind the disconnect turn so post-callback unbind has finished.
                await actors
                    .RequestToActor(actorId, new Ping())
                    .Async<Ack>()
                    .AsTask()
                    .WaitAsync(ObserveTimeout);

                var absent = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                    await actorContext.BoundSession.DisconnectAsync()
                );
                Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, absent.Kind);
            }
            finally
            {
                gatewayOptions?.ReleaseRelay.TrySetResult();
                if (gateway is not null)
                {
                    try
                    {
                        await gateway.StopAsync();
                    }
                    finally
                    {
                        await DisposeHostAsync(gateway);
                    }
                }
            }
        }
        finally
        {
            await owner.StopAsync();
        }

        Assert.Equal(1, Volatile.Read(ref probe.DisconnectCount));
        Assert.Equal(new[] { "relay-1", "disconnect" }, probe.Timeline.ToArray());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Accepted_relays_reach_the_actor_before_one_disconnect(bool expire)
    {
        var dropped = new TaskCompletionSource<Activity>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == ZLinkTelemetry.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
                ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity =>
            {
                if (
                    activity.GetTagItem("phase") is "dropped"
                    && activity.GetTagItem("packet_name") is nameof(RelayNote)
                )
                    dropped.TrySetResult(activity);
            },
        };
        if (expire)
            ActivitySource.AddActivityListener(listener);
        var probe = new Probe();
        var locations = new ZLinkInMemoryProviderLocationStore();
        using var owner = BuildOwnerHost(probe, locations);
        await owner.StartAsync();
        using var gateway = await StartGatewayAsync(
            owner,
            locations,
            gateRelay: true,
            requestTimeout: expire ? TimeSpan.FromSeconds(2) : null
        );
        var options = gateway.Services.GetRequiredService<GatewayOptions>();
        try
        {
            var actorId = "actor-" + Guid.NewGuid().ToString("N");
            await using var client = await ConnectAndBindAsync(gateway, actorId);
            options.CloseOnSecondRelay = true;
            await client.Send(new RelayNote(1)).Async();
            await client.Send(new RelayNote(2)).Async();
            await options.RelayAccepted.Task.WaitAsync(ObserveTimeout);
            var actors = owner.Services.GetRequiredService<IZLinkActorClient>();
            await actors
                .RequestToActor(actorId, new Ping())
                .Async<Ack>()
                .AsTask()
                .WaitAsync(ObserveTimeout);
            if (expire)
            {
                await probe.Disconnected.Task.WaitAsync(ObserveTimeout);
                options.ReleaseRelay.TrySetResult();
                var failure = await options.RejectedRelay.Task.WaitAsync(ObserveTimeout);
                Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
                var record = await dropped.Task.WaitAsync(ObserveTimeout);
                Assert.Equal(actorId, record.GetTagItem("actor_id"));
                Assert.Equal(
                    new[] { "relay-1", "relay-2", "relay-2", "disconnect" },
                    probe.Timeline.ToArray()
                );
                return;
            }

            await using var other = await ConnectAndBindAsync(gateway, "independent-" + actorId);
            await other.Close.Async();
            await probe.OtherDisconnected.Task.WaitAsync(ObserveTimeout);
            Assert.False(probe.Disconnected.Task.IsCompleted);
            options.ReleaseRelay.TrySetResult();
            await probe.Disconnected.Task.WaitAsync(ObserveTimeout);
            Assert.Equal(
                new[] { "relay-1", "relay-2", "relay-2", "relay-2", "disconnect" },
                probe.Timeline.ToArray()
            );
        }
        finally
        {
            options.ReleaseRelay.TrySetResult();
            await gateway.StopAsync();
            await owner.StopAsync();
        }
    }

    [Fact]
    public async Task Graceful_shutdown_completes_when_remote_actor_does_not_reply_to_closing_disconnect()
    {
        var probe = new Probe();
        var locations = new ZLinkInMemoryProviderLocationStore();
        using var owner = BuildOwnerHost(probe, locations);
        await owner.StartAsync();
        using var gateway = await StartGatewayAsync(owner, locations);
        try
        {
            var actorId = "actor-" + Guid.NewGuid().ToString("N");
            await using var client = await ConnectAndBindAsync(gateway, actorId);
            var actors = owner.Services.GetRequiredService<IZLinkActorClient>();
            var gatewayFramework = gateway.Services.GetRequiredService<IZLinkFrameworkRuntime>();
            var gatewayRuntime = gateway.Services.GetRequiredService<ZLinkFrameworkRuntime>();

            var disconnectAccepted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var coordinator = gatewayRuntime._actorBoundSessionCoordinator;
            var originalRelay = coordinator.RemoteFrameRelayAsync!;
            coordinator.RemoteFrameRelayAsync = async (
                meshName,
                actorRef,
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration,
                sourceNodeRid,
                sourceSessionRid,
                routeContext,
                sourceNodeGeneration,
                requestSource,
                applicationMetadata,
                header,
                body,
                cancellationToken
            ) =>
            {
                await originalRelay(
                        meshName,
                        actorRef,
                        targetNodeGeneration,
                        authorityOwnerGeneration,
                        ownerLeaseGeneration,
                        sourceNodeRid,
                        sourceSessionRid,
                        routeContext,
                        sourceNodeGeneration,
                        requestSource,
                        applicationMetadata,
                        header,
                        body,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (routeContext.ReplyRequestId != 0)
                    disconnectAccepted.TrySetResult();
            };

            // Hold the actor turn so the disconnect notification receives no reply while checking sender-side transport acceptance.
            var held = actors.RequestToActor(actorId, new HoldTurn()).Async<Ack>().AsTask();
            await probe.HoldEntered.Task.WaitAsync(ObserveTimeout);

            var elapsed = Stopwatch.StartNew();
            var result = await gatewayFramework
                .ShutdownAsync(ShutdownTimeout)
                .AsTask()
                .WaitAsync(ObserveTimeout);
            elapsed.Stop();

            Assert.True(
                disconnectAccepted.Task.IsCompletedSuccessfully,
                "Expected disconnect notification to be accepted by sender-side transport before shutdown returned."
            );
            Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
            Assert.Equal(ZLinkFrameworkTerminationReason.None, result.Reason);
            Assert.True(
                elapsed.Elapsed < TimeSpan.FromSeconds(5),
                $"Expected shutdown to finish without waiting for remote reply, elapsed={elapsed.Elapsed}."
            );

            probe.ReleaseHold.TrySetResult();
            await held.WaitAsync(ObserveTimeout);
        }
        finally
        {
            probe.ReleaseHold.TrySetResult();
            await gateway.StopAsync();
            await owner.StopAsync();
        }
    }

    [Fact]
    public async Task Graceful_shutdown_stops_waiting_for_already_submitted_disconnect_reply()
    {
        var probe = new Probe();
        var locations = new ZLinkInMemoryProviderLocationStore();
        using var owner = BuildOwnerHost(probe, locations);
        await owner.StartAsync();
        using var gateway = await StartGatewayAsync(owner, locations);
        try
        {
            var actorId = "actor-" + Guid.NewGuid().ToString("N");
            await using var client = await ConnectAndBindAsync(gateway, actorId);
            var actors = owner.Services.GetRequiredService<IZLinkActorClient>();
            var gatewayFramework = gateway.Services.GetRequiredService<IZLinkFrameworkRuntime>();
            var gatewayRuntime = gateway.Services.GetRequiredService<ZLinkFrameworkRuntime>();

            var disconnectSubmitted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var coordinator = gatewayRuntime._actorBoundSessionCoordinator;
            var originalRelay = coordinator.RemoteFrameRelayAsync!;
            coordinator.RemoteFrameRelayAsync = async (
                meshName,
                actorRef,
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration,
                sourceNodeRid,
                sourceSessionRid,
                routeContext,
                sourceNodeGeneration,
                requestSource,
                applicationMetadata,
                header,
                body,
                cancellationToken
            ) =>
            {
                await originalRelay(
                        meshName,
                        actorRef,
                        targetNodeGeneration,
                        authorityOwnerGeneration,
                        ownerLeaseGeneration,
                        sourceNodeRid,
                        sourceSessionRid,
                        routeContext,
                        sourceNodeGeneration,
                        requestSource,
                        applicationMetadata,
                        header,
                        body,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (routeContext.ReplyRequestId != 0)
                    disconnectSubmitted.TrySetResult();
            };

            // Hold the actor turn so the submitted disconnect request receives no reply yet.
            var held = actors.RequestToActor(actorId, new HoldTurn()).Async<Ack>().AsTask();
            await probe.HoldEntered.Task.WaitAsync(ObserveTimeout);

            await client.DisposeAsync();
            await disconnectSubmitted.Task.WaitAsync(ObserveTimeout);

            var elapsed = Stopwatch.StartNew();
            var result = await gatewayFramework
                .ShutdownAsync(ShutdownTimeout)
                .AsTask()
                .WaitAsync(ObserveTimeout);
            elapsed.Stop();

            Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
            Assert.Equal(ZLinkFrameworkTerminationReason.None, result.Reason);
            Assert.True(
                elapsed.Elapsed < TimeSpan.FromSeconds(5),
                $"Expected shutdown to stop waiting for pending disconnect reply, elapsed={elapsed.Elapsed}."
            );

            probe.ReleaseHold.TrySetResult();
            await held.WaitAsync(ObserveTimeout);
            await probe.Disconnected.Task.WaitAsync(ObserveTimeout);
            Assert.Equal(1, Volatile.Read(ref probe.DisconnectCount));
        }
        finally
        {
            probe.ReleaseHold.TrySetResult();
            await gateway.StopAsync();
            await owner.StopAsync();
        }
    }

    [Fact]
    public async Task Expired_shutdown_deadline_closes_mesh_router_without_waiting_for_linger()
    {
        var probe = new Probe();
        var locations = new ZLinkInMemoryProviderLocationStore();
        var gatewayClock = new ControllableTimeProvider();
        using var owner = BuildOwnerHost(probe, locations);
        await owner.StartAsync();
        using var gateway = await StartGatewayAsync(
            owner,
            locations,
            blockSessionDisconnect: true,
            timeProvider: gatewayClock
        );
        try
        {
            var actorId = "actor-" + Guid.NewGuid().ToString("N");
            await using var client = await ConnectAndBindAsync(gateway, actorId);
            var gatewayFramework = gateway.Services.GetRequiredService<IZLinkFrameworkRuntime>();
            var gatewayRuntime = gateway.Services.GetRequiredService<ZLinkFrameworkRuntime>();
            var gatewayOptions = gateway.Services.GetRequiredService<GatewayOptions>();

            var shutdownTimeout = TimeSpan.FromMilliseconds(200);
            var deadlineArmed = gatewayClock.WaitForNextTimerAsync(shutdownTimeout);
            var shutdown = gatewayFramework.ShutdownAsync(shutdownTimeout).AsTask();
            await deadlineArmed.WaitAsync(ObserveTimeout);
            await gatewayOptions.DisconnectEntered.Task.WaitAsync(ObserveTimeout);

            // Host relocation §14: expire the deadline only while no Store call is in flight,
            // so the test deterministically observes DeadlineExceeded and checks mesh close linger.
            var elapsed = new Stopwatch();
            await StopDeadlineExpiry.ExpireWhenStoreIsIdleAsync(
                gatewayRuntime.Registration.Locations,
                () =>
                {
                    elapsed.Start();
                    return gatewayClock.AdvanceMonotonicAndFireTimerAsync(
                        shutdownTimeout,
                        shutdownTimeout
                    );
                }
            );
            var result = await shutdown.WaitAsync(ObserveTimeout);
            elapsed.Stop();

            Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, result.Outcome);
            Assert.Equal(ZLinkFrameworkTerminationReason.DeadlineExceeded, result.Reason);
            Assert.True(
                elapsed.Elapsed < TimeSpan.FromSeconds(1),
                $"Expected force-stop after expired deadline not to wait for 1s mesh linger, elapsed={elapsed.Elapsed}."
            );
        }
        finally
        {
            probe.ReleaseHold.TrySetResult();
            try
            {
                await gatewayClock.RunWithRealTimeAdvanceAsync(() => gateway.StopAsync());
            }
            finally
            {
                await owner.StopAsync();
            }
        }
    }

    [Fact]
    public async Task Stopped_clock_gateway_cleanup_advances_clock_and_preserves_test_failure()
    {
        var probe = new Probe();
        var locations = new ZLinkInMemoryProviderLocationStore();
        var gatewayClock = new ControllableTimeProvider();
        using var owner = BuildOwnerHost(probe, locations);
        await owner.StartAsync();
        using var gateway = await StartGatewayAsync(
            owner,
            locations,
            blockSessionDisconnect: true,
            timeProvider: gatewayClock
        );
        try
        {
            var failure = await Assert
                .ThrowsAsync<InvalidOperationException>(async () =>
                {
                    try
                    {
                        var actorId = "actor-" + Guid.NewGuid().ToString("N");
                        await using var client = await ConnectAndBindAsync(gateway, actorId);
                        var gatewayFramework =
                            gateway.Services.GetRequiredService<IZLinkFrameworkRuntime>();
                        var gatewayOptions = gateway.Services.GetRequiredService<GatewayOptions>();

                        var shutdownTimeout = TimeSpan.FromMilliseconds(200);
                        var deadlineArmed = gatewayClock.WaitForNextTimerAsync(shutdownTimeout);
                        _ = gatewayFramework.ShutdownAsync(shutdownTimeout).AsTask();
                        await deadlineArmed.WaitAsync(ObserveTimeout);
                        await gatewayOptions.DisconnectEntered.Task.WaitAsync(ObserveTimeout);
                        throw new InvalidOperationException("simulated test body failure");
                    }
                    finally
                    {
                        probe.ReleaseHold.TrySetResult();
                        await gatewayClock.RunWithRealTimeAdvanceAsync(() => gateway.StopAsync());
                    }
                })
                .WaitAsync(TimeSpan.FromSeconds(2));

            Assert.Equal("simulated test body failure", failure.Message);
        }
        finally
        {
            probe.ReleaseHold.TrySetResult();
            await gatewayClock.RunWithRealTimeAdvanceAsync(() => gateway.StopAsync());
            await owner.StopAsync();
        }
    }

    [Fact]
    public async Task Relay_failure_after_claim_shutdown_propagates_without_unobserved_completion_exception()
    {
        var unobserved = new System.Collections.Concurrent.ConcurrentQueue<AggregateException>();
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs args)
        {
            unobserved.Enqueue(args.Exception);
            args.SetObserved();
        }

        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            await RunRelayFailureAfterClaimShutdownAsync();

            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            Assert.DoesNotContain(
                unobserved,
                aggregate =>
                    aggregate
                        .Flatten()
                        .InnerExceptions.Any(error =>
                            error is ZLinkFrameworkException frameworkError
                            && frameworkError.Kind == ZLinkFrameworkErrorKind.ShuttingDown
                        )
            );
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }
    }

    [System.Runtime.CompilerServices.MethodImpl(
        System.Runtime.CompilerServices.MethodImplOptions.NoInlining
    )]
    private static async Task RunRelayFailureAfterClaimShutdownAsync()
    {
        var probe = new Probe();
        var locations = new ZLinkInMemoryProviderLocationStore();
        using var owner = BuildOwnerHost(probe, locations);
        await owner.StartAsync();
        using var gateway = await StartGatewayAsync(owner, locations);
        try
        {
            var actorId = "actor-" + Guid.NewGuid().ToString("N");
            await using var client = await ConnectAndBindAsync(gateway, actorId);
            var gatewayRuntime = gateway.Services.GetRequiredService<ZLinkFrameworkRuntime>();
            var gatewayOptions = gateway.Services.GetRequiredService<GatewayOptions>();
            var coordinator = gatewayRuntime._actorBoundSessionCoordinator;
            var binding = coordinator.GetSessionBindingForSession(
                actorId,
                (ZLinkSessionContext)gatewayOptions.LastSessionContext!
            );
            Assert.NotNull(binding);

            var relayEntered = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var relayRelease = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            coordinator.RemoteFrameRelayAsync = async (_, _, _, _, _, _, _, _, _, _, _, _, _, _) =>
            {
                relayEntered.TrySetResult();
                await relayRelease.Task.ConfigureAwait(false);
            };

            var spotNode = gatewayRuntime.GetSpotNodeRuntime(Mesh);
            var notifyTask = coordinator
                .NotifyDisconnectedAsync(
                    binding!,
                    spotNode.Node,
                    spotNode.LocalRequestSource,
                    CancellationToken.None
                )
                .AsTask();

            await relayEntered.Task.WaitAsync(ObserveTimeout);
            gatewayRuntime.DrainAdmission.ClaimShutdown();
            Assert.True(gatewayRuntime.DrainAdmission.ShutdownStartedToken.IsCancellationRequested);

            var expected = new InvalidOperationException("simulated relay failure");
            relayRelease.TrySetException(expected);

            var actual = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                notifyTask.WaitAsync(ObserveTimeout)
            );
            Assert.Same(expected, actual);
        }
        finally
        {
            await gateway.StopAsync();
            await owner.StopAsync();
        }
    }

    private static async Task<IZlinkStreamConnector> ConnectAndBindAsync(
        IHost gateway,
        string actorId
    )
    {
        var endpoint = gateway
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .GetListenerStatus(ZLinkListenerKind.Stream, "clients")
            .Endpoint;
        var client = ZlinkStreamConnectorFactory.Create(
            new()
            {
                Endpoint = new Uri(endpoint),
                DispatchMode = ZlinkStreamDispatchMode.Immediate,
                Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
            }
        );
        try
        {
            await client.Connect.Async();
            await client.Request(new Login(actorId)).Async<Ack>();
            return client;
        }
        catch
        {
            await client.DisposeAsync();
            throw;
        }
    }

    private static IHost BuildOwnerHost(Probe probe, ZLinkInMemoryProviderLocationStore locations)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(locations);
            var mesh = options.AddRouteMesh(Mesh).Listen("tcp://127.0.0.1:0");
            var objects = mesh.Objects().Server();
            objects.AddEntrySpot<EntrySpot>();
            objects.AddActorFactory<TestActor, TestActorFactory>(
                "actor",
                factory => factory.DisableRelocation()
            );
        });
        return builder.Build();
    }

    private static async Task<IHost> StartGatewayAsync(
        IHost owner,
        ZLinkInMemoryProviderLocationStore locations,
        bool blockSessionDisconnect = false,
        bool autoConnect = false,
        bool gateRelay = false,
        TimeProvider? timeProvider = null,
        TimeSpan? requestTimeout = null
    )
    {
        var ownerEndpoint = owner
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .GetListenerStatus(ZLinkListenerKind.RouteMesh, Mesh)
            .Endpoint;
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(new GatewayOptions(blockSessionDisconnect, gateRelay));
        builder.Services.AddZLinkFramework(options =>
        {
            if (timeProvider is not null)
                options.UseTestTimeProvider(timeProvider);
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(locations);
            if (requestTimeout is { } timeout)
            {
                options.DefaultRequestTimeout = timeout;
                options.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Detailed);
            }
            if (gateRelay && autoConnect)
                options
                    .AddRouteMesh("other")
                    .Listen("tcp://127.0.0.1:0")
                    .SetRoutingIdPrefix("other")
                    .Objects()
                    .Client();
            var mesh = options.AddRouteMesh(Mesh).Listen("tcp://127.0.0.1:0");
            mesh.Objects().Client();
            if (!autoConnect)
                mesh.PeerConnections.Connect(ownerEndpoint);
            options
                .AddStreamNode("clients")
                .Bind("tcp://127.0.0.1:0")
                .EnableActorDispatch()
                .AddSession<BoundSession>();
        });
        var gateway = builder.Build();
        var started = false;
        try
        {
            await gateway.StartAsync();
            started = true;
            using var ready = new CancellationTokenSource(ReadyTimeout);
            await foreach (
                var observed in gateway
                    .Services.GetRequiredService<IZLinkRouteMeshRuntime>()
                    .ObserveAsync(Mesh, ready.Token)
            )
                if (observed.Status.ReadyPeerCount >= 1)
                    break;
            return gateway;
        }
        catch
        {
            try
            {
                if (started)
                    await gateway.StopAsync();
            }
            finally
            {
                await DisposeHostAsync(gateway);
            }
            throw;
        }
    }

    private static ValueTask DisposeHostAsync(IHost host)
    {
        if (host is IAsyncDisposable asyncDisposable)
            return asyncDisposable.DisposeAsync();
        host.Dispose();
        return ValueTask.CompletedTask;
    }

    public sealed class GatewayOptions(bool blockSessionDisconnect, bool gateRelay = false)
    {
        public bool BlockSessionDisconnect { get; } = blockSessionDisconnect;
        public bool GateRelay { get; } = gateRelay;
        public bool CloseOnSecondRelay { get; set; }
        public TaskCompletionSource<ZLinkFrameworkException> RejectedRelay { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public IZLinkSessionContext? LastSessionContext { get; set; }
        public TaskCompletionSource RelayAccepted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseRelay { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource DisconnectEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    public sealed record Ack;

    public sealed record Login(string ActorId);

    public sealed record Ping;

    public sealed record RelayNote(int Sequence);

    public sealed record HoldTurn;

    public sealed class Probe
    {
        public TaskCompletionSource HoldEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseHold { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource OtherDisconnected { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Disconnected { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public ConcurrentQueue<string> Timeline { get; } = new();
        public IZLinkActorContext? ActorContext;
        public int DisconnectCount;
    }

    public sealed class TestActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    public sealed class TestActorFactory(Probe probe) : IZLinkActorFactory<TestActor>
    {
        public ValueTask<TestActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken ct = default
        )
        {
            Volatile.Write(ref probe.ActorContext, context);
            return ValueTask.FromResult(new TestActor(context));
        }

        async ValueTask<IZLinkActor> IZLinkActorFactory.CreateAsync(
            IZLinkActorContext context,
            CancellationToken ct
        ) => await CreateAsync(context, ct);
    }

    public sealed class BoundSession(
        IZLinkSessionContext context,
        IZLinkActorManager actors,
        GatewayOptions options
    ) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public ValueTask OnConnectedAsync(CancellationToken ct) => ValueTask.CompletedTask;

        public async ValueTask OnDisconnectedAsync(CancellationToken ct)
        {
            if (options.BlockSessionDisconnect)
            {
                options.DisconnectEntered.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, ct);
            }
        }

        public ValueTask OnErrorAsync(ZLinkStreamError error, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public async ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage message,
            CancellationToken ct
        )
        {
            if (dispatch.PacketName == nameof(Login))
            {
                var actorId = message.Decode<Login>().ActorId;
                var result = await actors.GetOrCreate(actorId, "actor").InMesh(Mesh).Async(ct);
                var actor = result switch
                {
                    ZLinkActorCreateResult.Created created => created.Actor,
                    ZLinkActorCreateResult.Existing existing => existing.Actor,
                    _ => throw new InvalidOperationException("Actor creation failed."),
                };
                await Context.Actors.BindAsync(actor, ct);
                options.LastSessionContext = Context;
                await Context.Client.Reply(new Ack()).Async();
                return;
            }

            var bound = Context.Actors.Bound.Single();
            if (
                options.GateRelay
                && dispatch.PacketName == nameof(RelayNote)
                && message.Decode<RelayNote>().Sequence == (options.CloseOnSecondRelay ? 2 : 1)
            )
            {
                if (options.CloseOnSecondRelay)
                {
                    await bound.RelayAsync(message);
                    await bound.RelayAsync(message);
                    await Context.CloseAsync();
                }
                options.RelayAccepted.TrySetResult();
                await options.ReleaseRelay.Task.ConfigureAwait(false);
            }

            try
            {
                await bound.RelayAsync(message);
            }
            catch (ZLinkFrameworkException error) when (options.CloseOnSecondRelay)
            {
                options.RejectedRelay.TrySetResult(error);
                throw;
            }
        }
    }

    public sealed class EntrySpot(IZLinkEntrySpotContext context, Probe probe)
        : IZLinkEntrySpot<TestActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddActorPacket<PingHandler, TestActor>();
            Context.Handlers.AddActorPacket<RelayNoteHandler, TestActor>();
            Context.Handlers.AddActorPacket<HoldTurnHandler, TestActor>();
        }

        public ValueTask OnJoinedActorAsync(TestActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectActorAsync(TestActor actor, CancellationToken ct)
        {
            if (actor.Context.ActorId.StartsWith("independent-", StringComparison.Ordinal))
            {
                probe.OtherDisconnected.TrySetResult();
                return ValueTask.CompletedTask;
            }
            Interlocked.Increment(ref probe.DisconnectCount);
            probe.Timeline.Enqueue("disconnect");
            probe.Disconnected.TrySetResult();
            return ValueTask.CompletedTask;
        }

        public ValueTask OnLeaveActorAsync(TestActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    public sealed class PingHandler
        : IZLinkEntrySpotActorRequestHandler<EntrySpot, TestActor, Ping, Ack>
    {
        public ValueTask<Ack> HandleAsync(
            EntrySpot spot,
            TestActor actor,
            IZLinkMessageContext context,
            Ping request,
            CancellationToken ct
        ) => ValueTask.FromResult(new Ack());
    }

    public sealed class RelayNoteHandler(Probe probe)
        : IZLinkEntrySpotActorSendHandler<EntrySpot, TestActor, RelayNote>
    {
        public ValueTask HandleAsync(
            EntrySpot spot,
            TestActor actor,
            IZLinkMessageContext context,
            RelayNote message,
            CancellationToken ct
        )
        {
            probe.Timeline.Enqueue($"relay-{message.Sequence}");
            return ValueTask.CompletedTask;
        }
    }

    public sealed class HoldTurnHandler(Probe probe)
        : IZLinkEntrySpotActorRequestHandler<EntrySpot, TestActor, HoldTurn, Ack>
    {
        public async ValueTask<Ack> HandleAsync(
            EntrySpot spot,
            TestActor actor,
            IZLinkMessageContext context,
            HoldTurn request,
            CancellationToken ct
        )
        {
            probe.HoldEntered.TrySetResult();
            await probe.ReleaseHold.Task;
            return new Ack();
        }
    }
}
