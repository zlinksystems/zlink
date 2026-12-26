using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;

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

            // Hold the actor turn so the remote host accepts disconnect frames but cannot reply.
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
                "Expected remote disconnect notification to be accepted by transport before shutdown returned."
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
        using var owner = BuildOwnerHost(probe, locations);
        await owner.StartAsync();
        using var gateway = await StartGatewayAsync(owner, locations, blockSessionDisconnect: true);
        try
        {
            var actorId = "actor-" + Guid.NewGuid().ToString("N");
            await using var client = await ConnectAndBindAsync(gateway, actorId);
            var gatewayFramework = gateway.Services.GetRequiredService<IZLinkFrameworkRuntime>();

            var elapsed = Stopwatch.StartNew();
            var result = await gatewayFramework
                .ShutdownAsync(TimeSpan.FromMilliseconds(200))
                .AsTask()
                .WaitAsync(ObserveTimeout);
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
        await client.Connect.Async();
        await client.Request(new Login(actorId)).Async<Ack>();
        return client;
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
        bool blockSessionDisconnect = false
    )
    {
        var ownerEndpoint = owner
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .GetListenerStatus(ZLinkListenerKind.RouteMesh, Mesh)
            .Endpoint;
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(new GatewayOptions(blockSessionDisconnect));
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(locations);
            var mesh = options.AddRouteMesh(Mesh).Listen("tcp://127.0.0.1:0");
            mesh.Objects().Client();
            mesh.PeerConnections.Connect(ownerEndpoint);
            options
                .AddStreamNode("clients")
                .Bind("tcp://127.0.0.1:0")
                .EnableActorDispatch()
                .AddSession<BoundSession>();
        });
        var gateway = builder.Build();
        await gateway.StartAsync();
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

    public sealed record GatewayOptions(bool BlockSessionDisconnect);

    public sealed record Ack;

    public sealed record Login(string ActorId);

    public sealed record HoldTurn;

    public sealed class Probe
    {
        public TaskCompletionSource HoldEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseHold { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Disconnected { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int DisconnectCount;
    }

    public sealed class TestActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    public sealed class TestActorFactory : IZLinkActorFactory<TestActor>
    {
        public ValueTask<TestActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken ct = default
        ) => ValueTask.FromResult(new TestActor(context));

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
                await Task.Delay(Timeout.InfiniteTimeSpan, ct);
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
                await Context.Client.Reply(new Ack()).Async();
                return;
            }

            await Context.Actors.Bound.Single().RelayAsync(message);
        }
    }

    public sealed class EntrySpot(IZLinkEntrySpotContext context, Probe probe)
        : IZLinkEntrySpot<TestActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddActorPacket<HoldTurnHandler, TestActor>();
        }

        public ValueTask OnJoinedActorAsync(TestActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectActorAsync(TestActor actor, CancellationToken ct)
        {
            Interlocked.Increment(ref probe.DisconnectCount);
            probe.Disconnected.TrySetResult();
            return ValueTask.CompletedTask;
        }

        public ValueTask OnLeaveActorAsync(TestActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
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
