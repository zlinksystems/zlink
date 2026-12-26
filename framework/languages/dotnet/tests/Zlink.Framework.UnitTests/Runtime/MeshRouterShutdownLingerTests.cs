using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class MeshRouterShutdownLingerTests
{
    private static readonly TimeSpan ObserveTimeout = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(-500, 0)]
    [InlineData(0, 0)]
    [InlineData(1, 1)]
    [InlineData(250, 250)]
    [InlineData(1000, 1000)]
    [InlineData(5000, 1000)]
    public void Compute_shutdown_linger_clamps_remaining_deadline_to_one_second(
        int remainingMs,
        int expectedMs
    )
    {
        var actual = ZLinkManagedMeshNode.ComputeShutdownLinger(
            TimeSpan.FromMilliseconds(remainingMs)
        );
        Assert.Equal(TimeSpan.FromMilliseconds(expectedMs), actual);
    }

    [Fact]
    public void Compute_shutdown_linger_treats_sub_millisecond_remaining_as_zero()
    {
        var subMillisecond = TimeSpan.FromTicks(TimeSpan.TicksPerMillisecond - 1);
        Assert.Equal(TimeSpan.Zero, ZLinkManagedMeshNode.ComputeShutdownLinger(subMillisecond));
    }

    [Fact]
    public async Task Normal_run_sets_mesh_router_linger_to_zero()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "linger-mesh");
        node.SetRoutingId(RoutingId.From("linger-node"));
        node.SetBind("tcp://127.0.0.1:0");
        node.Start();

        Assert.NotNull(node._socket);
        Assert.Equal(TimeSpan.Zero, node._socket!.Options.Linger);
    }

    [Theory]
    [InlineData(250, 250)]
    [InlineData(5000, 1000)]
    public async Task Graceful_shutdown_sets_bounded_positive_linger_before_socket_dispose(
        int remainingMs,
        int expectedMs
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "graceful-linger-mesh");
        node.SetRoutingId(RoutingId.From("graceful-linger-node"));
        node.SetBind("tcp://127.0.0.1:0");
        node.Start();

        TimeSpan? observed = null;
        node._beforeSocketDispose = socket => observed = socket.Options.Linger;

        await node.DisposeAsync(() => TimeSpan.FromMilliseconds(remainingMs));

        Assert.NotNull(observed);
        Assert.True(observed > TimeSpan.Zero, $"Expected positive linger, got {observed}.");
        Assert.True(
            observed <= ZLinkManagedMeshNode.MaxShutdownLinger,
            $"Expected linger <= {ZLinkManagedMeshNode.MaxShutdownLinger}, got {observed}."
        );
        Assert.Equal(TimeSpan.FromMilliseconds(expectedMs), observed);
    }

    [Fact]
    public async Task Force_stop_sets_zero_linger_before_socket_dispose()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "force-linger-mesh");
        node.SetRoutingId(RoutingId.From("force-linger-node"));
        node.SetBind("tcp://127.0.0.1:0");
        node.Start();

        TimeSpan? observed = null;
        node._beforeSocketDispose = socket => observed = socket.Options.Linger;

        await node.ForceStopAsync(CancellationToken.None);

        Assert.Equal(TimeSpan.Zero, observed);
    }

    [Fact]
    public async Task Stream_bind_failure_after_spot_start_clears_mesh_router_linger()
    {
        using var blocker = new TcpListener(IPAddress.Loopback, 0);
        blocker.Start();
        var occupiedPort = ((IPEndPoint)blocker.LocalEndpoint).Port;

        var observed = new ConcurrentDictionary<string, TimeSpan?>(StringComparer.Ordinal);
        var spyFactory = new ObservingBackendAdapterFactory(
            new ZLinkDotNetBackendAdapterFactory(),
            (meshName, linger) => observed[meshName] = linger
        );

        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<IZLinkBackendAdapterFactory>(spyFactory);
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddRouteMesh("mesh-one").Listen("tcp://127.0.0.1:0");
            options
                .AddStreamNode("clients")
                .Bind($"tcp://127.0.0.1:{occupiedPort}")
                .AddSession<NoopSession>();
        });
        using var host = builder.Build();

        await Assert.ThrowsAnyAsync<Exception>(() => host.StartAsync().WaitAsync(ObserveTimeout));

        Assert.True(
            observed.TryGetValue("mesh-one", out var meshLinger),
            "Expected mesh-one router socket disposal to be observed."
        );
        Assert.Equal(TimeSpan.Zero, meshLinger);
    }

    [Fact]
    public async Task Second_spot_node_init_failure_clears_linger_for_first_and_failed_nodes()
    {
        var locations = new ZLinkInMemoryProviderLocationStore();
        var conflictRid = RoutingId.From("conflict-node");

        var ownerBuilder = Host.CreateApplicationBuilder();
        ownerBuilder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(locations);
            options
                .AddRouteMesh("mesh-two")
                .Listen("tcp://127.0.0.1:0")
                .SetRoutingId(conflictRid)
                .Objects()
                .Client();
        });
        using var ownerHost = ownerBuilder.Build();
        await ownerHost.StartAsync().WaitAsync(ObserveTimeout);
        try
        {
            using var servingTimeout = new CancellationTokenSource(ObserveTimeout);
            await foreach (
                var update in ownerHost
                    .Services.GetRequiredService<ZLinkFrameworkMaintenanceRuntime>()
                    .ObserveAsync(servingTimeout.Token)
            )
                if (update.Status.State == ZLinkFrameworkRuntimeState.Serving)
                    break;

            var observed = new ConcurrentDictionary<string, TimeSpan?>(StringComparer.Ordinal);
            var spyFactory = new ObservingBackendAdapterFactory(
                new ZLinkDotNetBackendAdapterFactory(),
                (meshName, linger) => observed[meshName] = linger
            );

            var failingBuilder = Host.CreateApplicationBuilder();
            failingBuilder.Services.AddSingleton<IZLinkBackendAdapterFactory>(spyFactory);
            failingBuilder.Services.AddZLinkFramework(options =>
            {
                options.DisableImplicitHandlerAutoRegistration();
                options.AddLocationStore(locations);
                options.AddRouteMesh("mesh-one").Listen("tcp://127.0.0.1:0").Objects().Client();
                options
                    .AddRouteMesh("mesh-two")
                    .Listen("tcp://127.0.0.1:0")
                    .SetRoutingId(conflictRid)
                    .Objects()
                    .Client();
            });
            using var failingHost = failingBuilder.Build();

            var failure = await Assert.ThrowsAsync<ZLinkConfigurationException>(() =>
                failingHost.StartAsync().WaitAsync(ObserveTimeout)
            );
            Assert.Contains("RejectedConflict", failure.Message, StringComparison.Ordinal);

            Assert.True(
                observed.TryGetValue("mesh-one", out var firstLinger),
                "Expected mesh-one router socket disposal to be observed."
            );
            Assert.True(
                observed.TryGetValue("mesh-two", out var secondLinger),
                "Expected mesh-two router socket disposal to be observed."
            );
            Assert.Equal(TimeSpan.Zero, firstLinger);
            Assert.Equal(TimeSpan.Zero, secondLinger);
        }
        finally
        {
            await ownerHost.StopAsync();
        }
    }

    [Fact]
    public void Drain_admission_shutdown_started_token_cancels_on_claim_and_resets()
    {
        var gate = new ZLinkDrainAdmissionGate();
        var initial = gate.ShutdownStartedToken;
        Assert.False(initial.IsCancellationRequested);
        Assert.False(gate.IsSealedForShutdown);

        gate.ClaimShutdown();
        Assert.True(gate.IsSealedForShutdown);
        Assert.True(initial.IsCancellationRequested);
        Assert.True(gate.ShutdownStartedToken.IsCancellationRequested);

        gate.Reset();
        var next = gate.ShutdownStartedToken;
        Assert.False(gate.IsSealedForShutdown);
        Assert.False(next.IsCancellationRequested);
        Assert.True(initial.IsCancellationRequested);
    }

    [Fact]
    public async Task Auto_connect_reconciler_skips_disconnect_when_sealed_and_disconnects_on_peer_removal()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationStore(time);
        var options = new ZLinkLocationOptions { PollingInterval = TimeSpan.Zero };
        await using var runtime = new ZLinkLocationRuntime(options, store, time);
        await runtime.RenewOwnerLeaseOnceAsync();
        var tracker = new ZLinkOwnerLeaseTracker(store, options, time);
        var resolvers = new ZLinkStoreLocationResolvers(store, tracker);
        var local = new ZLinkAutoConnectLocal(
            ZLinkLocationAutoConnectType.SpotMesh,
            Zlink.Framework.Runtime.Identifiers.ZLinkMeshName.FromBoundary("play", "mesh"),
            ZLinkLocationRole.Spot,
            RoutingId.From("local"),
            "tcp://127.0.0.1:4100"
        );
        var peerOwner = await store.ClaimLiveOwnerAsync("peer-owner", TimeSpan.FromSeconds(30));
        var peer = InMemoryLocationStoreTests.MeshNode(
            "peer-owner",
            "tcp://127.0.0.1:4101",
            "peer-1",
            "play",
            peerOwner.LeaseGeneration
        );
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (await store.UpdateMeshNodeAsync(peer, ZLinkLocationWriteIntent.NewClaim)).Status
        );

        var sealedExecutor = new RecordingAutoConnectExecutor();
        var sealedReconciler = new ZLinkAutoConnectReconciler(
            local,
            null,
            runtime,
            resolvers,
            sealedExecutor,
            options,
            time
        );
        await sealedReconciler.TickAsync();
        Assert.Single(sealedReconciler.ActiveTargets);
        await sealedReconciler.ShutdownAsync(CancellationToken.None, disconnectPeers: false);
        Assert.Empty(sealedExecutor.Disconnected);
        Assert.Empty(sealedReconciler.ActiveTargets);

        var activeExecutor = new RecordingAutoConnectExecutor();
        var activeReconciler = new ZLinkAutoConnectReconciler(
            local,
            null,
            runtime,
            resolvers,
            activeExecutor,
            options,
            time
        );
        await activeReconciler.TickAsync();
        Assert.Single(activeReconciler.ActiveTargets);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            await store.RemoveMeshNodeAsync(
                new ZLinkMeshNodeDescriptorKey("play", peer.Rid),
                new ZLinkLocationOwnerToken(peer.OwnerId, peer.LeaseGeneration)
            )
        );
        await activeReconciler.TickAsync();
        Assert.Single(activeExecutor.Disconnected);
        Assert.Empty(activeReconciler.ActiveTargets);
    }

    private sealed class NoopSession(IZLinkSessionContext context) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public ValueTask OnConnectedAsync(CancellationToken ct) => ValueTask.CompletedTask;

        public ValueTask OnDisconnectedAsync(CancellationToken ct) => ValueTask.CompletedTask;

        public ValueTask OnErrorAsync(ZLinkStreamError error, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage message,
            CancellationToken ct
        ) => ValueTask.CompletedTask;
    }

    private sealed class ObservingBackendAdapterFactory(
        IZLinkBackendAdapterFactory inner,
        Action<string, TimeSpan?> onRouterCloseLinger
    ) : IZLinkBackendAdapterFactory
    {
        public IZLinkBackendRuntimeContext CreateRuntimeContext() =>
            new ObservingBackendRuntimeContext(inner.CreateRuntimeContext(), onRouterCloseLinger);

        public IZLinkMonitoringBackendAdapter CreateMonitoringAdapter() =>
            inner.CreateMonitoringAdapter();
    }

    private sealed class ObservingBackendRuntimeContext(
        IZLinkBackendRuntimeContext inner,
        Action<string, TimeSpan?> onRouterCloseLinger
    ) : IZLinkBackendRuntimeContext
    {
        public void Shutdown() => inner.Shutdown();

        public void ConfigureCoreHwm(
            AutoHwmProfile profile,
            ulong memoryLimitBytes,
            ulong budgetBytes
        ) => inner.ConfigureCoreHwm(profile, memoryLimitBytes, budgetBytes);

        public CoreHwmBudgetSnapshot GetCoreHwmBudgetSnapshot() => inner.GetCoreHwmBudgetSnapshot();

        public void ResetCoreHwmBudgetMetrics() => inner.ResetCoreHwmBudgetMetrics();

        public void ConfigureApplicationJobQueue(ZLinkApplicationJobQueue applicationJobQueue) =>
            inner.ConfigureApplicationJobQueue(applicationJobQueue);

        public IDealerSocket CreateDealerSocket() => inner.CreateDealerSocket();

        public IRouterSocket CreateRouterSocket() => inner.CreateRouterSocket();

        public IPubSocket CreatePublisherSocket() => inner.CreatePublisherSocket();

        public ISubSocket CreateSubscriberSocket() => inner.CreateSubscriberSocket();

        public IZLinkBackendSpotNode CreateSpotNode(string meshName)
        {
            var node = inner.CreateSpotNode(meshName);
            if (node is ZLinkBackendSpotNodeWrapper wrapper)
                wrapper.NativeNode._beforeSocketDispose = socket =>
                    onRouterCloseLinger(meshName, socket.Options.Linger);
            return node;
        }

        public IZLinkBackendStreamSocket CreateStreamSocket(
            string standaloneMeshName,
            IZLinkBackendSpotNode? actorDispatchNode = null
        ) => inner.CreateStreamSocket(standaloneMeshName, actorDispatchNode);

        public ValueTask DisposeAsync() => inner.DisposeAsync();
    }
}
