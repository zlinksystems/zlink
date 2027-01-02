using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests;

public sealed class RouteMeshRuntimeServiceTests(Xunit.Abstractions.ITestOutputHelper output)
{
    [Fact]
    public async Task RegisteredStatusBeforeStartUsesTheObservationPublisher()
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options
                .AddRouteMesh("status-before-start")
                .Listen("tcp://127.0.0.1:0")
                .Channel("registered")
                .Server();
            options.AddRouteMesh("unqueried").Listen("tcp://127.0.0.1:0");
            options.UseTestLocationStore();
            options.AddClientServerChannel("work").Client();
            options
                .AddFanoutChannel("events")
                .EnableSubscriber()
                .AddHandler<StatusEventHandler, string>();
        });
        await using var provider = services.BuildServiceProvider();
        var mesh = provider.GetRequiredService<IZLinkRouteMeshRuntime>();
        var clientServer = provider.GetRequiredService<IZLinkClientServerRuntime>();
        var fanout = provider.GetRequiredService<IZLinkFanoutRuntime>();
        var fanoutInitial = fanout.GetStatus("events");
        Assert.Equal(ZLinkTopologyState.Starting, fanoutInitial.State);
        Assert.False(fanoutInitial.IsReady);
        await using var fanoutObservation = fanout.ObserveAsync("events").GetAsyncEnumerator();
        Assert.True(await fanoutObservation.MoveNextAsync());
        Assert.Equal(fanoutInitial.Sequence, fanoutObservation.Current.Status.Sequence);
        var initial = mesh.GetStatus("status-before-start");
        Assert.Equal(ZLinkTopologyState.Starting, initial.State);
        Assert.False(initial.IsReady);
        Assert.Equal("registered", Assert.Single(initial.Channels).ChannelName);
        Assert.Same(initial, mesh.GetStatus("status-before-start"));
        await using var observation = mesh.ObserveAsync("status-before-start").GetAsyncEnumerator();
        Assert.True(await observation.MoveNextAsync());
        Assert.Equal(initial.Sequence, observation.Current.Status.Sequence);
        var channel = clientServer.GetStatus("work");
        Assert.Equal(ZLinkTopologyState.Starting, channel.State);
        Assert.False(channel.IsReady);
        await using var channelObservation = clientServer.ObserveAsync("work").GetAsyncEnumerator();
        Assert.True(await channelObservation.MoveNextAsync());
        Assert.Equal(channel.Sequence, channelObservation.Current.Status.Sequence);
        Assert.Throws<ZLinkConfigurationException>(() => mesh.GetStatus("missing"));
        Assert.Throws<ZLinkConfigurationException>(() => clientServer.GetStatus("missing"));
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);
        await provider
            .GetRequiredService<ZLinkFrameworkRuntime>()
            .StartAsync(CancellationToken.None);
        provider.GetRequiredService<ZLinkRouteMeshRuntimeService>().Start();
        Assert.Equal(ZLinkTopologyState.Starting, mesh.GetStatus("status-before-start").State);
        Assert.False(mesh.GetStatus("status-before-start").IsReady);
        Assert.Equal(ZLinkTopologyState.Starting, clientServer.GetStatus("work").State);
        Assert.Equal(ZLinkTopologyState.Starting, fanout.GetStatus("events").State);
        await hosted.StartAsync(CancellationToken.None);
        Assert.True(mesh.GetStatus("status-before-start").IsReady);
        await hosted.StopAsync(CancellationToken.None);
        Assert.Equal(ZLinkTopologyState.Stopped, mesh.GetStatus("unqueried").State);
        var stopped = mesh.GetStatus("status-before-start");
        Assert.Equal(ZLinkTopologyState.Stopped, stopped.State);
        Assert.False(stopped.IsReady);
        Assert.Equal(ZLinkTopologyState.Stopped, clientServer.GetStatus("work").State);
        Assert.Equal(ZLinkTopologyState.Stopped, fanout.GetStatus("events").State);
        await using var terminal = mesh.ObserveAsync("status-before-start").GetAsyncEnumerator();
        Assert.True(await terminal.MoveNextAsync());
        Assert.Equal(stopped.Sequence, terminal.Current.Status.Sequence);
    }

    public sealed class StatusEventHandler : IZLinkFanoutHandler<string>
    {
        public ValueTask HandleAsync(
            string message,
            ZLinkPublishMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    [Fact]
    public async Task AutomaticChannelDispatch()
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var replyGate = new RouteMeshReplyGate();
        await using var first = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            listenEndpoint: "tcp://127.0.0.1:0",
            routingId: RoutingId.From("aa-route-owner-first"),
            registerServerChannel: true,
            locationStore: store
        );
        await using var second = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            listenEndpoint: "tcp://127.0.0.1:0",
            routingId: RoutingId.From("bb-route-owner-second"),
            registerServerChannel: true,
            locationStore: store,
            configureServices: services => services.AddSingleton(replyGate),
            configureServerChannel: channel =>
                channel.AddRequestHandler<
                    DelayedRouteReplyHandler,
                    DelayedRouteRequest,
                    DelayedRouteReply
                >()
        );

        await WaitForStatusAsync(
            first.Runtime,
            status =>
                status.Peers.Any(peer =>
                    peer.NodeRid == second.LocalNodeRid && peer.State == ZLinkPeerState.Ready
                )
        );
        await WaitForStatusAsync(
            second.Runtime,
            status =>
                status.Peers.Any(peer =>
                    peer.NodeRid == first.LocalNodeRid && peer.State == ZLinkPeerState.Ready
                )
        );
        var firstPeer = await first.NativeNode._lane.RunAsync(() =>
            first.NativeNode._peersByRid[second.LocalNodeRid]
        );
        var secondPeer = await second.NativeNode._lane.RunAsync(() =>
            second.NativeNode._peersByRid[first.LocalNodeRid]
        );

        var pending = first
            .RouteClient.RequestToChannel(
                RuntimeFixture.MeshName,
                new DelayedRouteRequest("in-flight")
            )
            .Timeout(TimeSpan.FromSeconds(5))
            .Async<DelayedRouteReply>()
            .AsTask();
        await replyGate.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var rows = (
            await first.Store.ListMeshNodesAsync(RuntimeFixture.MeshName, new ZLinkPageRequest(16))
        ).Items;
        foreach (var descriptor in rows)
            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                await first.Store.RemoveMeshNodeAsync(
                    new ZLinkMeshNodeDescriptorKey(RuntimeFixture.MeshName, descriptor.Rid),
                    new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration)
                )
            );
        Assert.Empty(
            (
                await first.Store.ListMeshNodesAsync(
                    RuntimeFixture.MeshName,
                    new ZLinkPageRequest(16)
                )
            ).Items
        );
        await first.AutoConnect.ReconcilePeerAsync(
            RuntimeFixture.MeshName,
            second.LocalNodeRid,
            CancellationToken.None
        );
        await second.AutoConnect.ReconcilePeerAsync(
            RuntimeFixture.MeshName,
            first.LocalNodeRid,
            CancellationToken.None
        );
        Assert.Empty(
            (
                await first.Store.ListMeshNodesAsync(
                    RuntimeFixture.MeshName,
                    new ZLinkPageRequest(16)
                )
            ).Items
        );
        Assert.True(
            first.NativeNode.PeerOwnerValues!.IsTargetOwnerKnownInvalid(
                RuntimeFixture.MeshName,
                second.LocalNodeRid,
                firstPeer.LifecycleGeneration
            )
        );
        Assert.True(
            second.NativeNode.PeerOwnerValues!.IsTargetOwnerKnownInvalid(
                RuntimeFixture.MeshName,
                first.LocalNodeRid,
                secondPeer.LifecycleGeneration
            )
        );
        var secondPeerSnapshot = Assert.Single(
            second.NativeNode.Peers(),
            peer => peer.RoutingId == first.LocalNodeRid
        );
        Assert.Equal(MeshPeerState.Admitted, secondPeerSnapshot.State);
        Assert.Equal(first.ListenEndpoint, secondPeerSnapshot.Endpoint);
        Assert.Equal(secondPeer.LifecycleGeneration, secondPeerSnapshot.LifecycleGeneration);
        Assert.DoesNotContain(
            second.LocalNodeRid,
            first
                .NativeNode._channelSelection.Candidates(RuntimeFixture.MeshName)
                .Select(static peer => peer.RoutingId)
        );
        Assert.DoesNotContain(
            first.LocalNodeRid,
            second
                .NativeNode._channelSelection.Candidates(RuntimeFixture.MeshName)
                .Select(static peer => peer.RoutingId)
        );
        Assert.Same(
            firstPeer,
            await first.NativeNode._lane.RunAsync(() =>
                first.NativeNode._peersByRid[second.LocalNodeRid]
            )
        );
        Assert.Same(
            secondPeer,
            await second.NativeNode._lane.RunAsync(() =>
                second.NativeNode._peersByRid[first.LocalNodeRid]
            )
        );
        Assert.False(pending.IsCompleted);

        replyGate.Release.TrySetResult();
        Assert.Equal("in-flight", (await pending.WaitAsync(TimeSpan.FromSeconds(5))).Value);
    }

    [Fact]
    public async Task ManualChannelDispatch()
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        await using var target = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            listenEndpoint: "tcp://127.0.0.1:0",
            registerServerChannel: true,
            locationStore: store
        );
        await using var source = await RuntimeFixture.StartManualAsync(
            ZLinkMeshNodeObjectRole.Server,
            target.LocalNodeRid,
            target.ListenEndpoint,
            registerServerChannel: true
        );

        await WaitForStatusAsync(
            source.Runtime,
            status =>
                status.Peers.Any(peer =>
                    peer.NodeRid == target.LocalNodeRid && peer.State == ZLinkPeerState.Ready
                )
        );

        Assert.NotNull(source.NativeNode.PeerOwnerValues);
        await source
            .FrameworkRuntime.Services.GetRequiredService<ZLinkStoreLocationResolvers>()
            .ReadAllMeshNodesRawAsync(RuntimeFixture.MeshName);
        var admitted = await source.NativeNode._lane.RunAsync(() =>
            source.NativeNode._peersByRid[target.LocalNodeRid]
        );
        Assert.True(
            source.NativeNode.PeerOwnerValues.IsTargetOwnerKnownInvalid(
                RuntimeFixture.MeshName,
                target.LocalNodeRid,
                admitted.LifecycleGeneration
            )
        );
        Assert.Contains(
            target.LocalNodeRid,
            source
                .NativeNode._channelSelection.Candidates(RuntimeFixture.MeshName)
                .Select(static peer => peer.RoutingId)
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AutomaticPeerLifecycle(bool forceStop)
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        await using var first = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            listenEndpoint: "tcp://127.0.0.1:0",
            registerServerChannel: true,
            locationStore: store
        );
        await using var second = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            listenEndpoint: "tcp://127.0.0.1:0",
            registerServerChannel: true,
            locationStore: store
        );
        await WaitForStatusAsync(
            first.Runtime,
            status =>
                status.Peers.Any(peer =>
                    peer.NodeRid == second.LocalNodeRid && peer.State == ZLinkPeerState.Ready
                )
        );
        await WaitForStatusAsync(
            second.Runtime,
            status =>
                status.Peers.Any(peer =>
                    peer.NodeRid == first.LocalNodeRid && peer.State == ZLinkPeerState.Ready
                )
        );

        var descriptors = (
            await first.Store.ListMeshNodesAsync(RuntimeFixture.MeshName, new ZLinkPageRequest(16))
        ).Items;
        foreach (var descriptor in descriptors)
            await first.Store.RemoveMeshNodeAsync(
                new ZLinkMeshNodeDescriptorKey(RuntimeFixture.MeshName, descriptor.Rid),
                new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration)
            );
        await second.StopLocationRuntimeAsync();
        await first
            .FrameworkRuntime.Services.GetRequiredService<ZLinkStoreLocationResolvers>()
            .ReadAllMeshNodesRawAsync(RuntimeFixture.MeshName);
        await first.AutoConnect.ReconcilePeerAsync(
            RuntimeFixture.MeshName,
            second.LocalNodeRid,
            CancellationToken.None
        );

        if (forceStop)
            await second.NativeNode.ForceStopAsync(CancellationToken.None);
        else
            await second.StopAsync();
        await first.AutoConnect.ReconcilePeerAsync(
            RuntimeFixture.MeshName,
            second.LocalNodeRid,
            CancellationToken.None
        );

        await WaitForStatusAsync(
            first.Runtime,
            status =>
                status.Peers.All(peer =>
                    peer.NodeRid != second.LocalNodeRid || peer.State != ZLinkPeerState.Ready
                ),
            TimeSpan.FromSeconds(5)
        );
        await first.AutoConnect.ReconcilePeerAsync(
            RuntimeFixture.MeshName,
            second.LocalNodeRid,
            CancellationToken.None
        );
        Assert.DoesNotContain(
            first.NativeNode._channelSelection.Candidates(RuntimeFixture.MeshName),
            peer => peer.RoutingId == second.LocalNodeRid
        );
    }

    [Fact]
    public async Task AutomaticObjectPlacement()
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        await using var target = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            listenEndpoint: "tcp://127.0.0.1:0",
            locationStore: store,
            configureObjects: server =>
            {
                server.AddEntrySpot<BoundSessionDisconnect.DEntry>();
                server.AddSpotFactory<BoundSessionDisconnect.DRoom>(
                    "room",
                    factory => factory.DisableRelocation()
                );
            }
        );
        await using var source = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Client,
            listenEndpoint: "tcp://127.0.0.1:0",
            locationStore: store
        );
        await WaitForStatusAsync(
            source.Runtime,
            status =>
                status.Peers.Any(peer =>
                    peer.NodeRid == target.LocalNodeRid && peer.State == ZLinkPeerState.Ready
                )
        );
        var peer = await source.NativeNode._lane.RunAsync(() =>
            source.NativeNode._peersByRid[target.LocalNodeRid]
        );
        var resolvers =
            source.FrameworkRuntime.Services.GetRequiredService<ZLinkStoreLocationResolvers>();
        var sourceNode = source.FrameworkRuntime.GetMeshNodeRuntime(RuntimeFixture.MeshName).Node;
        var placement = await resolvers.SelectPlacementAsync(
            RuntimeFixture.MeshName,
            ZLinkPlacementObjectKind.UserSpot,
            "room",
            sourceNode,
            new ZLinkPlacementExclusions(),
            CancellationToken.None
        );
        Assert.Equal(target.LocalNodeRid, placement?.Rid);

        var row = (
            await source.Store.ListMeshNodesAsync(RuntimeFixture.MeshName, new ZLinkPageRequest(16))
        ).Items.Single(descriptor => descriptor.Rid == target.LocalNodeRid);
        var ownerLease = Assert.IsType<ZLinkOwnerLeaseReadResult.Found>(
            await source.Store.ReadOwnerLeaseAsync(row.OwnerId)
        );
        Assert.True(ownerLease.LeaseExpiresAt > ownerLease.StoreNow);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            await source.Store.RemoveMeshNodeAsync(
                new ZLinkMeshNodeDescriptorKey(RuntimeFixture.MeshName, row.Rid),
                new ZLinkLocationOwnerToken(row.OwnerId, row.LeaseGeneration)
            )
        );
        Assert.DoesNotContain(
            (
                await source.Store.ListMeshNodesAsync(
                    RuntimeFixture.MeshName,
                    new ZLinkPageRequest(16)
                )
            ).Items,
            descriptor => descriptor.Rid == row.Rid
        );
        await resolvers.ReadAllMeshNodesRawAsync(RuntimeFixture.MeshName);
        Assert.Null(
            await resolvers.SelectPlacementAsync(
                RuntimeFixture.MeshName,
                ZLinkPlacementObjectKind.UserSpot,
                "room",
                sourceNode,
                new ZLinkPlacementExclusions(),
                CancellationToken.None
            )
        );

        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await source.Store.UpdateMeshNodeAsync(
                    row with
                    {
                        DescriptorRevision = row.DescriptorRevision + 1,
                    },
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        await resolvers.ReadAllMeshNodesRawAsync(RuntimeFixture.MeshName);
        placement = await resolvers.SelectPlacementAsync(
            RuntimeFixture.MeshName,
            ZLinkPlacementObjectKind.UserSpot,
            "room",
            sourceNode,
            new ZLinkPlacementExclusions(),
            CancellationToken.None
        );

        Assert.Equal(target.LocalNodeRid, placement?.Rid);
        Assert.Same(
            peer,
            await source.NativeNode._lane.RunAsync(() =>
                source.NativeNode._peersByRid[target.LocalNodeRid]
            )
        );
    }

    [Fact]
    public async Task AutomaticEndpointLifecycle()
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        await using var first = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            listenEndpoint: "tcp://127.0.0.1:0",
            routingId: RoutingId.From("aa-route-replacement-first"),
            registerServerChannel: true,
            locationStore: store
        );
        await using var second = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            listenEndpoint: "tcp://127.0.0.1:0",
            routingId: RoutingId.From("bb-route-replacement-second"),
            registerServerChannel: true,
            locationStore: store
        );
        await WaitForStatusAsync(
            first.Runtime,
            status =>
                status.Peers.Any(peer =>
                    peer.NodeRid == second.LocalNodeRid && peer.State == ZLinkPeerState.Ready
                )
        );
        var oldPeer = await first.NativeNode._lane.RunAsync(() =>
            first.NativeNode._peersByRid[second.LocalNodeRid]
        );
        var remoteRow = (
            await first.Store.ListMeshNodesAsync(RuntimeFixture.MeshName, new ZLinkPageRequest(16))
        ).Items.Single(row => row.Rid == second.LocalNodeRid);
        await second.StopLocationRuntimeAsync();
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            await first.Store.RemoveMeshNodeAsync(
                new ZLinkMeshNodeDescriptorKey(RuntimeFixture.MeshName, second.LocalNodeRid),
                new ZLinkLocationOwnerToken(remoteRow.OwnerId, remoteRow.LeaseGeneration)
            )
        );
        var replacementOwner = Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
            await first.Store.ClaimOwnerLeaseAsync(
                "route-endpoint-replacement",
                TimeSpan.FromMinutes(1)
            )
        );
        var replacementRid = RoutingId.From($"{second.LocalNodeRid.ToHex()}-new");
        var replacement = remoteRow with
        {
            Rid = replacementRid,
            OwnerId = replacementOwner.Token.OwnerId,
            LeaseGeneration = replacementOwner.Token.LeaseGeneration,
            LifecycleGeneration = 1,
            DescriptorRevision = 1,
            UpdatedAt = replacementOwner.StoreNow,
        };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await first.Store.UpdateMeshNodeAsync(
                    replacement,
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        await first
            .FrameworkRuntime.Services.GetRequiredService<ZLinkStoreLocationResolvers>()
            .ReadAllMeshNodesRawAsync(RuntimeFixture.MeshName);

        await first.AutoConnect.ReconcilePeerAsync(
            RuntimeFixture.MeshName,
            replacementRid,
            CancellationToken.None
        );

        await WaitForStatusAsync(
            first.Runtime,
            status =>
                status.Peers.All(peer =>
                    peer.NodeRid != second.LocalNodeRid || peer.State != ZLinkPeerState.Ready
                ),
            TimeSpan.FromSeconds(5)
        );
        Assert.NotNull(oldPeer);
        Assert.DoesNotContain(
            first.NativeNode._channelSelection.Candidates(RuntimeFixture.MeshName),
            peer => peer.RoutingId == second.LocalNodeRid
        );
        await WaitForStatusAsync(
            first.Runtime,
            status =>
                status.Peers.Any(peer =>
                    peer.NodeRid == replacementRid && peer.State != ZLinkPeerState.Ready
                ),
            TimeSpan.FromSeconds(5)
        );
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            await first.Store.RemoveMeshNodeAsync(
                new ZLinkMeshNodeDescriptorKey(RuntimeFixture.MeshName, replacementRid),
                new ZLinkLocationOwnerToken(replacement.OwnerId, replacement.LeaseGeneration)
            )
        );
        await first.AutoConnect.ReconcilePeerAsync(
            RuntimeFixture.MeshName,
            replacementRid,
            CancellationToken.None
        );
        Assert.False(
            await first.NativeNode._lane.RunAsync(() =>
                first.NativeNode._peersByRid.ContainsKey(replacementRid)
            )
        );
    }

    [Fact]
    public async Task ManualEndpointLifecycle()
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        await using var first = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            listenEndpoint: "tcp://127.0.0.1:0",
            routingId: RoutingId.From("aa-route-endpoint-first"),
            registerServerChannel: true,
            locationStore: store
        );
        await using var second = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            listenEndpoint: "tcp://127.0.0.1:0",
            routingId: RoutingId.From("bb-route-endpoint-second"),
            registerServerChannel: true,
            locationStore: store
        );
        await WaitForStatusAsync(
            first.Runtime,
            status =>
                status.Peers.Any(peer =>
                    peer.NodeRid == second.LocalNodeRid && peer.State == ZLinkPeerState.Ready
                )
        );
        var remoteRow = (
            await first.Store.ListMeshNodesAsync(RuntimeFixture.MeshName, new ZLinkPageRequest(16))
        ).Items.Single(row => row.Rid == second.LocalNodeRid);
        await second.StopLocationRuntimeAsync();
        var targetOwner = Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
            await first.Store.ClaimOwnerLeaseAsync(remoteRow.OwnerId, TimeSpan.FromMinutes(1))
        );
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await first.Store.UpdateMeshNodeAsync(
                    remoteRow with
                    {
                        LeaseGeneration = targetOwner.Token.LeaseGeneration,
                        DescriptorRevision = remoteRow.DescriptorRevision + 1,
                        Endpoint = "tcp://127.0.0.1:1",
                        UpdatedAt = targetOwner.StoreNow,
                    },
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        await first.AutoConnect.ReconcilePeerAsync(
            RuntimeFixture.MeshName,
            second.LocalNodeRid,
            CancellationToken.None
        );
        await WaitForStatusAsync(
            first.Runtime,
            status =>
                status.Peers.All(peer =>
                    peer.NodeRid != second.LocalNodeRid || peer.State != ZLinkPeerState.Ready
                ),
            TimeSpan.FromSeconds(5)
        );

        await using var manual = await RuntimeFixture.StartManualAsync(
            ZLinkMeshNodeObjectRole.Server,
            second.LocalNodeRid,
            second.ListenEndpoint,
            registerServerChannel: true
        );
        await WaitForStatusAsync(
            manual.Runtime,
            status =>
                status.Peers.Any(peer =>
                    peer.NodeRid == second.LocalNodeRid && peer.State == ZLinkPeerState.Ready
                )
        );
        manual.NativeNode.DisconnectPeer(second.LocalNodeRid);
        await WaitForStatusAsync(
            manual.Runtime,
            status => status.Peers.All(peer => peer.NodeRid != second.LocalNodeRid),
            TimeSpan.FromSeconds(5)
        );
    }

    private sealed record DelayedRouteRequest(string Value);

    private sealed record DelayedRouteReply(string Value);

    private sealed class RouteMeshReplyGate
    {
        internal TaskCompletionSource Started { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class DelayedRouteReplyHandler(RouteMeshReplyGate gate)
        : IZLinkRequestHandler<DelayedRouteRequest, DelayedRouteReply>
    {
        public async ValueTask<DelayedRouteReply> HandleAsync(
            DelayedRouteRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            gate.Started.TrySetResult();
            await gate.Release.Task.WaitAsync(cancellationToken);
            return new DelayedRouteReply(request.Value);
        }
    }

#if DEBUG
    [Fact]
    public async Task LifecycleChecksDoNotReadFullStatus()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        var runtime = fixture.FrameworkRuntime;
        var node = runtime.GetMeshNodeRuntime(RuntimeFixture.MeshName).Node;
        var generation = node.MeshStatus().LifecycleGeneration;
        var sessionRid = RoutingId.From("lifecycle-session");
        await using var socket = System.Reflection.DispatchProxy.Create<
            Zlink.Framework.Runtime.Backend.Contracts.IZLinkBackendStreamSocket,
            LifecycleStreamSocket
        >();
        var stream = new ZLinkManagedStream(socket, sessionRid, runtime.Registration.Codecs);
        var context = new ZLinkSessionContext(
            runtime,
            stream,
            null!,
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        const string actorId = "lifecycle-check";
        const string bindingToken = "lifecycle-binding";
        var actor = new ZLinkSessionActor(context, actorId, sessionRid, bindingToken);
        var route = ZLinkSessionBindingRoute.Create(
            new ActorRef(actorId, 1, RuntimeFixture.MeshName, node.RoutingId),
            RuntimeFixture.MeshName,
            generation,
            1,
            1
        );
        runtime.BindSessionActor(
            actorId,
            context,
            bindingToken,
            actor,
            1,
            route,
            generation,
            node.RoutingId,
            "fixture-owner",
            1
        );
        var entries = 0;
        ZLinkStateLane.WorkObserver.Value = (stage, _) =>
        {
            if (
                stage == "lane-entry"
                && new StackTrace()
                    .GetFrames()
                    .Any(frame =>
                        frame.GetMethod()?.DeclaringType == typeof(ZLinkManagedMeshNode)
                        && frame.GetMethod()?.Name == nameof(ZLinkManagedMeshNode.Status)
                    )
            )
                Interlocked.Increment(ref entries);
        };
        try
        {
            Assert.Equal(generation, node.LifecycleGeneration);
            using var payload = Message.From("{}"u8.ToArray());
            var header = new Systems.Zlink.Stream.Connector.Contracts.ZlinkStreamHeader(
                Systems.Zlink.Stream.Connector.Contracts.ZlinkStreamMessageKind.Request,
                Systems.Zlink.Stream.Connector.Contracts.ZlinkStreamCodec.Json,
                Systems.Zlink.Stream.Connector.Contracts.ZlinkStreamHeaderFlags.HasRequestSeq,
                new Systems.Zlink.Stream.Connector.Contracts.ZlinkStreamRequestSeq(1),
                "LifecycleProbe",
                Systems.Zlink.Stream.Connector.Contracts.ZlinkStreamMetadata.Empty
            );
            var localError = await Record.ExceptionAsync(async () =>
                await context.ActorCoordinator.RelayToActorAsync(
                    actor,
                    header,
                    payload,
                    static (_, _, _) => ValueTask.CompletedTask,
                    CancellationToken.None
                )
            );
            Assert.Equal(
                ZLinkFrameworkErrorKind.NotFound,
                Assert.IsType<ZLinkFrameworkException>(localError).Kind
            );
            using var wireHeader = Message.From(
                ZLinkStreamProtocolDefaults.EncodeHeader(header).ToArray()
            );
            var parts = new[] { wireHeader, payload };
            var stale = ZLinkServiceWireCodec.CreateActorRecord(
                true,
                1,
                new MeshOperationId(1, 2),
                new ActorRef(actorId, 1, RuntimeFixture.MeshName, node.RoutingId),
                generation ^ 1UL << 63,
                1,
                1,
                ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts)
            );
            var error = await Assert.ThrowsAsync<ZlinkSubmitException>(() =>
                node.SubmitActorPacketAsync(
                        node.RoutingId,
                        generation ^ 1UL << 63,
                        stale,
                        parts,
                        1,
                        TimeSpan.FromSeconds(1),
                        null,
                        CancellationToken.None
                    )
                    .AsTask()
            );
            Assert.Equal(ZlinkSubmitException.ErrorCode.NotConnected, error.Result);
        }
        finally
        {
            ZLinkStateLane.WorkObserver.Value = null;
            runtime.UnbindSessionActor(actorId, context, bindingToken);
        }
        output.WriteLine($"lifecycle full Status reads: {entries}");
        Assert.Equal(0, entries);
    }

    private class LifecycleStreamSocket : System.Reflection.DispatchProxy
    {
        protected override object? Invoke(System.Reflection.MethodInfo? method, object?[]? args)
        {
            if (method?.Name == "SendAsync")
            {
                ((Message)args![1]!).Dispose();
                return Task.CompletedTask;
            }
            if (method?.Name == "DisposeAsync")
                return ValueTask.CompletedTask;
            throw new NotSupportedException(method?.Name);
        }
    }
#endif

    [Fact]
    public async Task HostStateChangeReusesUnchangedPeerAndChannelGraph()
    {
        await using var fixture = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            registerServerChannel: true
        );
        await fixture.PublishDescriptorAsync(
            RoutingId.From("graph-peer"),
            ZLinkMeshNodeObjectRole.Client
        );
        var initial = await WaitForStatusAsync(fixture.Runtime, status => status.Peers.Count == 1);
        Assert.NotEmpty(initial.Peers);
        Assert.NotEmpty(initial.Channels);
        Assert.Same(initial, fixture.Runtime.GetStatus(RuntimeFixture.MeshName));
        fixture.SetHostState(ZLinkFrameworkRuntimeState.Relocating);
        var changed = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
        Assert.NotSame(initial, changed);
        Assert.Same(initial.Peers, changed.Peers);
        Assert.Same(initial.Channels, changed.Channels);
        Assert.Equal(initial.Sequence + 1, changed.Sequence);
        Assert.Same(changed, fixture.Runtime.GetStatus(RuntimeFixture.MeshName));
    }

    [Fact]
    public async Task PeerReplacementWithUnchangedCountPublishesNewStatus()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Client);
        var firstRid = RoutingId.From("z-status-peer");
        var secondRid = RoutingId.From("a-status-peer");
        await fixture.PublishDescriptorAsync(firstRid, ZLinkMeshNodeObjectRole.Client);
        await fixture.PublishDescriptorAsync(secondRid, ZLinkMeshNodeObjectRole.Client);
        var initial = await WaitForStatusAsync(fixture.Runtime, status => status.Peers.Count == 2);
        Assert.Same(initial, fixture.Runtime.GetStatus(RuntimeFixture.MeshName));

        await fixture.RemoveDescriptorAsync(firstRid);
        var replacementRid = RoutingId.From("m-status-peer");
        await fixture.PublishDescriptorAsync(replacementRid, ZLinkMeshNodeObjectRole.Client);
        var changed = await WaitForStatusAsync(
            fixture.Runtime,
            status =>
                status.Peers.Count == 2 && status.Peers.Any(peer => peer.NodeRid == replacementRid)
        );
        Assert.NotSame(initial, changed);
        Assert.True(changed.Sequence > initial.Sequence);
        Assert.DoesNotContain(changed.Peers, peer => peer.NodeRid == firstRid);
        Assert.Contains(changed.Peers, peer => peer.NodeRid == secondRid);
        Assert.Same(initial.Channels, changed.Channels);
        Assert.Same(changed, fixture.Runtime.GetStatus(RuntimeFixture.MeshName));
    }

    [Fact]
    public async Task UnchangedDescriptorProjectionDoesNotAllocatePerPeer()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        const int queries = 1_000;
        const int descriptors = 32;
        long Measure()
        {
            for (var index = 0; index < 100; index++)
                fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
            var before = GC.GetAllocatedBytesForCurrentThread();
            for (var index = 0; index < queries; index++)
                fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
            return GC.GetAllocatedBytesForCurrentThread() - before;
        }
        var baseline = Measure();
        for (var index = 0; index < descriptors; index++)
            await fixture.PublishDescriptorAsync(
                RoutingId.From($"descriptor-{index}"),
                ZLinkMeshNodeObjectRole.Client
            );
        var initial = await WaitForStatusAsync(
            fixture.Runtime,
            status => status.Peers.Count == descriptors
        );
        var projected = Measure();
        output.WriteLine(
            $"queries={queries}; descriptors={descriptors}; baseline={baseline}; projected={projected}; growth={projected - baseline}"
        );
        Assert.Same(initial, fixture.Runtime.GetStatus(RuntimeFixture.MeshName));
        Assert.All(initial.Peers, peer => Assert.Equal(ZLinkPeerState.NotConnected, peer.State));
        Assert.True(
            projected - baseline < queries * descriptors * 32L,
            $"Descriptor projection allocated {projected - baseline} extra bytes for {queries * descriptors} peer visits."
        );
    }

    [Fact]
    public async Task UnchangedPhysicalPeersDoNotIncreaseAllocationPerStatusQuery()
    {
        const int queries = 256;
        const int allocationGrowthLimitBytesPerQuery = 64;
        await using var fixture = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            registerServerChannel: true
        );
        await fixture.WithAdmittedPeersAsync(async node =>
        {
            async Task<long> MeasureAsync(int peerCount)
            {
                await node._lane.RunAsync(() =>
                {
                    node._peersByRid.Clear();
                    for (var index = 0; index < peerCount; index++)
                    {
                        var rid = RoutingId.From($"allocation-peer-{index:D2}");
                        RuntimeFixture.AddAdmittedPeerOnLane(
                            node,
                            rid,
                            (ulong)index + 1,
                            new Dictionary<string, uint> { [RuntimeFixture.MeshName] = 100 }
                        );
                    }
                });
                var status = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
                Assert.Equal(peerCount, status.Peers.Count);
                Assert.Equal(peerCount, status.ReadyPeerCount);
                Assert.Equal(peerCount, Assert.Single(status.Channels).ReadyTargetCount);
                return PerCallAllocation.MinWindow(
                    () => Assert.Same(status, fixture.Runtime.GetStatus(RuntimeFixture.MeshName)),
                    queries,
                    warmup: queries
                );
            }

            var small = await MeasureAsync(4);
            var large = await MeasureAsync(64);
            var growth = (double)(large - small) / queries;
            output.WriteLine(
                $"GetStatus B/call: 4 peers = {(double)small / queries}, 64 peers = {(double)large / queries}; growth = {growth}"
            );
            Assert.True(
                growth <= allocationGrowthLimitBytesPerQuery,
                $"GetStatus allocation grew by {growth} B/call; limit is {allocationGrowthLimitBytesPerQuery} B/call."
            );
        });
    }

    [Fact]
    public async Task SameCountPhysicalPeerReplacementPublishesNextSequence()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        await fixture.WithAdmittedPeersAsync(async node =>
        {
            var firstRid = RoutingId.From("first-physical-peer");
            var replacementRid = RoutingId.From("replacement-physical-peer");
            var channels = new Dictionary<string, uint>();
            await node._lane.RunAsync(() =>
                RuntimeFixture.AddAdmittedPeerOnLane(node, firstRid, 1, channels)
            );
            var initial = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
            Assert.Equal(firstRid, Assert.Single(initial.Peers).NodeRid);

            await node._lane.RunAsync(() =>
            {
                Assert.True(node._peersByRid.Remove(firstRid));
                RuntimeFixture.AddAdmittedPeerOnLane(node, replacementRid, 2, channels);
            });
            var changed = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
            Assert.Equal(initial.Sequence + 1, changed.Sequence);
            Assert.Equal(replacementRid, Assert.Single(changed.Peers).NodeRid);
            Assert.Equal(initial.ReadyPeerCount, changed.ReadyPeerCount);
            Assert.Same(initial.Channels, changed.Channels);
        });
    }

    [Fact]
    public async Task PeerChannelWeightCrossingZeroChangesPublicReadiness()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        await fixture.WithAdmittedPeersAsync(async node =>
        {
            var rid = RoutingId.From("weight-peer");
            var weights = new Dictionary<string, uint> { ["remote-channel"] = 100 };
            await node._lane.RunAsync(() =>
                RuntimeFixture.AddAdmittedPeerOnLane(node, rid, 1, weights)
            );
            var ready = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
            Assert.Equal(
                new ZLinkChannelStatus("remote-channel", true, 1),
                Assert.Single(ready.Channels)
            );

            await node._lane.RunAsync(() => weights["remote-channel"] = 0);
            var unavailable = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
            Assert.Equal(ready.Sequence + 1, unavailable.Sequence);
            Assert.Same(ready.Peers, unavailable.Peers);
            Assert.Equal(
                new ZLinkChannelStatus("remote-channel", false, 0),
                Assert.Single(unavailable.Channels)
            );

            await node._lane.RunAsync(() => weights["remote-channel"] = 1);
            var recovered = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
            Assert.Equal(unavailable.Sequence + 1, recovered.Sequence);
            Assert.Same(unavailable.Peers, recovered.Peers);
            Assert.Equal(Assert.Single(ready.Channels), Assert.Single(recovered.Channels));
        });
    }

    [Fact]
    public async Task LocalActorAndSpotCountsPublishWithUnchangedMembership()
    {
        await using var fixture = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            configureObjects: server =>
            {
                server.AddEntrySpot<BoundSessionDisconnect.DEntry>();
                server.AddActorFactory<
                    BoundSessionDisconnect.DActor,
                    BoundSessionDisconnect.DFactory
                >("actor", factory => factory.DisableRelocation());
                server.AddSpotFactory<BoundSessionDisconnect.DRoom>(
                    "room",
                    factory => factory.DisableRelocation()
                );
            }
        );
        var initial = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
        var actor = await fixture
            .FrameworkRuntime.Services.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate("status-actor", "actor")
            .InMesh(RuntimeFixture.MeshName)
            .Async();
        Assert.IsType<ZLinkActorCreateResult.Created>(actor);
        var withActor = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
        Assert.True(withActor.Sequence > initial.Sequence);
        Assert.Equal(initial.Placement.ActiveActorCount + 1, withActor.Placement.ActiveActorCount);
        Assert.Equal(initial.Placement.ActiveSpotCount, withActor.Placement.ActiveSpotCount);
        Assert.Same(initial.Peers, withActor.Peers);
        Assert.Same(initial.Channels, withActor.Channels);

        var spot = await fixture
            .FrameworkRuntime.Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("status-room", "room")
            .InMesh(RuntimeFixture.MeshName)
            .Async();
        Assert.Equal(ZLinkSpotCreateState.Created, spot.State);
        var withSpot = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
        Assert.True(withSpot.Sequence > withActor.Sequence);
        Assert.Equal(withActor.Placement.ActiveActorCount, withSpot.Placement.ActiveActorCount);
        Assert.Equal(withActor.Placement.ActiveSpotCount + 1, withSpot.Placement.ActiveSpotCount);
        Assert.Same(withActor.Peers, withSpot.Peers);
        Assert.Same(withActor.Channels, withSpot.Channels);
    }

    [Fact]
    public async Task UnchangedStatusQueriesReuseGraphWithBoundedAllocation()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        for (var index = 0; index < 100; index++)
            fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
        var initial = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
        var entries = 0;
#if DEBUG
        Zlink.Framework.Runtime.Execution.ZLinkStateLane.WorkObserver.Value = (stage, _) =>
        {
            if (stage == "lane-entry")
                entries++;
        };
#endif
        var allocated = GC.GetAllocatedBytesForCurrentThread();
        var reused = 0;
        try
        {
            for (var index = 0; index < 10_000; index++)
                if (ReferenceEquals(initial, fixture.Runtime.GetStatus(RuntimeFixture.MeshName)))
                    reused++;
        }
        finally
        {
            allocated = GC.GetAllocatedBytesForCurrentThread() - allocated;
#if DEBUG
            Zlink.Framework.Runtime.Execution.ZLinkStateLane.WorkObserver.Value = null;
#endif
        }
        output.WriteLine(
            $"status queries: 10000; reused: {reused}; allocated bytes: {allocated}; lane entries: {entries}"
        );
        Assert.Equal(10_000, reused);
        Assert.True(
            allocated < 20_000_000,
            $"status allocated bytes: {allocated}; lane entries: {entries}"
        );
#if DEBUG
        Assert.True(entries <= 60_000, $"status lane entries: {entries}");
#endif
    }

#if DEBUG
    [Fact]
    public async Task Public_ready_RequestToNode_uses_two_turns_and_no_intent_observer()
    {
        await using var target = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            listenEndpoint: "tcp://127.0.0.1:0"
        );
        await using var source = await RuntimeFixture.StartManualAsync(
            ZLinkMeshNodeObjectRole.Client,
            target.LocalNodeRid,
            target.ListenEndpoint
        );
        await WaitForStatusAsync(source.Runtime, status => status.ReadyPeerCount == 1);
        // Warm the typed registry before observing the submission boundary.
        await Record.ExceptionAsync(async () =>
            await source
                .RouteClient.RequestToNode(
                    RuntimeFixture.MeshName,
                    target.LocalNodeRid,
                    new RouteProbe("warm")
                )
                .Async<RouteProbe>()
        );
        var entries = new ConcurrentQueue<Zlink.Framework.Runtime.Execution.ZLinkStateLane>();
        var stages =
            new ConcurrentQueue<(
                string Name,
                Zlink.Framework.Runtime.Execution.ZLinkStateLane? Lane
            )>();
        Zlink.Framework.Runtime.Execution.ZLinkStateLane.WorkObserver.Value = (stage, lane) =>
        {
            if (stage == "lane-entry")
                entries.Enqueue(lane!);
            else
                stages.Enqueue((stage, lane));
        };
        ValueTask<RouteProbe> request;
        try
        {
            request = source
                .RouteClient.RequestToNode(
                    RuntimeFixture.MeshName,
                    target.LocalNodeRid,
                    new RouteProbe("count")
                )
                .Async<RouteProbe>();
        }
        finally
        {
            Zlink.Framework.Runtime.Execution.ZLinkStateLane.WorkObserver.Value = null;
        }
        await Record.ExceptionAsync(async () => await request);
        Assert.Equal(2, entries.Count);
        Assert.Equal(2, entries.Distinct().Count());
        Assert.DoesNotContain(stages, stage => stage.Name == "intent-observer");
        Assert.Same(
            Assert.Single(stages, stage => stage.Name == "registered").Lane,
            Assert.Single(stages, stage => stage.Name == "native-submit").Lane
        );
    }
#endif

    [Fact]
    public async Task Capacity_Metrics_Use_Last_Store_Snapshot_Instead_Of_Local_Actor_Count()
    {
        await using var fixture = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            pollingInterval: TimeSpan.FromMinutes(1)
        );
        var descriptor = Assert.Single(
            (await fixture.Store.ListMeshNodesAsync(RuntimeFixture.MeshName, new())).Items
        );
        descriptor = descriptor with
        {
            DescriptorRevision = descriptor.DescriptorRevision + 1,
            ObjectCapabilities =
            [
                new(
                    ZLinkPlacementObjectKind.Actor,
                    "metric-actor",
                    ZLinkObjectMaintenancePolicyKind.Disabled,
                    false,
                    0
                ),
            ],
        };
        await fixture.Store.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.Renew);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await fixture.Store.ReserveAsync(
                new(
                    ZLinkPlacementObjectKind.Actor,
                    ZLinkAuthorityKeyCodec.EncodeActor("metric-actor"),
                    "metric-actor",
                    ReadOnlyMemory<byte>.Empty,
                    new(descriptor.MeshName, descriptor.Rid),
                    descriptor.LifecycleGeneration,
                    new(descriptor.OwnerId, descriptor.LeaseGeneration),
                    new byte[] { 0x01 },
                    new(1, 0, null)
                )
            )
        );
        var samples = new Dictionary<string, long>();
        using var listener = new System.Diagnostics.Metrics.MeterListener
        {
            InstrumentPublished = (instrument, owner) =>
            {
                if (
                    instrument.Name
                    is "zlink.object.capacity.active"
                        or "zlink.object.capacity.reserved"
                )
                    owner.EnableMeasurementEvents(instrument);
            },
        };
        listener.SetMeasurementEventCallback<long>(
            (instrument, value, tags, _) =>
            {
                var actor = false;
                foreach (var tag in tags)
                    if (tag.Key == "capacity_scope" && (string?)tag.Value == "actor")
                        actor = true;
                if (actor)
                    samples[instrument.Name] = value;
            }
        );
        listener.Start();
        await fixture.Store.ListMeshNodesAsync(RuntimeFixture.MeshName, new());
        listener.RecordObservableInstruments();
        Assert.Equal(1, samples["zlink.object.capacity.reserved"]);
        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await fixture.Store.CommitAsync(reserved.Reservation, new byte[] { 0x02 })
        );
        await fixture.Store.ListMeshNodesAsync(RuntimeFixture.MeshName, new());
        listener.RecordObservableInstruments();
        Assert.Equal(1, samples["zlink.object.capacity.active"]);
        Assert.Equal(0, samples["zlink.object.capacity.reserved"]);
    }

    [Fact]
    public async Task UnchangedStatusQueriesAndSubscriptionsPreserveSequence()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        var initial = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
        Assert.Equal(initial.Sequence, fixture.Runtime.GetStatus(RuntimeFixture.MeshName).Sequence);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var observer = fixture
            .Runtime.ObserveAsync(RuntimeFixture.MeshName, timeout.Token)
            .GetAsyncEnumerator(timeout.Token);
        Assert.True(await observer.MoveNextAsync());
        Assert.Equal(initial.Sequence, observer.Current.Status.Sequence);
        Assert.Same(initial, observer.Current.Status);

        fixture.SetHostState(ZLinkFrameworkRuntimeState.Relocating);
        Assert.True(await observer.MoveNextAsync());
        var relocating = observer.Current.Status;
        Assert.Equal(initial.Sequence + 1, relocating.Sequence);
        fixture.SetHostState(ZLinkFrameworkRuntimeState.Relocated);
        Assert.Equal(
            relocating.Sequence,
            fixture.Runtime.GetStatus(RuntimeFixture.MeshName).Sequence
        );
        fixture.SetHostState(ZLinkFrameworkRuntimeState.Serving);
        Assert.True(await observer.MoveNextAsync());
        Assert.Equal(relocating.Sequence + 1, observer.Current.Status.Sequence);
        fixture.SetHostState(ZLinkFrameworkRuntimeState.Stopped);
        var terminal = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
        Assert.Equal(ZLinkTopologyState.Stopped, terminal.State);
        Assert.True(terminal.State.IsTerminal());
        fixture.SetHostState(ZLinkFrameworkRuntimeState.Serving);
        Assert.Equal(terminal, fixture.Runtime.GetStatus(RuntimeFixture.MeshName));
        Assert.Same(terminal, fixture.Runtime.GetStatus(RuntimeFixture.MeshName));
    }

    [Fact]
    public async Task FirstSourceStatusStartsAtSequenceOne()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        await using var monitoring = fixture.CreateMonitoring(new ControlledDescriptorQuery());
        var first = monitoring.GetStatus(RuntimeFixture.MeshName);
        Assert.Equal(1UL, first.Sequence);
        Assert.Equal(first, monitoring.GetStatus(RuntimeFixture.MeshName));
    }

    [Fact]
    public void Topology_Monitor_Does_Not_Queue_DataPlane_Traffic_Ahead_Of_Peer_Changes()
    {
        using var monitor = new RawMeshMonitor(ZLinkRouteMeshRuntimeService.TopologyMonitorEvents);
        var peerRid = RoutingId.From("aa-observed-peer");

        for (var index = 0; index < 10_000; index++)
        {
            monitor.Publish(MeshMonitorEventKind.MessageSubmitted, MeshNodeState.Started);
            monitor.Publish(MeshMonitorEventKind.OperationCompleted, MeshNodeState.Started);
            monitor.Publish(MeshMonitorEventKind.Backpressured, MeshNodeState.Started);
        }
        monitor.Publish(MeshMonitorEventKind.PeerAdmitted, MeshNodeState.Started, peerRid);

        var topologyEvent = Assert.IsType<MeshMonitorEvent>(monitor.Recv(RecvFlags.DontWait));
        Assert.Equal(MeshMonitorEventKind.PeerAdmitted, topologyEvent.Kind);
        Assert.Equal(peerRid, topologyEvent.PeerRid);
        Assert.Null(monitor.Recv(RecvFlags.DontWait));
    }

    [Fact]
    public async Task ObserveAsync_Converges_When_Peer_Is_Admitted_After_Subscription()
    {
        var targetRid = RoutingId.From("zz-observed-late-peer");
        await using var target = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            listenEndpoint: "tcp://127.0.0.1:0",
            registerServerChannel: true,
            routingId: targetRid
        );
        var targetEndpoint = target.ListenEndpoint;
        await using var source = await RuntimeFixture.StartManualAsync(
            ZLinkMeshNodeObjectRole.Server,
            targetRid,
            targetEndpoint,
            registerServerChannel: true
        );
        await WaitForStatusAsync(
            source.Runtime,
            status =>
                status.Peers.Any(peer =>
                    peer.NodeRid == targetRid && peer.State == ZLinkPeerState.Ready
                )
        );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await using var observer = source
            .Runtime.ObserveAsync(RuntimeFixture.MeshName, timeout.Token)
            .GetAsyncEnumerator(timeout.Token);

        Assert.True(await observer.MoveNextAsync());
        Assert.Contains(
            observer.Current.Status.Peers,
            peer => peer.NodeRid == targetRid && peer.State == ZLinkPeerState.Ready
        );

        await target.StopAsync();
        var disconnected = await MoveUntilAsync(
            observer,
            status =>
                status.Status.Peers.Any(peer =>
                    peer.NodeRid == targetRid && peer.State != ZLinkPeerState.Ready
                )
        );

        await using var replacement = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            listenEndpoint: targetEndpoint,
            registerServerChannel: true,
            routingId: targetRid
        );
        var ready = await MoveUntilAsync(
            observer,
            status =>
                status.Status.Peers.Any(peer =>
                    peer.NodeRid == targetRid && peer.State == ZLinkPeerState.Ready
                )
        );

        Assert.True(ready.Status.Sequence > disconnected.Status.Sequence);
        Assert.True(ready.Status.IsReady);
        Assert.Contains(
            ready.Status.Peers,
            peer => peer.NodeRid == targetRid && peer.State == ZLinkPeerState.Ready
        );
    }

    [Fact]
    public async Task PendingPeerHelloPublishesDrainingExactlyOnce()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        await fixture.WithAdmittedPeersAsync(async node =>
        {
            var rid = RoutingId.From("pending-server");
            const string endpoint = "inproc://pending-server";
            node.ConnectPeer(endpoint, rid);
            // Without a Location Store only the node's own events wake the observer.
            await using var monitoring = fixture.CreateMonitoring(
                null,
                new ZLinkLocationStoreHealth()
            );
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await using var observer = monitoring
                .ObserveAsync(RuntimeFixture.MeshName, timeout.Token)
                .GetAsyncEnumerator(timeout.Token);
            Assert.True(await observer.MoveNextAsync());
            var initial = observer.Current.Status;
            Assert.Equal(ZLinkPeerState.Connecting, Assert.Single(initial.Peers).State);

            var hello = new ZLinkServiceWireCodec.AdmissionRecord(
                RuntimeFixture.MeshName,
                ZLinkServiceSecurityIdentity.Plaintext,
                endpoint,
                1,
                1,
                new Dictionary<string, uint>(),
                ZLinkFrameworkRuntimeState.Serving,
                0,
                (byte)ZLinkMeshNodeObjectRole.Server,
                100,
                0,
                0,
                0,
                0,
                null
            );
            async Task ReceiveAsync(ZLinkServiceWireCodec.AdmissionRecord record) =>
                await node._lane.RunAsync(() =>
                {
                    node.ProcessAdmissionCore(rid, 1, WireCommand.Hello, record, null);
                    var pending = node._peersByRid[rid];
                    Assert.False(pending.Admitted);
                    Assert.Equal(record.LifecycleGeneration, pending.LifecycleGeneration);
                });

            await ReceiveAsync(hello);
            Assert.Equal(initial, monitoring.GetStatus(RuntimeFixture.MeshName));

            // A pending peer accepts a new descriptor only from its next lifecycle.
            var draining = hello with
            {
                RuntimeState = ZLinkFrameworkRuntimeState.Draining,
                LifecycleGeneration = 2,
            };
            await ReceiveAsync(draining);
            Assert.True(await observer.MoveNextAsync());
            var changed = observer.Current.Status;
            Assert.Equal(initial.Sequence + 1, changed.Sequence);
            Assert.Equal(ZLinkPeerState.Draining, Assert.Single(changed.Peers).State);
            Assert.Equal(changed, monitoring.GetStatus(RuntimeFixture.MeshName));

            await ReceiveAsync(draining);
            await ReceiveAsync(hello with { LifecycleGeneration = 3 });
            Assert.True(await observer.MoveNextAsync());
            var resumed = observer.Current.Status;
            Assert.Equal(changed.Sequence + 1, resumed.Sequence);
            Assert.Equal(ZLinkPeerState.Connecting, Assert.Single(resumed.Peers).State);
        });
    }

    [Theory]
    [InlineData(ZLinkFrameworkRuntimeState.Relocating)]
    [InlineData(ZLinkFrameworkRuntimeState.Relocated)]
    [InlineData(ZLinkFrameworkRuntimeState.Draining)]
    public async Task DescriptorPeerReportsDraining(ZLinkFrameworkRuntimeState state)
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        var rid = RoutingId.From("aa-required-server");
        await fixture.PublishDescriptorAsync(rid, ZLinkMeshNodeObjectRole.Server, state);
        var status = await WaitForStatusAsync(
            fixture.Runtime,
            candidate => candidate.Peers.Any(peer => peer.NodeRid == rid)
        );
        var peer = Assert.Single(status.Peers);
        Assert.Equal(ZLinkPeerState.Draining, peer.State);
        Assert.Equal(ZLinkTopologyReason.Draining, peer.UnavailableReason);
        Assert.Equal(ZLinkTopologyState.Ready, status.State);
        Assert.True(status.IsReady);
        Assert.Equal(0, status.ReadyPeerCount);
    }

    [Theory]
    [InlineData(ZLinkFrameworkRuntimeState.Relocating)]
    [InlineData(ZLinkFrameworkRuntimeState.Relocated)]
    [InlineData(ZLinkFrameworkRuntimeState.Draining)]
    public async Task AdmittedPeerReportsDraining(ZLinkFrameworkRuntimeState state)
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        await fixture.WithAdmittedPeersAsync(async node =>
        {
            var rid = RoutingId.From("physical-peer");
            var channels = new Dictionary<string, uint>();
            await node._lane.RunAsync(() =>
                RuntimeFixture.AddAdmittedPeerOnLane(node, rid, 1, channels)
            );
            var initial = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
            await node._lane.RunAsync(() =>
            {
                var peer = node._peersByRid[rid];
                peer.Admission = new ZLinkServiceWireCodec.AdmissionRecord(
                    RuntimeFixture.MeshName,
                    ZLinkTransportSecurityIdentity.Plaintext,
                    string.Empty,
                    1,
                    1,
                    channels,
                    state,
                    0,
                    (byte)ZLinkMeshNodeObjectRole.Server,
                    100,
                    0,
                    0,
                    0,
                    0,
                    null
                );
                if (state == ZLinkFrameworkRuntimeState.Draining)
                    peer.State = MeshPeerState.Draining;
            });
            var status = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
            var peer = Assert.Single(status.Peers);
            Assert.Equal(ZLinkPeerState.Draining, peer.State);
            Assert.Equal(ZLinkTopologyReason.Draining, peer.UnavailableReason);
            Assert.Equal(ZLinkTopologyState.Ready, status.State);
            Assert.True(status.IsReady);
            Assert.Equal(0, status.ReadyPeerCount);
            Assert.Equal(initial.Sequence + 1, status.Sequence);
            Assert.Equal(
                status.Sequence,
                fixture.Runtime.GetStatus(RuntimeFixture.MeshName).Sequence
            );
            await node._lane.RunAsync(() =>
            {
                var replacement = node._peersByRid[rid];
                replacement.LifecycleGeneration++;
                replacement.State = MeshPeerState.Admitted;
            });
            var next = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
            Assert.Equal(ZLinkPeerState.Ready, Assert.Single(next.Peers).State);
            Assert.Equal(1, next.ReadyPeerCount);
        });
    }

    [Fact]
    public async Task AdmittedPeerReportsDrainingOnlyForMatchingDescriptorGeneration()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        var rid = RoutingId.From("aa-required-server");
        await fixture.PublishDescriptorAsync(
            rid,
            ZLinkMeshNodeObjectRole.Server,
            ZLinkFrameworkRuntimeState.Relocated
        );
        await WaitForStatusAsync(
            fixture.Runtime,
            status => status.Peers.Any(peer => peer.NodeRid == rid)
        );
        await fixture.WithAdmittedPeersAsync(async node =>
        {
            await node._lane.RunAsync(() =>
                RuntimeFixture.AddAdmittedPeerOnLane(node, rid, 1, new Dictionary<string, uint>())
            );
            var current = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
            Assert.Equal(ZLinkPeerState.Draining, Assert.Single(current.Peers).State);
            Assert.True(current.IsReady);
            Assert.Equal(0, current.ReadyPeerCount);
            await node._lane.RunAsync(() => node._peersByRid[rid].LifecycleGeneration++);
            var replacement = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
            Assert.Equal(ZLinkPeerState.Ready, Assert.Single(replacement.Peers).State);
            Assert.Equal(1, replacement.ReadyPeerCount);
        });
    }

    [Fact]
    public async Task DescriptorPeerReportsDrainingOnceToObserver()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        var query = new ControlledDescriptorQuery();
        // Successful background store reads also wake observers. Only the descriptor
        // change should be able to publish the second peer status here.
        await using var monitoring = fixture.CreateMonitoring(
            query,
            new ZLinkLocationStoreHealth()
        );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var observer = monitoring
            .ObserveAsync(RuntimeFixture.MeshName, timeout.Token)
            .GetAsyncEnumerator(timeout.Token);
        Assert.True(await observer.MoveNextAsync());
        var descriptor = Assert.Single(
            (await fixture.Store.ListMeshNodesAsync(RuntimeFixture.MeshName, new())).Items
        ) with
        {
            Rid = RoutingId.From("aa-required-server"),
            State = ZLinkFrameworkRuntimeState.Serving,
        };
        query.InitialPage.SetResult(new([descriptor], null));
        await query.NextQueryStarted.Task.WaitAsync(timeout.Token);
        Assert.True(await observer.MoveNextAsync());
        var initial = observer.Current.Status;
        Assert.Equal(ZLinkPeerState.NotConnected, Assert.Single(initial.Peers).State);
        Assert.Equal(ZLinkTopologyState.Degraded, initial.State);

        query.NextPage.SetResult(
            new([descriptor with { State = ZLinkFrameworkRuntimeState.Relocated }], null)
        );
        Assert.True(await observer.MoveNextAsync());
        var changed = observer.Current.Status;
        Assert.Equal(initial.Sequence + 1, changed.Sequence);
        Assert.Equal(ZLinkPeerState.Draining, Assert.Single(changed.Peers).State);
        Assert.True(changed.IsReady);
        Assert.Equal(changed.Sequence, monitoring.GetStatus(RuntimeFixture.MeshName).Sequence);
    }

    [Fact]
    public async Task Missing_Required_Descriptor_Peer_Degrades_Topology()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        var remoteRid = RoutingId.From("aa-required-server");

        await fixture.PublishDescriptorAsync(remoteRid, ZLinkMeshNodeObjectRole.Server);

        var status = await WaitForStatusAsync(
            fixture.Runtime,
            candidate =>
                candidate.Peers.Any(peer =>
                    peer.NodeRid == remoteRid && peer.State == ZLinkPeerState.NotConnected
                )
        );

        Assert.Equal(ZLinkTopologyState.Degraded, status.State);
        Assert.False(status.IsReady);
        Assert.True(status.Placement.IsAvailable);
    }

    [Fact]
    public async Task Zero_Placement_Weight_Disables_Placement()
    {
        await using var fixture = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            placementWeight: 0
        );

        var status = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);

        Assert.False(status.Placement.IsAvailable);
        Assert.Equal(ZLinkTopologyReason.CapacityExceeded, status.Placement.UnavailableReason);
    }

    [Fact]
    public async Task Local_RouteMesh_Server_Is_Not_A_Ready_Target()
    {
        await using var fixture = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            registerServerChannel: true
        );

        var status = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
        var channel = Assert.Single(
            status.Channels,
            candidate => candidate.ChannelName == RuntimeFixture.MeshName
        );

        Assert.False(channel.IsReady);
        Assert.Equal(0, channel.ReadyTargetCount);

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await fixture
                .RouteClient.RequestToChannel(RuntimeFixture.MeshName, new RouteProbe("local-only"))
                .Async<RouteProbe>()
        );

        //  A RouteMesh sender is not its own channel candidate, so the eligible
        //  set is empty while the registration and the mesh are in place. That
        //  ends as Unavailable
        //  (06-framework-api "no eligible select-one member").
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
    }

    [Fact]
    public async Task SendTargetClassification_UsesTheRoutingIdOfTheStartedLifecycle()
    {
        var startedRid = RoutingId.From("started-lifecycle-rid");
        var configuredRid = RoutingId.From("updated-configured-rid");
        await using var fixture = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            routingId: startedRid
        );

        var frameworkRuntime = fixture.FrameworkRuntime;
        var nodeRuntime = frameworkRuntime.GetMeshNodeRuntime(RuntimeFixture.MeshName);
        Assert.Throws<InvalidOperationException>(() =>
            nodeRuntime.Node.SetRoutingId(configuredRid)
        );
        nodeRuntime.Registration.RoutingId = configuredRid;

        Assert.Equal(startedRid, nodeRuntime.Node.RoutingId);
        Assert.Equal(
            ZLinkRouteMeshTargetClassification.ReadyEligible,
            frameworkRuntime.RequireKnownRouteMeshTarget(
                nodeRuntime,
                RuntimeFixture.MeshName,
                startedRid,
                ZLinkFrameworkRuntime.PacketRouteTarget,
                "started-lifecycle-rid"
            )
        );
        var configuredTargetError = Assert.Throws<ZLinkFrameworkException>(() =>
            frameworkRuntime.RequireKnownRouteMeshTarget(
                nodeRuntime,
                RuntimeFixture.MeshName,
                configuredRid,
                ZLinkFrameworkRuntime.PacketRouteTarget,
                "updated-configured-rid"
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.NotFound, configuredTargetError.Kind);

        await fixture.DisposeMeshNodeAsync();
        await using var restarted = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            routingId: configuredRid
        );
        var restartedRuntime = restarted.FrameworkRuntime;
        var restartedNode = restartedRuntime.GetMeshNodeRuntime(RuntimeFixture.MeshName);

        Assert.Equal(configuredRid, restartedNode.Node.RoutingId);
        Assert.Equal(
            ZLinkRouteMeshTargetClassification.ReadyEligible,
            restartedRuntime.RequireKnownRouteMeshTarget(
                restartedNode,
                RuntimeFixture.MeshName,
                configuredRid,
                ZLinkFrameworkRuntime.PacketRouteTarget,
                "updated-configured-rid"
            )
        );
        var retiredTargetError = Assert.Throws<ZLinkFrameworkException>(() =>
            restartedRuntime.RequireKnownRouteMeshTarget(
                restartedNode,
                RuntimeFixture.MeshName,
                startedRid,
                ZLinkFrameworkRuntime.PacketRouteTarget,
                "started-lifecycle-rid"
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.NotFound, retiredTargetError.Kind);
    }

    [Fact]
    public async Task Remote_RouteMesh_Server_With_Zero_Weight_Is_Unavailable()
    {
        await using var target = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            routingIdPrefix: "zz-zero-weight-target",
            listenEndpoint: "tcp://127.0.0.1:0",
            registerServerChannel: true,
            channelWeight: 0
        );
        await using var source = await RuntimeFixture.StartManualAsync(
            ZLinkMeshNodeObjectRole.Server,
            target.LocalNodeRid,
            target.ListenEndpoint,
            registerServerChannel: true
        );

        var status = await WaitForStatusAsync(
            source.Runtime,
            candidate =>
                candidate.Peers.Any(peer =>
                    peer.NodeRid == target.LocalNodeRid && peer.State == ZLinkPeerState.Ready
                )
        );
        var channel = Assert.Single(
            status.Channels,
            candidate => candidate.ChannelName == RuntimeFixture.MeshName
        );
        Assert.False(channel.IsReady);
        Assert.Equal(0, channel.ReadyTargetCount);

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await source
                .RouteClient.RequestToChannel(
                    RuntimeFixture.MeshName,
                    new RouteProbe("zero-weight")
                )
                .Async<RouteProbe>()
        );

        //  The member is still registered and connected; only its weight took
        //  it out of the eligible set, so the call ends as Unavailable and can
        //  be retried once the weight rises again
        //  (06-framework-api "no eligible select-one member").
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        Assert.Equal(ZLinkRetryAdvice.RetryAfterBackoff, error.RetryAdvice);
    }

    [Fact]
    public async Task Previously_Admitted_RouteMesh_Server_When_Disconnected_Is_Unavailable()
    {
        await using var target = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            routingIdPrefix: "zz-disconnected-target",
            listenEndpoint: "tcp://127.0.0.1:0",
            registerServerChannel: true
        );
        await using var source = await RuntimeFixture.StartManualAsync(
            ZLinkMeshNodeObjectRole.Server,
            target.LocalNodeRid,
            target.ListenEndpoint,
            registerServerChannel: true
        );

        await WaitForStatusAsync(
            source.Runtime,
            candidate =>
                candidate.Peers.Any(peer =>
                    peer.NodeRid == target.LocalNodeRid && peer.State == ZLinkPeerState.Ready
                )
        );

        await target.DisposeMeshNodeAsync();
        var disconnected = await WaitForStatusAsync(
            source.Runtime,
            candidate =>
                candidate.Peers.Any(peer =>
                    peer.NodeRid == target.LocalNodeRid && peer.State == ZLinkPeerState.Connecting
                ),
            TimeSpan.FromSeconds(25)
        );
        var channel = Assert.Single(
            disconnected.Channels,
            candidate => candidate.ChannelName == RuntimeFixture.MeshName
        );
        Assert.False(channel.IsReady);
        Assert.Equal(0, channel.ReadyTargetCount);

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await source
                .RouteClient.RequestToChannel(
                    RuntimeFixture.MeshName,
                    new RouteProbe("disconnected")
                )
                .Async<RouteProbe>()
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        Assert.Equal(ZLinkRetryAdvice.RetryAfterBackoff, error.RetryAdvice);

        var sendError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await source
                .RouteClient.SendToChannel(
                    RuntimeFixture.MeshName,
                    new RouteProbe("disconnected-send")
                )
                .Async()
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, sendError.Kind);
        Assert.Equal(ZLinkRetryAdvice.RetryAfterBackoff, sendError.RetryAdvice);
    }

    [Fact]
    public async Task Channel_Request_Reselection_Serializes_NormalJson_Body_Once()
    {
        await using var target = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            routingIdPrefix: "zz-reselection-target",
            listenEndpoint: "tcp://127.0.0.1:0",
            registerServerChannel: true
        );
        await using var source = await RuntimeFixture.StartManualAsync(
            ZLinkMeshNodeObjectRole.Server,
            target.LocalNodeRid,
            target.ListenEndpoint,
            registerServerChannel: true
        );
        await WaitForStatusAsync(
            source.Runtime,
            status =>
                status.Peers.Any(peer =>
                    peer.NodeRid == target.LocalNodeRid && peer.State == ZLinkPeerState.Ready
                )
        );
        target.SealApplicationAdmissionsForDrain();

        var request = new SerializationCountingRouteRequest("once");
        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await source
                .RouteClient.RequestToChannel(RuntimeFixture.MeshName, request)
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<RouteProbe>()
        );

        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, error.Kind);
        Assert.Equal(1, request.SerializeReads);
    }

    [Theory]
    [InlineData(0, 0, 0, true)]
    [InlineData(4, 5, 10, true)]
    [InlineData(5, 5, 10, false)]
    [InlineData(10, 1, 10, false)]
    public void Population_Capacity_Uses_Active_And_Reserved_Counts(
        int active,
        int reserved,
        int limit,
        bool expected
    )
    {
        var capacity = new ZLinkPopulationCapacity(active, reserved, limit);

        Assert.Equal(expected, ZLinkRouteMeshRuntimeService.HasRemainingCapacity(capacity));
    }

    [Theory]
    [InlineData(0, 0, true)]
    [InlineData(3, 4, true)]
    [InlineData(4, 4, false)]
    public void Placement_Uses_Activation_Concurrency(int active, int limit, bool expected)
    {
        Assert.Equal(
            expected,
            ZLinkRouteMeshRuntimeService.HasRemainingCapacity(
                new ZLinkActivationConcurrency(active, limit)
            )
        );
    }

    [Fact]
    public async Task Host_Relocation_Disables_Public_Readiness_But_Keeps_Physical_Counts()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        var serving = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);

        fixture.SetHostState(ZLinkFrameworkRuntimeState.Relocating);
        var relocating = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);

        Assert.False(relocating.IsReady);
        Assert.Equal(ZLinkTopologyState.Stopping, relocating.State);
        Assert.Equal(serving.ReadyPeerCount, relocating.ReadyPeerCount);
        Assert.Equal(
            serving.Channels.Select(static channel => channel.ReadyTargetCount),
            relocating.Channels.Select(static channel => channel.ReadyTargetCount)
        );
        Assert.False(relocating.Placement.IsAvailable);

        fixture.SetHostState(ZLinkFrameworkRuntimeState.Relocated);
        Assert.Equal(
            ZLinkTopologyState.Stopping,
            fixture.Runtime.GetStatus(RuntimeFixture.MeshName).State
        );
    }

    [Theory]
    [InlineData(ZLinkFrameworkRuntimeState.Preparing, ZLinkTopologyReason.RuntimeNotReady)]
    [InlineData(ZLinkFrameworkRuntimeState.Relocating, ZLinkTopologyReason.Draining)]
    [InlineData(ZLinkFrameworkRuntimeState.Relocated, ZLinkTopologyReason.Draining)]
    [InlineData(ZLinkFrameworkRuntimeState.Draining, ZLinkTopologyReason.Draining)]
    public async Task PlacementReasonPrioritizesHostStateOverLocationFailure(
        ZLinkFrameworkRuntimeState hostState,
        ZLinkTopologyReason expectedReason
    )
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        fixture.ReportLocationFailure();
        fixture.SetHostState(hostState);

        var status = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
        Assert.False(status.Placement.IsAvailable);
        Assert.Equal(expectedReason, status.Placement.UnavailableReason);
    }

    [Fact]
    public async Task InitialDescriptorBatchPublishesOneCompleteStatus()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Client);
        var query = new ControlledDescriptorQuery();
        await using var monitoring = fixture.CreateMonitoring(query);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var observer = monitoring
            .ObserveAsync(RuntimeFixture.MeshName, timeout.Token)
            .GetAsyncEnumerator(timeout.Token);
        Assert.True(await observer.MoveNextAsync());
        await query.FirstQueryStarted.Task.WaitAsync(timeout.Token);

        var descriptors = new[] { "remote-a", "remote-b", "remote-c" }
            .Select(name => new ZLinkMeshNodeDescriptor(
                RuntimeFixture.MeshName,
                RoutingId.From(name),
                1,
                1,
                $"inproc://{name}",
                new Dictionary<string, int>(),
                ZLinkTransportSecurityIdentity.Plaintext,
                string.Empty,
                0,
                default
            )
            {
                ObjectRole = ZLinkMeshNodeObjectRole.Client,
                State = ZLinkFrameworkRuntimeState.Serving,
            })
            .ToArray();
        query.InitialPage.SetResult(
            new ZLinkLocationPage<ZLinkMeshNodeDescriptor>(descriptors, null)
        );
        await query.NextQueryStarted.Task.WaitAsync(timeout.Token);

        Assert.True(await observer.MoveNextAsync());
        Assert.Equal(descriptors.Length, observer.Current.Status.Peers.Count);
        Assert.Equal(new ZLinkObservationLoss(0, 0), observer.Current.Loss);
    }

    [Fact]
    public async Task EquivalentHostTransitionsDoNotPublishDuplicatePublicStatus()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var observer = fixture
            .Runtime.ObserveAsync(RuntimeFixture.MeshName, timeout.Token)
            .GetAsyncEnumerator(timeout.Token);
        Assert.True(await observer.MoveNextAsync());

        fixture.SetHostState(ZLinkFrameworkRuntimeState.Relocating);
        fixture.SetHostState(ZLinkFrameworkRuntimeState.Relocated);
        fixture.SetHostState(ZLinkFrameworkRuntimeState.Serving);

        Assert.True(await observer.MoveNextAsync());
        Assert.Equal(ZLinkTopologyState.Ready, observer.Current.Status.State);
        Assert.Equal(new ZLinkObservationLoss(1, 0), observer.Current.Loss);
    }

    [Fact]
    public async Task Stop_Preserves_Terminal_Status_Without_Waiting_For_Slow_Observer()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        using var observerStop = new CancellationTokenSource();
        await using var observer = fixture
            .Runtime.ObserveAsync(RuntimeFixture.MeshName, observerStop.Token)
            .GetAsyncEnumerator(observerStop.Token);
        Assert.True(await observer.MoveNextAsync());

        for (var index = 0; index < 1100; index++)
            fixture.SetHostState(
                index % 2 == 0
                    ? ZLinkFrameworkRuntimeState.Relocating
                    : ZLinkFrameworkRuntimeState.Serving
            );

        await fixture.StopMonitoringAsync().WaitAsync(TimeSpan.FromSeconds(2));

        Assert.True(await observer.MoveNextAsync());
        Assert.Equal(ZLinkTopologyState.Stopped, observer.Current.Status.State);
        Assert.False(observer.Current.Status.IsReady);

        var pending = observer.MoveNextAsync().AsTask();
        await Task.Delay(100);
        Assert.False(pending.IsCompleted);
        observerStop.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await pending);
    }

    [Fact]
    public async Task Concurrent_Change_And_Stop_Converge_To_Preserved_Terminal()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        using var observerStop = new CancellationTokenSource();
        await using var observer = fixture
            .Runtime.ObserveAsync(RuntimeFixture.MeshName, observerStop.Token)
            .GetAsyncEnumerator(observerStop.Token);
        Assert.True(await observer.MoveNextAsync());

        fixture.SetHostState(ZLinkFrameworkRuntimeState.Relocating);
        var pending = observer.MoveNextAsync().AsTask();
        await fixture.StopMonitoringAsync().WaitAsync(TimeSpan.FromSeconds(2));

        Assert.True(await pending);
        while (observer.Current.Status.State != ZLinkTopologyState.Stopped)
            Assert.True(await observer.MoveNextAsync());
        Assert.Equal(ZLinkTopologyState.Stopped, observer.Current.Status.State);
        Assert.False(observer.Current.Status.IsReady);
        var pendingAfterTerminal = observer.MoveNextAsync().AsTask();
        await Task.Delay(100);
        Assert.False(pendingAfterTerminal.IsCompleted);
        observerStop.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await pendingAfterTerminal
        );
    }

    [Theory]
    [InlineData(ZLinkFrameworkRuntimeState.Serving)]
    [InlineData(ZLinkFrameworkRuntimeState.Relocated)]
    public async Task Missing_ObjectClient_Descriptor_Is_NotRequired_And_Remains_Ready(
        ZLinkFrameworkRuntimeState state
    )
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Client);
        var remoteRid = RoutingId.From("aa-client");

        await fixture.PublishDescriptorAsync(remoteRid, ZLinkMeshNodeObjectRole.Client, state);

        var status = await WaitForStatusAsync(
            fixture.Runtime,
            candidate =>
                candidate.Peers.Any(peer =>
                    peer.NodeRid == remoteRid && peer.State == ZLinkPeerState.NotRequired
                )
        );

        Assert.Equal(ZLinkTopologyState.Ready, status.State);
        Assert.True(status.IsReady);
        Assert.Equal(0, status.ReadyPeerCount);
    }

    [Fact]
    public async Task Automatic_ObjectClient_Target_Is_NotFound_Without_New_Connection_Intent()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Client);
        var remoteRid = RoutingId.From("aa-client-target");

        await fixture.PublishDescriptorAsync(remoteRid, ZLinkMeshNodeObjectRole.Client);
        await WaitForStatusAsync(
            fixture.Runtime,
            candidate =>
                candidate.Peers.Any(peer =>
                    peer.NodeRid == remoteRid && peer.State == ZLinkPeerState.NotRequired
                )
        );
        var peerCount = fixture.Runtime.GetStatus(RuntimeFixture.MeshName).Peers.Count;

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await fixture
                .RouteClient.RequestToNode(
                    RuntimeFixture.MeshName,
                    remoteRid,
                    new RouteProbe("automatic")
                )
                .Async<RouteProbe>()
        );
        var sendError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await fixture
                .RouteClient.SendToNode(
                    RuntimeFixture.MeshName,
                    remoteRid,
                    new RouteProbe("automatic-send")
                )
                .Async()
        );

        Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
        Assert.Equal(ZLinkFrameworkErrorKind.NotFound, sendError.Kind);
        await Task.Delay(100);
        var status = fixture.Runtime.GetStatus(RuntimeFixture.MeshName);
        Assert.Equal(peerCount, status.Peers.Count);
        Assert.Single(
            status.Peers,
            peer => peer.NodeRid == remoteRid && peer.State == ZLinkPeerState.NotRequired
        );
    }

    [Fact]
    public async Task Required_Server_To_Client_Peer_Is_NotConnected_But_Not_A_Node_Target()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        var remoteRid = RoutingId.From("aa-required-client");

        await fixture.PublishDescriptorAsync(remoteRid, ZLinkMeshNodeObjectRole.Client);
        var status = await WaitForStatusAsync(
            fixture.Runtime,
            candidate =>
                candidate.Peers.Any(peer =>
                    peer.NodeRid == remoteRid && peer.State == ZLinkPeerState.NotConnected
                )
        );

        Assert.Equal(ZLinkTopologyState.Degraded, status.State);
        Assert.DoesNotContain(
            status.Peers,
            peer => peer.NodeRid == remoteRid && peer.State == ZLinkPeerState.NotRequired
        );

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await fixture
                .RouteClient.RequestToNode(
                    RuntimeFixture.MeshName,
                    remoteRid,
                    new RouteProbe("required-client")
                )
                .Async<RouteProbe>()
        );

        Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
    }

    [Fact]
    public async Task Connecting_Expected_Peer_Has_One_Public_Identity()
    {
        await using var fixture = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            routingIdPrefix: "aa-runtime",
            pollingInterval: TimeSpan.FromMilliseconds(20)
        );
        var remoteRid = RoutingId.From("zz-required-server");

        await fixture.PublishDescriptorAsync(remoteRid, ZLinkMeshNodeObjectRole.Server);

        var status = await WaitForStatusAsync(
            fixture.Runtime,
            candidate =>
                candidate.Peers.Any(peer =>
                    peer.NodeRid == remoteRid && peer.State == ZLinkPeerState.Connecting
                )
        );

        Assert.Single(status.Peers, peer => peer.NodeRid == remoteRid);
        Assert.DoesNotContain(status.Peers, peer => peer.NodeRid.IsEmpty);
        Assert.Equal(ZLinkTopologyState.Degraded, status.State);
    }

    [Fact]
    public async Task Manual_ObjectClient_Target_Is_NotFound_Without_Retrying_The_Pair()
    {
        await using var target = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Client,
            listenEndpoint: "tcp://127.0.0.1:0"
        );
        await using var source = await RuntimeFixture.StartManualAsync(
            ZLinkMeshNodeObjectRole.Client,
            target.LocalNodeRid,
            target.ListenEndpoint
        );

        await WaitForStatusAsync(
            source.Runtime,
            candidate =>
                candidate.Peers.Any(peer =>
                    peer.NodeRid == target.LocalNodeRid && peer.State == ZLinkPeerState.NotRequired
                )
        );
        var peerCount = source.Runtime.GetStatus(RuntimeFixture.MeshName).Peers.Count;

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await source
                .RouteClient.RequestToNode(
                    RuntimeFixture.MeshName,
                    target.LocalNodeRid,
                    new RouteProbe("manual")
                )
                .Async<RouteProbe>()
        );

        Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
        await Task.Delay(1100);
        var status = source.Runtime.GetStatus(RuntimeFixture.MeshName);
        Assert.Equal(peerCount, status.Peers.Count);
        Assert.Single(
            status.Peers,
            peer => peer.NodeRid == target.LocalNodeRid && peer.State == ZLinkPeerState.NotRequired
        );
    }

    [Fact]
    public async Task Descriptor_Add_And_Remove_Wake_ObserveAsync()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Client);
        var remoteRid = RoutingId.From("aa-observed-client");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await using var observer = fixture
            .Runtime.ObserveAsync(RuntimeFixture.MeshName, timeout.Token)
            .GetAsyncEnumerator(timeout.Token);

        Assert.True(await observer.MoveNextAsync());
        await fixture.PublishDescriptorAsync(remoteRid, ZLinkMeshNodeObjectRole.Client);
        var added = await MoveUntilAsync(
            observer,
            status => status.Status.Peers.Any(peer => peer.NodeRid == remoteRid)
        );
        Assert.Contains(
            added.Status.Peers,
            peer => peer.NodeRid == remoteRid && peer.State == ZLinkPeerState.NotRequired
        );

        await fixture.RemoveDescriptorAsync(remoteRid);
        var removed = await MoveUntilAsync(
            observer,
            status => status.Status.Peers.All(peer => peer.NodeRid != remoteRid)
        );
        Assert.DoesNotContain(removed.Status.Peers, peer => peer.NodeRid == remoteRid);
    }

    [Fact]
    public async Task Location_Health_Degrades_And_Recovers_Status_Stream()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await using var observer = fixture
            .Runtime.ObserveAsync(RuntimeFixture.MeshName, timeout.Token)
            .GetAsyncEnumerator(timeout.Token);

        Assert.True(await observer.MoveNextAsync());
        fixture.ReportLocationFailure();
        var degraded = await MoveUntilAsync(
            observer,
            status => status.Status.State == ZLinkTopologyState.Degraded
        );
        Assert.False(degraded.Status.IsReady);
        Assert.False(degraded.Status.Placement.IsAvailable);
        Assert.Equal(
            ZLinkTopologyReason.LocationUnavailable,
            degraded.Status.Placement.UnavailableReason
        );

        fixture.ReportLocationSuccess();
        var recovered = await MoveUntilAsync(
            observer,
            status => status.Status.State == ZLinkTopologyState.Ready
        );
        Assert.True(recovered.Status.IsReady);
        Assert.True(recovered.Status.Placement.IsAvailable);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(100)]
    public async Task LocalPlacementIgnoresStaleStoreResult(int placementWeight)
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        var stalePage = await fixture.Store.ListMeshNodesAsync(RuntimeFixture.MeshName, default);
        Assert.Equal(100, Assert.Single(stalePage.Items).PlacementWeight);
        var query = new ControlledDescriptorQuery();
        await using var monitoring = fixture.CreateMonitoring(query);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var existing = monitoring
            .ObserveAsync(RuntimeFixture.MeshName, timeout.Token)
            .GetAsyncEnumerator(timeout.Token);
        Assert.True(await existing.MoveNextAsync());
        AssertPlacement(existing.Current.Status, 100);
        await query.FirstQueryStarted.Task.WaitAsync(timeout.Token);

        fixture.RuntimeOptions.Mesh(RuntimeFixture.MeshName).PlacementWeight = placementWeight;
        var changed = monitoring.GetStatus(RuntimeFixture.MeshName);
        AssertPlacement(changed, placementWeight);
        if (placementWeight == 0)
        {
            Assert.True(await existing.MoveNextAsync());
            AssertPlacement(existing.Current.Status, placementWeight);
        }

        // The first read captured weight 100 before the local mutation. The
        // next read starts only after monitoring has consumed that stale page.
        query.InitialPage.SetResult(stalePage);
        await query.NextQueryStarted.Task.WaitAsync(timeout.Token);
        var afterRead = monitoring.GetStatus(RuntimeFixture.MeshName);
        AssertPlacement(afterRead, placementWeight);
        Assert.Equal(changed.Sequence, afterRead.Sequence);

        await using var added = monitoring
            .ObserveAsync(RuntimeFixture.MeshName, timeout.Token)
            .GetAsyncEnumerator(timeout.Token);
        Assert.True(await added.MoveNextAsync());
        AssertPlacement(added.Current.Status, placementWeight);
        Assert.Equal(new ZLinkObservationLoss(0, 0), added.Current.Loss);

        fixture.ReportLocationFailure();
        await MoveUntilAsync(
            existing,
            status =>
                status.Status.Placement.UnavailableReason == ZLinkTopologyReason.LocationUnavailable
        );
        fixture.ReportLocationSuccess();
        var recovered = await MoveUntilAsync(
            existing,
            status => status.Status.State == ZLinkTopologyState.Ready
        );
        AssertPlacement(recovered.Status, placementWeight);
        AssertPlacement(monitoring.GetStatus(RuntimeFixture.MeshName), placementWeight);

        static void AssertPlacement(ZLinkRouteMeshStatus status, int weight)
        {
            Assert.Equal(weight > 0, status.Placement.IsAvailable);
            Assert.Equal(
                weight > 0 ? (ZLinkTopologyReason?)null : ZLinkTopologyReason.CapacityExceeded,
                status.Placement.UnavailableReason
            );
        }
    }

    [Fact]
    public async Task ObserverStartsWithPlacementWeightChangedBeforeSubscription()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using (
            var convergence = fixture
                .Runtime.ObserveAsync(RuntimeFixture.MeshName, timeout.Token)
                .GetAsyncEnumerator(timeout.Token)
        )
        {
            Assert.True(await convergence.MoveNextAsync());
            fixture.RuntimeOptions.Mesh(RuntimeFixture.MeshName).PlacementWeight = 0;
            await MoveUntilAsync(convergence, status => !status.Status.Placement.IsAvailable);
        }
        await using var observer = fixture
            .Runtime.ObserveAsync(RuntimeFixture.MeshName, timeout.Token)
            .GetAsyncEnumerator(timeout.Token);
        Assert.True(await observer.MoveNextAsync());
        Assert.False(observer.Current.Status.Placement.IsAvailable);
        Assert.Equal(
            ZLinkTopologyReason.CapacityExceeded,
            observer.Current.Status.Placement.UnavailableReason
        );
        Assert.Equal(new ZLinkObservationLoss(0, 0), observer.Current.Loss);
    }

    [Fact]
    public async Task Placement_Weight_Change_And_Recovery_Wake_Status_Stream()
    {
        await using var fixture = await RuntimeFixture.StartAsync(ZLinkMeshNodeObjectRole.Server);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await using var observer = fixture
            .Runtime.ObserveAsync(RuntimeFixture.MeshName, timeout.Token)
            .GetAsyncEnumerator(timeout.Token);

        Assert.True(await observer.MoveNextAsync());
        fixture.RuntimeOptions.Mesh(RuntimeFixture.MeshName).PlacementWeight = 0;
        var unavailable = await MoveUntilAsync(
            observer,
            status => !status.Status.Placement.IsAvailable
        );
        Assert.Equal(
            ZLinkTopologyReason.CapacityExceeded,
            unavailable.Status.Placement.UnavailableReason
        );

        fixture.RuntimeOptions.Mesh(RuntimeFixture.MeshName).PlacementWeight = 100;
        var recovered = await MoveUntilAsync(
            observer,
            status => status.Status.Placement.IsAvailable
        );
        Assert.True(recovered.Status.Placement.IsAvailable);
    }

    [Fact]
    public async Task Runtime_Placement_Weight_Change_Publishes_Without_A_Poll_Tick()
    {
        // Peers place new objects from the published descriptor, so a runtime
        // placement weight change must reach the Location Store when it is
        // made, not on the next polling tick. Polling is 30 s here: only the
        // mutation waking the publishing loop can satisfy the wait below.
        await using var fixture = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            pollingInterval: TimeSpan.FromSeconds(30)
        );
        Assert.Equal(100, await fixture.ReadPublishedPlacementWeightAsync());

        fixture.RuntimeOptions.Mesh(RuntimeFixture.MeshName).PlacementWeight = 0;

        Assert.True(
            await fixture.WaitForPublishedPlacementWeightAsync(0, TimeSpan.FromSeconds(5)),
            "The placement weight change did not reach the Location Store "
                + "before the next polling tick."
        );
    }

    [Fact]
    public async Task Unmutated_Placement_Weight_Is_Never_Reported_As_Published()
    {
        // Negative control for the test above: with no mutation the same wait
        // must report failure, so a pass there can only come from the
        // published descriptor actually changing.
        await using var fixture = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            pollingInterval: TimeSpan.FromSeconds(30)
        );

        Assert.False(
            await fixture.WaitForPublishedPlacementWeightAsync(0, TimeSpan.FromSeconds(1))
        );
        Assert.Equal(100, await fixture.ReadPublishedPlacementWeightAsync());
    }

    private static async Task<ZLinkRouteMeshStatus> WaitForStatusAsync(
        IZLinkRouteMeshRuntime runtime,
        Func<ZLinkRouteMeshStatus, bool> predicate,
        TimeSpan? timeout = null
    )
    {
        var deadlineTimeout = timeout ?? TimeSpan.FromSeconds(30);
        var deadlineStarted = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(deadlineStarted) < deadlineTimeout)
        {
            var status = runtime.GetStatus(RuntimeFixture.MeshName);
            if (predicate(status))
                return status;
            await Task.Delay(10);
        }
        var current = runtime.GetStatus(RuntimeFixture.MeshName);
        throw new TimeoutException(
            "RouteMesh status did not reach the expected state. "
                + string.Join(", ", current.Peers.Select(peer => $"{peer.NodeRid}:{peer.State}"))
        );
    }

    private static async Task<ZLinkObservedStatus<ZLinkRouteMeshStatus>> MoveUntilAsync(
        IAsyncEnumerator<ZLinkObservedStatus<ZLinkRouteMeshStatus>> observer,
        Func<ZLinkObservedStatus<ZLinkRouteMeshStatus>, bool> predicate
    )
    {
        while (await observer.MoveNextAsync())
        {
            if (predicate(observer.Current))
                return observer.Current;
        }
        throw new InvalidOperationException(
            "RouteMesh observation completed before the expected status."
        );
    }

    [Fact]
    public async Task LocationPollingInterval()
    {
        var clock = new ControllableTimeProvider();
        var interval = TimeSpan.FromMilliseconds(700);
        await using var fixture = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            pollingInterval: interval,
            clock: clock
        );
        var query = new ControlledDescriptorQuery();
        await using var monitoring = fixture.CreateMonitoring(query);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var armed = clock.WaitForNextTimerAsync(interval);
        _ = monitoring.GetStatus(RuntimeFixture.MeshName);
        await query.FirstQueryStarted.Task.WaitAsync(timeout.Token);
        Assert.True(armed.IsCompleted);
        query.InitialPage.SetResult(new([], null));
        clock.Advance(interval - TimeSpan.FromMilliseconds(1));
        _ = monitoring.GetStatus(RuntimeFixture.MeshName);
        Assert.False(query.NextQueryStarted.Task.IsCompleted);
        clock.Advance(TimeSpan.FromMilliseconds(1));
        await query.NextQueryStarted.Task.WaitAsync(timeout.Token);
    }

    [Fact]
    public async Task ExpiredPeerIsRemovedOnFirstSuccessfulDescriptorRefresh()
    {
        var clock = new ControllableTimeProvider();
        await using var fixture = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Client,
            pollingInterval: TimeSpan.FromSeconds(30),
            clock: clock
        );
        var local = Assert.Single(
            (await fixture.Store.ListMeshNodesAsync(RuntimeFixture.MeshName, default)).Items
        );
        var storeClock = new ManualTimeProvider();
        var leases = new ZLinkInMemoryLocationStore(storeClock);
        var ttl = TimeSpan.FromSeconds(2);
        var owner = Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
            await leases.ClaimOwnerLeaseAsync("remote", ttl)
        );
        var peer = local with
        {
            Rid = RoutingId.From("remote"),
            OwnerId = owner.Token.OwnerId,
            LeaseGeneration = owner.Token.LeaseGeneration,
        };
        var store = new MonitoringStore([peer]);
        var options = new ZLinkLocationOptions { PollingInterval = ttl };
        var tracker = new ZLinkOwnerLeaseTracker(leases, options, clock);
        var resolvers = new ZLinkStoreLocationResolvers(store, tracker, options: options);
        var runtime = new ZLinkLocationRuntime(options, leases, clock);
        await using var runtimeDispose = clock.DisposeWithRealTimeAdvance(runtime);
        var query = new ZLinkLocationRuntimeQueryService(
            options,
            store,
            [RuntimeFixture.MeshName],
            tracker,
            runtime
        );
        var status = new ZLinkLocationRuntimeQueryService.MeshStatusQuery(
            query,
            fixture.AutoConnect,
            resolvers
        );
        await using var monitoring = fixture.CreateMonitoring(
            status,
            new ZLinkLocationStoreHealth()
        );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var observer = monitoring
            .ObserveAsync(RuntimeFixture.MeshName, timeout.Token)
            .GetAsyncEnumerator(timeout.Token);
        await resolvers.ListLiveMeshNodesAsync(RuntimeFixture.MeshName);
        await MoveUntilAsync(observer, item => item.Status.Peers.Any(p => p.NodeRid == peer.Rid));

        storeClock.Advance(ttl);
        clock.Advance(ttl);
        await resolvers.ListLiveMeshNodesAsync(RuntimeFixture.MeshName);
        Assert.Equal(2, store.Reads);
        var refreshed = await status.ListMeshNodeDescriptorsAsync(RuntimeFixture.MeshName);
        Assert.Empty(refreshed.Items);
        await MoveUntilAsync(observer, item => item.Status.Peers.All(p => p.NodeRid != peer.Rid));
    }

    [Fact]
    public async Task LocationPollingIntervalSharedObservation()
    {
        var clock = new ControllableTimeProvider();
        await using var fixture = await RuntimeFixture.StartAsync(
            ZLinkMeshNodeObjectRole.Server,
            pollingInterval: TimeSpan.FromSeconds(30),
            clock: clock
        );
        var local = Assert.Single(
            (await fixture.Store.ListMeshNodesAsync(RuntimeFixture.MeshName, default)).Items
        );
        var stale = local with
        {
            Rid = RoutingId.From("stale"),
            LeaseGeneration = local.LeaseGeneration + 1,
        };
        var peer = local with { Rid = RoutingId.From("peer") };
        var store = new MonitoringStore([stale, peer, local]);
        var options = new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(700) };
        var tracker = new ZLinkOwnerLeaseTracker(fixture.Store, options);
        var resolvers = new ZLinkStoreLocationResolvers(store, tracker, options: options);
        var query = new ZLinkLocationRuntimeQueryService(
            options,
            store,
            [RuntimeFixture.MeshName],
            tracker,
            new ZLinkLocationRuntime(options, fixture.Store)
        );
        var status = new ZLinkLocationRuntimeQueryService.MeshStatusQuery(
            query,
            fixture.AutoConnect,
            resolvers
        );
        var initial = await status.ListMeshNodeDescriptorsAsync(RuntimeFixture.MeshName);
        Assert.Empty(initial.Items);
        Assert.Equal(0, store.Reads);
        var forwarded = new ForwardingDescriptorQuery(status);
        await using var monitoring = fixture.CreateMonitoring(
            forwarded,
            new ZLinkLocationStoreHealth()
        );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var observer = monitoring
            .ObserveAsync(RuntimeFixture.MeshName, timeout.Token)
            .GetAsyncEnumerator(timeout.Token);
        Assert.True(await observer.MoveNextAsync());
        await forwarded.FirstRead.Task.WaitAsync(timeout.Token);
        Assert.Empty(observer.Current.Status.Peers);
        clock.Advance(TimeSpan.FromMilliseconds(100));
        await resolvers.ListLiveMeshNodesAsync(RuntimeFixture.MeshName);
        await MoveUntilAsync(observer, item => item.Status.Peers.Any(p => p.NodeRid == peer.Rid));
        Assert.Equal(1, store.Reads);

        clock.Advance(options.PollingInterval);
        var next = local with { Rid = RoutingId.From("next") };
        store.Rows = [stale, next, local];
        await resolvers.ListLiveMeshNodesAsync(RuntimeFixture.MeshName);
        await MoveUntilAsync(observer, item => item.Status.Peers.Any(p => p.NodeRid == next.Rid));
        Assert.Equal(2, store.Reads);

        clock.Advance(options.PollingInterval);
        store.Rows = [stale, peer, local];
        await resolvers.ListLiveMeshNodesAsync(RuntimeFixture.MeshName);
        var observed = await status.ListMeshNodeDescriptorsAsync(RuntimeFixture.MeshName);
        Assert.Equal(new[] { peer, local }, observed.Items);
        Assert.Equal(3, store.Reads);
        var standalone = await status.ListMeshNodeDescriptorsAsync("standalone");
        Assert.Equal(new[] { peer, local }, standalone.Items);
        Assert.Equal(4, store.Reads);
    }

    private sealed class ForwardingDescriptorQuery(IZLinkLocationDescriptorQuery inner)
        : IZLinkLocationDescriptorQuery
    {
        internal TaskCompletionSource FirstRead { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask<Task?> ObservationChangedAsync(
            string meshName,
            CancellationToken cancellationToken
        ) => inner.ObservationChangedAsync(meshName, cancellationToken);

        public async ValueTask<
            ZLinkLocationPage<ZLinkMeshNodeDescriptor>
        > ListMeshNodeDescriptorsAsync(
            string meshName,
            ZLinkPageRequest page = default,
            CancellationToken cancellationToken = default
        )
        {
            var result = await inner
                .ListMeshNodeDescriptorsAsync(meshName, page, cancellationToken)
                .ConfigureAwait(false);
            FirstRead.TrySetResult();
            return result;
        }
    }

    private sealed class MonitoringStore(ZLinkMeshNodeDescriptor[] rows)
        : ZLinkLocationStoreTestDouble
    {
        internal int Reads { get; private set; }
        internal ZLinkMeshNodeDescriptor[] Rows { get; set; } = rows;

        public override ValueTask<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> ListMeshNodesAsync(
            string meshName,
            ZLinkPageRequest page,
            CancellationToken cancellationToken = default
        )
        {
            Reads++;
            return ValueTask.FromResult(new ZLinkLocationPage<ZLinkMeshNodeDescriptor>(Rows, null));
        }
    }

    private sealed class ControlledDescriptorQuery : IZLinkLocationDescriptorQuery
    {
        internal TaskCompletionSource FirstQueryStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource NextQueryStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource<
            ZLinkLocationPage<ZLinkMeshNodeDescriptor>
        > InitialPage { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource<
            ZLinkLocationPage<ZLinkMeshNodeDescriptor>
        > NextPage { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask<
            ZLinkLocationPage<ZLinkMeshNodeDescriptor>
        > ListMeshNodeDescriptorsAsync(
            string meshName,
            ZLinkPageRequest page = default,
            CancellationToken cancellationToken = default
        )
        {
            if (FirstQueryStarted.TrySetResult())
                return await InitialPage.Task.WaitAsync(cancellationToken);
            if (NextQueryStarted.TrySetResult())
                return await NextPage.Task.WaitAsync(cancellationToken);
            await new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            ).Task.WaitAsync(cancellationToken);
            throw new InvalidOperationException(
                "The descriptor query must be cancelled on shutdown."
            );
        }
    }

    private sealed class RuntimeFixture : IAsyncDisposable
    {
        internal const string MeshName = "orders";

        private readonly ServiceProvider _provider;
        private readonly IHostedService _hosted;
        private readonly ZLinkLocationRuntime _locations;
        private readonly ZLinkLocationStoreHealth _locationHealth;
        private readonly ZLinkFrameworkHostLifecycleState _hostLifecycle;
        private readonly ZLinkRouteMeshRuntimeService _monitoring;
        private readonly TimeProvider? _clock;
        private bool _stopped;

        private RuntimeFixture(
            ServiceProvider provider,
            IHostedService hosted,
            ZLinkLocationRuntime locations,
            ZLinkLocationStoreHealth locationHealth,
            ZLinkFrameworkHostLifecycleState hostLifecycle,
            ZLinkRouteMeshRuntimeService monitoring,
            IZLinkRouteMeshRuntime runtime,
            IZLinkRouteMeshRuntimeOptions runtimeOptions,
            IZLinkRouteClient routeClient,
            RoutingId localNodeRid,
            string listenEndpoint,
            TimeProvider? clock
        )
        {
            _provider = provider;
            _hosted = hosted;
            _locations = locations;
            _locationHealth = locationHealth;
            _hostLifecycle = hostLifecycle;
            _monitoring = monitoring;
            _clock = clock;
            Runtime = runtime;
            RuntimeOptions = runtimeOptions;
            RouteClient = routeClient;
            LocalNodeRid = localNodeRid;
            ListenEndpoint = listenEndpoint;
        }

        internal IZLinkLocationRepository Store => _locations.Store;

        internal ValueTask StopLocationRuntimeAsync() => _locations.StopAsync();

        internal ZLinkLocationAutoConnectHost AutoConnect =>
            _provider.GetRequiredService<ZLinkLocationAutoConnectHost>();

        internal ZLinkManagedMeshNode NativeNode =>
            (
                (ZLinkBackendSpotNodeWrapper)FrameworkRuntime.GetMeshNodeRuntime(MeshName).Node
            ).NativeNode;

        internal IZLinkRouteMeshRuntime Runtime { get; }

        internal ZLinkFrameworkRuntime FrameworkRuntime =>
            _provider.GetRequiredService<ZLinkFrameworkRuntime>();

        internal IZLinkRouteMeshRuntimeOptions RuntimeOptions { get; }

        internal IZLinkRouteClient RouteClient { get; }

        internal RoutingId LocalNodeRid { get; }

        internal string ListenEndpoint { get; }

        internal ZLinkRouteMeshRuntimeService CreateMonitoring(
            IZLinkLocationDescriptorQuery? query,
            ZLinkLocationStoreHealth? health = null
        ) =>
            new(
                _provider.GetRequiredService<ZLinkFrameworkRuntime>(),
                _hostLifecycle,
                health ?? _locationHealth,
                query
            );

        internal static async Task<RuntimeFixture> StartAsync(
            ZLinkMeshNodeObjectRole objectRole,
            string routingIdPrefix = "zz-runtime",
            string? listenEndpoint = null,
            int placementWeight = 100,
            bool registerServerChannel = false,
            int channelWeight = 100,
            RoutingId? routingId = null,
            TimeSpan? pollingInterval = null,
            TimeProvider? clock = null,
            Action<IZLinkMeshObjectServerBuilder>? configureObjects = null,
            IZLinkLocationStore? locationStore = null,
            Action<IServiceCollection>? configureServices = null,
            Action<IZLinkMeshChannelServerBuilder>? configureServerChannel = null
        )
        {
            listenEndpoint ??= $"inproc://route-runtime-{Guid.NewGuid():N}";
            var services = new ServiceCollection();
            configureServices?.Invoke(services);
            services.AddZLinkFramework(options =>
            {
                if (clock is not null)
                    options.UseTestTimeProvider(clock);
                if (locationStore is null)
                    options.UseTestLocationStore();
                else
                    options.AddLocationStore(locationStore);
                if (pollingInterval is { } interval)
                    options.ConfigureLocations().PollingInterval = interval;
                var node = options
                    .AddRouteMesh(MeshName)
                    .Listen(listenEndpoint)
                    .SetPlacementWeight(placementWeight);
                if (routingId is { } exactRoutingId)
                    node.SetRoutingId(exactRoutingId);
                else
                    node.SetRoutingIdPrefix(routingIdPrefix);
                if (registerServerChannel)
                {
                    var channel = node.Channel(MeshName).Server().SetWeight(channelWeight);
                    configureServerChannel?.Invoke(channel);
                }
                if (objectRole == ZLinkMeshNodeObjectRole.Client)
                    node.Objects().Client();
                else
                {
                    var server = node.Objects().Server();
                    configureObjects?.Invoke(server);
                }
            });
            return await StartProviderAsync(services, listenEndpoint, routingId is not null);
        }

        internal static async Task<RuntimeFixture> StartManualAsync(
            ZLinkMeshNodeObjectRole objectRole,
            RoutingId peerRid,
            string peerEndpoint,
            bool registerServerChannel = false,
            int channelWeight = 100,
            IZLinkLocationStore? locationStore = null
        )
        {
            const string listenEndpoint = "tcp://127.0.0.1:0";
            var services = new ServiceCollection();
            services.AddZLinkFramework(options =>
            {
                if (locationStore is null)
                    options.UseTestLocationStore();
                else
                    options.AddLocationStore(locationStore);
                var node = options.AddRouteMesh(MeshName).Listen(listenEndpoint);
                if (registerServerChannel)
                    node.Channel(MeshName).Server().SetWeight(channelWeight);
                if (objectRole == ZLinkMeshNodeObjectRole.Client)
                    node.Objects().Client();
                else
                    node.Objects().Server();
                node.PeerConnections.Connect(peerRid, peerEndpoint);
            });
            return await StartProviderAsync(services, listenEndpoint);
        }

        private static async Task<RuntimeFixture> StartProviderAsync(
            ServiceCollection services,
            string listenEndpoint,
            bool releaseFixedRidWait = false
        )
        {
            var provider = services.BuildServiceProvider();
            var clock = provider.GetRequiredService<ZLinkFrameworkRegistration>().TimeProvider;
            var hosted = provider
                .GetServices<IHostedService>()
                .Single(static service => service is ZLinkFrameworkHostedService);
            try
            {
                await hosted.StartAsync(CancellationToken.None);
                var frameworkRuntime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
                if (releaseFixedRidWait)
                {
                    Assert.True(
                        await provider
                            .GetRequiredService<ZLinkLocationRuntime>()
                            .RenewOwnerLeaseOnceAsync()
                    );
                    await WaitUntilServingAsync(provider);
                }
                return new RuntimeFixture(
                    provider,
                    hosted,
                    provider.GetRequiredService<ZLinkLocationRuntime>(),
                    provider.GetRequiredService<ZLinkLocationStoreHealth>(),
                    provider.GetRequiredService<ZLinkFrameworkHostLifecycleState>(),
                    provider.GetRequiredService<ZLinkRouteMeshRuntimeService>(),
                    provider.GetRequiredService<IZLinkRouteMeshRuntime>(),
                    provider.GetRequiredService<IZLinkRouteMeshRuntimeOptions>(),
                    provider.GetRequiredService<IZLinkRouteClient>(),
                    frameworkRuntime.GetMeshNodeRuntime(MeshName).Node.RoutingId,
                    Assert.IsType<string>(
                        frameworkRuntime
                            .GetMeshNodeRuntime(MeshName)
                            .Node.MeshStatus()
                            .LocalEndpoint
                    ),
                    clock
                );
            }
            catch
            {
                await ControllableTimeProvider
                    .RunWithRealTimeAdvanceIfControllableAsync(
                        clock,
                        () => provider.DisposeAsync().AsTask()
                    )
                    .ConfigureAwait(false);
                throw;
            }
        }

        private static async Task WaitUntilServingAsync(IServiceProvider provider)
        {
            using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await foreach (
                var observed in provider
                    .GetRequiredService<ZLinkFrameworkMaintenanceRuntime>()
                    .ObserveAsync(cancellation.Token)
            )
                if (observed.Status.State == ZLinkFrameworkRuntimeState.Serving)
                    return;
            throw new InvalidOperationException("Fixed RID test host stopped before Serving.");
        }

        internal async Task PublishDescriptorAsync(
            RoutingId rid,
            ZLinkMeshNodeObjectRole objectRole,
            ZLinkFrameworkRuntimeState state = ZLinkFrameworkRuntimeState.Serving
        )
        {
            var result = await _locations.WriteDescriptorAsync(
                new ZLinkMeshNodeDescriptor(
                    MeshName,
                    rid,
                    LifecycleGeneration: 1,
                    DescriptorRevision: 1,
                    $"inproc://missing-{Guid.NewGuid():N}",
                    new Dictionary<string, int>(StringComparer.Ordinal),
                    SecurityIdentity: ZLinkTransportSecurityIdentity.Plaintext,
                    OwnerId: string.Empty,
                    LeaseGeneration: 0,
                    UpdatedAt: default
                )
                {
                    ObjectRole = objectRole,
                    State = state,
                    EntrySpotId =
                        objectRole == ZLinkMeshNodeObjectRole.Server
                            ? $"{rid.ToHex()}-entry"
                            : null,
                },
                ZLinkLocationWriteIntent.NewClaim
            );
            Assert.Equal(ZLinkLocationWriteStatus.Stored, result.Status);
        }

        internal async Task RemoveDescriptorAsync(RoutingId rid)
        {
            var result = await _locations.RemoveDescriptorAsync(
                new ZLinkMeshNodeDescriptorKey(MeshName, rid)
            );
            Assert.Equal(ZLinkLocationWriteStatus.Stored, result.Status);
        }

        /// <summary>
        /// Placement weight of the local descriptor as a peer reading the
        /// Location Store sees it.
        /// </summary>
        internal async Task<int> ReadPublishedPlacementWeightAsync()
        {
            var page = await _locations.Store.ListMeshNodesAsync(MeshName, default);
            return page.Items.Single(row => row.Rid.Equals(LocalNodeRid)).PlacementWeight;
        }

        internal async Task<bool> WaitForPublishedPlacementWeightAsync(
            int weight,
            TimeSpan deadline
        )
        {
            var started = Stopwatch.GetTimestamp();
            do
            {
                if (await ReadPublishedPlacementWeightAsync() == weight)
                    return true;
                await Task.Delay(10);
            } while (Stopwatch.GetElapsedTime(started) < deadline);
            return await ReadPublishedPlacementWeightAsync() == weight;
        }

        internal void ReportLocationFailure() =>
            _locationHealth.ReportFailure(
                "route-mesh-runtime-test",
                new InvalidOperationException("location unavailable")
            );

        internal void ReportLocationSuccess() =>
            _locationHealth.ReportSuccess("route-mesh-runtime-test");

        internal void SetHostState(ZLinkFrameworkRuntimeState state) =>
            _hostLifecycle.TransitionTo(state);

        internal Task StopMonitoringAsync() => _monitoring.StopAsync();

        internal async Task StopAsync()
        {
            if (_stopped)
                return;
            _stopped = true;
            await _hosted.StopAsync(CancellationToken.None);
        }

        internal async Task DisposeMeshNodeAsync()
        {
            await _provider
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .GetMeshNodeRuntime(MeshName)
                .DisposeAsync();
        }

        internal async Task WithAdmittedPeersAsync(Func<ZLinkManagedMeshNode, Task> test)
        {
            var node = (
                (ZLinkBackendSpotNodeWrapper)FrameworkRuntime.GetMeshNodeRuntime(MeshName).Node
            ).NativeNode;
            try
            {
                await test(node);
            }
            finally
            {
                await node._lane.RunAsync(() => node._peersByRid.Clear());
            }
        }

        internal static void AddAdmittedPeerOnLane(
            ZLinkManagedMeshNode node,
            RoutingId rid,
            ulong id,
            IReadOnlyDictionary<string, uint> channels
        ) =>
            node._peersByRid.Add(
                rid,
                new ZLinkMeshPeer(id)
                {
                    RoutingId = rid,
                    PhysicalRoutingId = rid,
                    LifecycleGeneration = 1,
                    State = MeshPeerState.Admitted,
                    Admitted = true,
                    Channels = channels,
                }
            );

        internal void SealApplicationAdmissionsForDrain() =>
            _provider
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .SealApplicationAdmissionsForDrain(CancellationToken.None);

        public async ValueTask DisposeAsync()
        {
            try
            {
                await ControllableTimeProvider
                    .RunWithRealTimeAdvanceIfControllableAsync(_clock, StopAsync)
                    .ConfigureAwait(false);
            }
            finally
            {
                await ControllableTimeProvider
                    .RunWithRealTimeAdvanceIfControllableAsync(
                        _clock,
                        () => _provider.DisposeAsync().AsTask()
                    )
                    .ConfigureAwait(false);
            }
        }
    }

    private sealed record RouteProbe(string Value);

    private sealed class SerializationCountingRouteRequest(string value)
    {
        private int _serializeReads;

        public string Value
        {
            get
            {
                _serializeReads++;
                return value;
            }
        }

        internal int SerializeReads => _serializeReads;
    }
}
